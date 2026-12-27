using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache : RedisCacheBase, ICache, ISharedTier, IMigrationCache, IFrameTier, IStaleCopyTier, IPrefixScanTier, IPrefixClearCache, IPositionalReadTier
{
    private const string WriteStampNeedsMessage = "RedisCacheOptions.WriteStamp needs EntryMetadataEnabled, RemoveTombstone and a FormatNegotiation mode other than Force.";
    private const string LibraryFramesNeedMessage = "The router's library frames need a positive removal grace and a FormatNegotiation mode other than Force.";
    private const string ReplayNeedsStampMessage = "RedisCacheOptions.DisconnectedWriteReplayLimit needs RedisCacheOptions.WriteStamp, or the router's library frames.";
    private const string FrameClockIgnoredMessage = "RedisCacheOptions.FrameClock is Client but ReadFrom is Replica, so the option is ignored: a read that may go to a replica is judged by the server's clock, because a lagging replica could answer a frame the primary has ended.";

    /// <summary>Value and PTTL in one atomic read-only call. The time left, not the server's deadline, so the node adds it to its own clock as a GET and PTTL pair does.</summary>
    private const string ReadWithExpirationScript = "local v = redis.call('GET', KEYS[1]) if not v then return false end return {v, redis.call('PTTL', KEYS[1])}";

    /// <summary>Each key's value and PTTL, flat: a missing key answers a null value and -2.</summary>
    private const string ReadManyWithExpirationScript = "local r = {} for i, k in ipairs(KEYS) do r[2 * i - 1] = redis.call('GET', k) r[2 * i] = redis.call('PTTL', k) end return r";
    private static readonly CompositeFormat FrameClockUndefinedMessage = CompositeFormat.Parse("RedisCacheOptions.FrameClock must be Server or Client; it is {0}.");

    private readonly ISerializerProxy<byte[]> _serializer;

    private readonly IMemorySerializerProxy? _memorySerializer;

    /// <summary>The serializer when it is exactly the default proxy, which reads a frame's inner bytes in place. Null for a subclass or any other proxy.</summary>
    private readonly SystemJsonByteSerializerProxy? _defaultProxy;

    private readonly ILogger<RedisCache> _logger;

    private readonly Action<Exception> _logFailure;

    private readonly Action<Exception> _logReadScriptUnavailable;

    private readonly Action<Exception> _rewriteScriptRefused;

    private readonly IResiliencePipeline _read;

    /// <summary>The write pipeline for a command that leaves the same value when it runs twice, which it may repeat after a lost connection: a SET, a delete, an expiry.</summary>
    private readonly IResiliencePipeline _write;

    /// <summary>The write pipeline for a command that applies only while the key is as expected: a fill, an add, a compare-and-set. It never repeats a command that may have run: a second run would answer for the first one's change, or bring back a value a peer removed since.</summary>
    private readonly IResiliencePipeline _atMostOnceWrite;

    /// <summary><see cref="_write"/> for a removal, which an open circuit does not stop: one that is not sent leaves the old value until its TTL.</summary>
    private readonly IResiliencePipeline _remove;

    /// <summary><see cref="_remove"/> for a removal that depends on what the key holds, so it must not run twice.</summary>
    private readonly IResiliencePipeline _atMostOnceRemove;

    private readonly IRedisKeyStrategy _redisKeyStrategy;

    private readonly ICacheEntryFactory _cacheEntryFactory;

    private readonly Action<LoggedKey, RedisValue>? _auditKeySize;

    private readonly int _largeValueThreshold;

    private readonly bool _cacheNullValues;

    private readonly bool _removeUnreadable;
    private readonly bool _clientFrameClock;
    private readonly bool _writeStamp;

    private readonly TimeSpan? _tombstoneGrace;

    private readonly LibraryFrameRule? _libraryFrames;

    /// <summary>Whether a value may be a tombstone: stack-wide with <c>RemoveTombstone</c>, or where the router leaves one for a cut-over group.</summary>
    private readonly bool _readsTombstones;

    private readonly ConcurrentDictionary<Type, object> _generations = new();

    private ValueSerializerRegistry _valueSerializers = ValueSerializerRegistry.Empty;

    private ValueFormatResolver _formats;

    private IEffectiveFormat? _effectiveFormat;

    public RedisCache(
        IRedisConnector redis,
        ISerializerProxy<byte[]> serializer,
        IResiliencePipelineProvider resiliencePipelineProvider,
        ICachingTelemetryProvider telemetryProvider,
        RedisCacheOptions redisCacheOptions,
        CacheOptions cacheOptions,
        ICachePolicyFactory policyFactory,
        TimeProvider clock,
        ILogger<RedisCache> logger,
        IKeyMaskingPolicy? keyMaskingPolicy = null)
        : base(redis, telemetryProvider, redisCacheOptions, cacheOptions, policyFactory, clock, keyMaskingPolicy)
    {
        _logger = logger;
        _logFailure = LogRedisCacheException;
        _logReadScriptUnavailable = LogReadScriptUnavailable;
        _rewriteScriptRefused = RewriteScriptsRefused;
        _serializer = serializer;
        _memorySerializer = serializer as IMemorySerializerProxy;
        _defaultProxy = SystemJsonByteSerializerProxy.ExactOrNull(serializer);
        _removeUnreadable = redisCacheOptions.RemoveUnreadable;
        if (!Enum.IsDefined(redisCacheOptions.FrameClock))
        {
            throw new InvalidOperationException(string.Format(CultureInfo.InvariantCulture, FrameClockUndefinedMessage, redisCacheOptions.FrameClock));
        }

        // A read that may go to a replica keeps the server's clock: the primary's TTL is what judges the frame, and a lagging replica could answer an old frame.
        _clientFrameClock = redisCacheOptions.FrameClock == FrameClock.Client && redisCacheOptions.ReadFrom == RedisReadFrom.Master;
        if (redisCacheOptions.FrameClock == FrameClock.Client && !_clientFrameClock)
        {
            LogFrameClockIgnored();
        }

        _tombstoneGrace = TombstoneGraceOf(redisCacheOptions);
        var stamped = WriteStampOf(redisCacheOptions, _tombstoneGrace);
        _libraryFrames = LibraryFramesOf(redisCacheOptions);
        _libraryGrace = _libraryFrames is { } rule ? WholeMilliseconds(rule.RemovalGrace) : null;
        _writeStamp = stamped || _libraryFrames is not null;
        _readsTombstones = _tombstoneGrace is not null || _libraryFrames is not null;
        if (redisCacheOptions.DisconnectedWriteReplayLimit > 0 && !_writeStamp)
        {
            throw new InvalidOperationException(ReplayNeedsStampMessage);
        }

        _replayLimit = Math.Max(0, redisCacheOptions.DisconnectedWriteReplayLimit);

        _formats = new ValueFormatResolver(serializer, ValueSerializerRegistry.Empty, DefaultPolicy, classifyHeadersWithNoRegistry: !_removeUnreadable);
        _read = new ConnectingPipeline(redis, resiliencePipelineProvider.Get(ResiliencePipelineNames.Read));
        var write = resiliencePipelineProvider.Get(ResiliencePipelineNames.Write);
        _write = new ConnectingPipeline(redis, DefaultResiliencePipeline.ForRepeatableWrites(write));
        _atMostOnceWrite = new ConnectingPipeline(redis, DefaultResiliencePipeline.ForAtMostOnceWrites(write));
        _remove = new ConnectingPipeline(redis, DefaultResiliencePipeline.ForRemovals(write, repeatable: true));
        _atMostOnceRemove = new ConnectingPipeline(redis, DefaultResiliencePipeline.ForRemovals(write, repeatable: false));
        _largeValueThreshold = cacheOptions.LargeValueThreshold;
        _redisKeyStrategy = RedisKeyStrategies.Resolve(redisCacheOptions, cacheOptions, GetType());
        _cacheEntryFactory = redisCacheOptions.EntryFactory ?? new CacheEntryFactory();
        _cacheNullValues = redisCacheOptions.CacheNullValues;
        EntryMetadataEnabled = redisCacheOptions.EntryMetadataEnabled;

        if (cacheOptions.AuditEnabled && _largeValueThreshold > 0)
        {
            _auditKeySize = AuditKeySize;
        }
    }

    public string Name => KnownCacheProviderNames.Redis;

    internal IEntryFrameWrites FrameWrites { get; init; } = GatedFrameWrites.Never;

    internal ValueSerializerRegistry ValueSerializers
    {
        get => _valueSerializers;
        init
        {
            _valueSerializers = value;
            _formats = new ValueFormatResolver(_serializer, value, DefaultPolicy, _effectiveFormat, !_removeUnreadable);
        }
    }

    internal IEffectiveFormat? EffectiveFormat
    {
        get => _effectiveFormat;
        init
        {
            _effectiveFormat = value;
            _formats = new ValueFormatResolver(_serializer, _valueSerializers, DefaultPolicy, value, !_removeUnreadable);
        }
    }

    internal ValueMigration? Migration { get; init; }

    void ISharedTier.Invalidated(CacheKey key) => NoteInvalidated(_redisKeyStrategy, key);

    void ISharedTier.InvalidatedAll() => NoteAllInvalidated();

    IDisposable ISharedTier.DemandMaster() => DemandMaster();

    private static TimeSpan WholeMilliseconds(TimeSpan span) => TimeSpan.FromMilliseconds(Math.Max(1, (long)Math.Ceiling(span.TotalMilliseconds)));

    private static TimeSpan? TombstoneGraceOf(RedisCacheOptions options)
    {
        if (options.RemoveTombstone is not { } grace)
        {
            return null;
        }

        if (grace <= TimeSpan.Zero)
        {
            throw new InvalidOperationException($"RedisCacheOptions.{nameof(RedisCacheOptions.RemoveTombstone)} must be positive; it is {grace}.");
        }

        return WholeMilliseconds(grace);
    }

    private static bool WriteStampOf(RedisCacheOptions options, TimeSpan? tombstoneGrace)
    {
        if (!options.WriteStamp)
        {
            return false;
        }

        if (!options.EntryMetadataEnabled || tombstoneGrace is null || options.FormatNegotiation.Mode == FormatNegotiationMode.Force)
        {
            throw new InvalidOperationException(WriteStampNeedsMessage);
        }

        return true;
    }

    private static LibraryFrameRule? LibraryFramesOf(RedisCacheOptions options)
    {
        if (options.LibraryFrames is { } rule && (rule.RemovalGrace <= TimeSpan.Zero || options.FormatNegotiation.Mode == FormatNegotiationMode.Force))
        {
            throw new InvalidOperationException(LibraryFramesNeedMessage);
        }

        return options.LibraryFrames;
    }

    [LoggerMessage(Level = LogLevel.Trace, Message = "Refreshing key {RedisKey} at expiration {Expiration}")]
    private partial void LogRefreshingKey(LoggedKey redisKey, DateTimeOffset? expiration);

    [LoggerMessage(Level = LogLevel.Debug, Message = "TryAdd skipped for {RedisKey}: a default value cannot be represented unless CacheNullValues is on.")]
    private partial void LogTryAddSkippedUnrepresentableValue(LoggedKey redisKey);

    [LoggerMessage(Level = LogLevel.Debug, Message = "TryAdd skipped for {RedisKey}: the requested expiration {Expiration} is not positive, so the entry would retain nothing.")]
    private partial void LogTryAddSkippedExpiredEntry(LoggedKey redisKey, TimeSpan expiration);

    [LoggerMessage(Level = LogLevel.Warning, Message = FrameClockIgnoredMessage)]
    private partial void LogFrameClockIgnored();

    [LoggerMessage(Level = LogLevel.Warning, Message = "Scripts are unavailable; cache reads now use a GET and PTTL pair")]
    private partial void LogReadScriptUnavailable(Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The server refused the script that rewrites a value; rewrites now use a transaction")]
    private partial void LogRewriteScriptRefused(Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RedisCache exception.")]
    private partial void LogRedisCacheException(Exception ex);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Cache missed. generating new {RedisKey}")]
    private partial void LogCacheMissed(LoggedKey redisKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Redis large value detected for key {RedisKey}, length {Length}")]
    private partial void LogLargeValueDetected(LoggedKey redisKey, long length);
}
