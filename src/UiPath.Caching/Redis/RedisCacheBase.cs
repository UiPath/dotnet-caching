using System.Text;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Redis;

public abstract class RedisCacheBase : IConnectionState, IDisposable
{
    /// <summary>A key whose slot tells only whether the server is a cluster.</summary>
    private static readonly RedisKey AnyKey = "k";

    private static readonly AsyncLocal<bool> MasterDemanded = new();
    private static int Demands;

    private readonly IRedisConnector _redis;
    private readonly IConnectionState _connectionState;
    private readonly KeyMasker _masker;
    private readonly string _keyPrefix;
    private readonly RedisKey _keyPrefixKey;
    private readonly ConnectorKeyPrefix _connectorPrefix;
    private bool? _supportsExpireTime;
    // Set once scripts turn out to be disabled or denied on this server; reads then send the value and TTL commands as a pair.
    private bool _noReadScript;
    // Set by the first script that succeeds; until then an error the server replies with turns scripts off (a timeout, a lost connection or a transient reply does not count).
    private bool _readScriptWorked;
    // Set when scripts are off, and for good once the server refuses the rewrite script; a rewrite then sends the transaction.
    private bool _noRewriteScript;

    private bool _noReplayScript;
    private bool _disposed;

    protected RedisCacheBase(
        IRedisConnector redis,
        ICachingTelemetryProvider telemetryProvider,
        RedisCacheOptions redisCacheOptions,
        CacheOptions cacheOptions,
        ICachePolicyFactory policyFactory,
        TimeProvider clock,
        IKeyMaskingPolicy? keyMaskingPolicy = null)
    {
        ArgumentNullException.ThrowIfNull(clock);
        _masker = KeyMasker.For(keyMaskingPolicy, KnownCacheProviderNames.Redis);
        _keyPrefix = redisCacheOptions.KeyPrefix ?? string.Empty;
        _keyPrefixKey = _keyPrefix.Length == 0 ? default : Encoding.UTF8.GetBytes(_keyPrefix);
        _connectorPrefix = ConnectorKeyPrefix.For(redis);
        _redis = redis;
        Telemetry = telemetryProvider;
        var monitorConnection = redisCacheOptions.ConnectionMonitorEnabled ?? cacheOptions.ConnectionMonitorEnabled;
        _connectionState = monitorConnection ? redis : NullConnectionStateMonitor.Instance;
        DefaultPolicy = CachePolicyMerger.Merge(
            new CachePolicy { DistributedExpiration = redisCacheOptions.DefaultExpiration },
            policyFactory.Default);
        DefaultExpiration = DefaultPolicy.DistributedExpiration;
        Clock = clock;
        KeyReadTelemetryEnabled = redisCacheOptions.KeyReadTelemetryEnabled;
        _noReadScript = !redisCacheOptions.ReadScriptsEnabled;
        _noRewriteScript = !redisCacheOptions.ReadScriptsEnabled;
        _noReplayScript = !(redisCacheOptions.ReadScriptsEnabled || redisCacheOptions.DisconnectedWriteReplayLimit > 0);
        SerializerMetricsOn = Telemetry is not NullTelemetryProvider;
        if (redisCacheOptions.MasterReadWindow <= TimeSpan.Zero)
        {
            throw new InvalidOperationException($"RedisCacheOptions.{nameof(RedisCacheOptions.MasterReadWindow)} must be positive; it is {redisCacheOptions.MasterReadWindow}.");
        }

        RecentTouches = redisCacheOptions.ReadFrom switch
        {
            RedisReadFrom.Master => null,
            RedisReadFrom.Replica => new RecentTouches(clock, redisCacheOptions.MasterReadWindow),
            _ => throw new InvalidOperationException($"RedisCacheOptions.{nameof(RedisCacheOptions.ReadFrom)} has the unsupported value {(int)redisCacheOptions.ReadFrom}. Use {nameof(RedisReadFrom.Master)} or {nameof(RedisReadFrom.Replica)}."),
        };
        RefreshFlags = redisCacheOptions.AwaitRefresh
            ? CommandFlags.DemandMaster
            : CommandFlags.DemandMaster | CommandFlags.FireAndForget;
    }

    public event EventHandler? OnConnectionFailed
    {
        add => _connectionState.OnConnectionFailed += value;
        remove => _connectionState.OnConnectionFailed -= value;
    }

    public event EventHandler? OnConnectionRestored
    {
        add => _connectionState.OnConnectionRestored += value;
        remove => _connectionState.OnConnectionRestored -= value;
    }

    public event EventHandler? OnReconnected
    {
        add => _connectionState.OnReconnected += value;
        remove => _connectionState.OnReconnected -= value;
    }

    public bool IsConnected => _connectionState.IsConnected;

    /// <summary>Flags for a standalone TTL write, shared by both caches so the option cannot be honored in one and not the other.</summary>
    internal CommandFlags RefreshFlags { get; }

    internal RecentTouches? RecentTouches { get; }

    internal bool RewriteScriptsOn => !Volatile.Read(ref _noRewriteScript);

    /// <summary>Whether the replay script may be sent: on with the read scripts, and on with the router's replay limit, which leaves the read scripts as they are.</summary>
    internal bool ReplayScriptsOn => !Volatile.Read(ref _noReplayScript);

    /// <summary>Whether a serializer metric goes anywhere; a call site asks first, so it looks up no format name for a provider that discards them.</summary>
    internal bool SerializerMetricsOn { get; }

    /// <summary>The connection this cache is served on, for a router that must know whether it is the one a reservation protects.</summary>
    internal IRedisConnector BackingConnector => _redis;

    protected ICachingTelemetryProvider Telemetry { get; }

    protected bool KeyReadTelemetryEnabled { get; }

    /// <summary>Whether the server is Redis 7 or later, where EXPIRETIME arrived; read scripts run only there. Expirations never come from EXPIRETIME: they are the TTL added to this node's now. Read on first use, since resolving the server version connects.</summary>
    protected bool SupportsExpireTime => _supportsExpireTime ??= RedisUtils.SupportsExpireTime(_redis.Version);

    protected CachePolicy DefaultPolicy { get; }

    protected TimeSpan? DefaultExpiration { get; }

    protected TimeProvider Clock { get; }

    protected IDatabase Database => _redis.Database;

    /// <summary>The version of the server, resolved on first use.</summary>
    private protected Version ServerVersion => _redis.Version;

    private protected string ConfiguredKeyPrefix => _keyPrefix;

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    internal static IDisposable DemandMaster()
    {
        var scope = new MasterScope();
        MasterDemanded.Value = true;
        Interlocked.Increment(ref Demands);
        return scope;
    }

    internal void NoteWritten(RedisKey[] keys) => RecentTouches?.Touch(keys);

    /// <summary>Records that another node invalidated <paramref name="key"/>; the key is composed only when replicas are on.</summary>
    internal void NoteInvalidated(IRedisKeyStrategy keyStrategy, CacheKey key) => RecentTouches?.Touch(keyStrategy.GetRedisKey(key));

    internal void NoteAllInvalidated() => RecentTouches?.TouchAll();

    internal void RewriteScriptRefused()
    {
        Volatile.Write(ref _noRewriteScript, true);
        ReplayScriptRefused();
    }

    internal void ReplayScriptRefused() => Volatile.Write(ref _noReplayScript, true);

    /// <summary>Values read or written, by the format they were in.</summary>
    internal void TrackSerializer(string metric, string format, string cacheName, int count = 1)
    {
        if (!SerializerMetricsOn)
        {
            return;
        }

        try
        {
            Telemetry.TrackMetric(metric, count, [new("format", format), new("cache", cacheName)]);
        }
        catch (Exception ex)
        {
            Telemetry.TryTrackException(ex);
        }
    }

    internal void TrackUnreadable(int formatId, string cacheName)
    {
        try
        {
            var shown = formatId < 0 ? 0x1F : formatId;
            var format = formatId == ReadableFormats.JsonId ? "headerless" : $"0x{shown:X2}";
            Telemetry.TrackMetric(ValueReader.UnreadableMetric, 1, [new("format", format), new("cache", cacheName)]);
        }
        catch (Exception ex)
        {
            Telemetry.TryTrackException(ex);
        }
    }

    /// <summary>The flag a read of <paramref name="keys"/> carries: the master when any one of them is guarded.</summary>
    internal CommandFlags ReadFlagsFor(RedisKey[] keys)
    {
        if (MasterIsDemanded())
        {
            return CommandFlags.DemandMaster;
        }

        return RecentTouches is { } touches && !touches.IsGuarded(keys) ? CommandFlags.PreferReplica : CommandFlags.PreferMaster;
    }

    /// <summary>The flag a read of <paramref name="key"/> carries: the master unless replicas are on and this node has not just written or seen the key invalidated.</summary>
    protected internal CommandFlags ReadFlagsFor(RedisKey key)
    {
        if (MasterIsDemanded())
        {
            return CommandFlags.DemandMaster;
        }

        return RecentTouches is { } touches && !touches.IsGuarded(key) ? CommandFlags.PreferReplica : CommandFlags.PreferMaster;
    }

    /// <summary>Records that this node wrote or removed <paramref name="key"/>, so reads of it stay on the master for a moment.</summary>
    protected internal void NoteWritten(RedisKey key) => RecentTouches?.Touch(key);

    /// <summary>Awaits <paramref name="write"/>, then records <paramref name="key"/> again: a write slower than the window lands after the first touch has lapsed.</summary>
    protected internal ValueTask<TResult> NoteWrittenAfterAsync<TResult>(RedisKey key, ValueTask<TResult> write) =>
        RecentTouches is null ? write : NoteAfterAsync(key, write);

    /// <summary>The form of the write pipeline <paramref name="write"/> for a removal: the built-in one then sends it on an open circuit too, since a removal that is not sent leaves the old value until its TTL. Any other pipeline is returned as it is.</summary>
    protected static IResiliencePipeline RemovalPipeline(IResiliencePipeline write) =>
        DefaultResiliencePipeline.ForRemovals(write, repeatable: false);

    /// <summary>Validates a caller-supplied duration.</summary>
    protected static TimeSpan CallerDuration(TimeSpan expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null) =>
        CacheExpiration.ThrowIfNotPositive(expiration, paramName);

    /// <summary>One command under <paramref name="pipeline"/>, handed <paramref name="state"/> so it needs no closure: timed by <paramref name="operation"/>, tracked as a hit by <paramref name="isHit"/>, and on failure logged through <paramref name="logFailure"/> and answered with <paramref name="fallback"/>.</summary>
    protected static ValueTask<TResult> RunAsync<TState, TResult>(
        IResiliencePipeline pipeline,
        TelemetryScope operation,
        Func<TState, CancellationToken, ValueTask<TResult>> command,
        TState state,
        TResult fallback,
        Func<TResult, bool> isHit,
        Action<Exception> logFailure,
        CancellationToken token) =>
        RunAsync(pipeline, operation, command, state, fallback, isHit, logFailure, answerCancellationWithFallback: false, token);

    protected void TrackRead(TelemetryScope operation, bool hit, RedisKey key)
    {
        operation.Track(hit, 1);
        if (KeyReadTelemetryEnabled && operation.IsEnabled)
        {
            operation.TrackKeyReads([(key.ToString(), hit)]);
        }
    }

    /// <summary>The key's TTL, or null when it has none, the key is invalid or the command failed.</summary>
    protected ValueTask<TimeSpan?> KeyTimeToLiveAsync(IResiliencePipeline pipeline, TelemetryScope operation, IRedisKeyStrategy keyStrategy, CacheKey cacheKey, Action<Exception> logFailure, CancellationToken token) =>
        RunAsync(pipeline, operation, static (s, token) => TimeToLiveCommand(s.Self, s.Strategy, s.Key, token), (Self: this, Strategy: keyStrategy, Key: cacheKey), (TimeSpan?)null, static timeToLive => timeToLive != null, logFailure, answerCancellationWithFallback: true, token);

    /// <summary>The key's expiration: its TTL added to this node's now, on every server. Never the server's EXPIRETIME, so a skew between this node's clock and the server's cannot move it.</summary>
    protected async ValueTask<DateTimeOffset?> KeyExpireTimeAsync(IResiliencePipeline pipeline, TelemetryScope operation, IRedisKeyStrategy keyStrategy, CacheKey cacheKey, Action<Exception> logFailure, CancellationToken token)
    {
        var timeToLive = await KeyTimeToLiveAsync(pipeline, operation, keyStrategy, cacheKey, logFailure, token).ConfigureAwait(false);
        return timeToLive.HasValue ? Clock.ToDateTimeOffset(timeToLive.Value) : null;
    }

    /// <summary>Write duration when the call carries none: policy, then cache default, then <see cref="CachePolicy.DefaultDistributedExpiration"/>; never unbounded by omission.</summary>
    protected TimeSpan PolicyDuration(CachePolicy? policy) =>
        policy?.DistributedExpiration ?? DefaultExpiration ?? CachePolicy.DefaultDistributedExpiration;

    /// <summary>Validates a caller-supplied expiration and turns it into a duration from the cache's now.</summary>
    protected TimeSpan CallerDuration(DateTimeOffset expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null) =>
        CacheExpiration.ToDuration(expiration, Clock.GetUtcNow(), paramName);

    /// <summary><see cref="PolicyDuration"/> as an expiration.</summary>
    protected DateTimeOffset GetExpiration(CachePolicy? policy) =>
        Clock.ToDateTimeOffset(PolicyDuration(policy));

    /// <summary>Write expiration from an options object: <c>ExpireTime</c>, then <c>TimeToLive</c>, then <see cref="PolicyDuration"/>.</summary>
    protected DateTimeOffset GetExpiration(HashCacheEntryOptions options, CachePolicy? policy) =>
        options.ExpireTime ?? Clock.ToDateTimeOffset(options.TimeToLive ?? PolicyDuration(policy));

    /// <summary>Validates a caller-supplied duration and turns it into an expiration from the cache's now.</summary>
    protected DateTimeOffset GetExpiration(TimeSpan expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null) =>
        Clock.ToDateTimeOffset(CallerDuration(expiration, paramName));

    /// <summary>Validates a caller-supplied expiration.</summary>
    protected DateTimeOffset GetExpiration(DateTimeOffset expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null) =>
        CacheExpiration.ThrowIfNotFuture(expiration, Clock.GetUtcNow(), paramName);

    protected virtual void Dispose(bool disposing)
    {
        if (!_disposed)
        {
            if (disposing)
            {
                // Dispose managed resources
            }
            _disposed = true;
        }
    }

    /// <summary>As <see cref="RunAsync{TState, TResult}(IResiliencePipeline, TelemetryScope, Func{TState, CancellationToken, ValueTask{TResult}}, TState, TResult, Func{TResult, bool}, Action{Exception}, CancellationToken)"/>, answering a cancelled token with the fallback, as a pre-cancelled call is, when <paramref name="answerCancellationWithFallback"/>; otherwise the cancellation reaches the caller.</summary>
    private protected static async ValueTask<TResult> RunAsync<TState, TResult>(
        IResiliencePipeline pipeline,
        TelemetryScope operation,
        Func<TState, CancellationToken, ValueTask<TResult>> command,
        TState state,
        TResult fallback,
        Func<TResult, bool> isHit,
        Action<Exception> logFailure,
        bool answerCancellationWithFallback,
        CancellationToken token)
    {
        var ret = fallback;
        try
        {
            token.ThrowIfCancellationRequested();
            ret = await pipeline.ExecuteAsync(command, state, fallback, token).ConfigureAwait(false);
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested && answerCancellationWithFallback)
        {
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            logFailure(ex);
        }
        finally
        {
            operation.Track(isHit(ret));
        }

        return ret;
    }

    private protected static Task<TResult[]> PerSlotAsync<TState, TResult>(int[][] groups, TState state, Func<TState, int[], ValueTask<TResult>> run, TResult failed, Action<Exception> logFailure) =>
        SlotFanOut.RunAsync(groups, state, run, failed, logFailure);

    /// <summary>The items at <paramref name="positions"/>; the array itself when they are all of it.</summary>
    private protected static TItem[] Pick<TItem>(TItem[] items, int[] positions) =>
        positions.Length == items.Length ? items : Array.ConvertAll(positions, i => items[i]);

    /// <summary>The life left to <paramref name="deadline"/> on this node's clock, read when a write is sent: the write sends it as the key's TTL, so the server's clock never moves the deadline and a retry keeps it. Not positive once the deadline has passed.</summary>
    private protected TimeSpan LifeLeft(DateTimeOffset deadline) => deadline - Clock.GetUtcNow();

    /// <summary>Waits for the first connect without blocking a thread, before a step that must run ahead of the command, such as reading the keys' slots; free once connected.</summary>
    private protected ValueTask EnsureConnectedAsync(IResiliencePipeline pipeline, CancellationToken token)
    {
        var connect = _redis.ConnectAsync(token);
        if (connect.IsCompletedSuccessfully)
        {
            return ValueTask.CompletedTask;
        }

        // The pipeline may give up before it awaits a wait, so the fault of this one is observed here.
        connect.AsTask().Forget();
        return WaitAsync(_redis, pipeline, token);

        static async ValueTask WaitAsync(IRedisConnector redis, IResiliencePipeline pipeline, CancellationToken token)
        {
            var connected = await pipeline.ExecuteAsync(
                static async (s, _) =>
                {
                    // Asked on each attempt: a wait that failed stays failed, and the connector starts another.
                    await s.Redis.ConnectAsync(s.Caller).ConfigureAwait(false);
                    return true;
                },
                (Redis: redis, Caller: token),
                false,
                token).ConfigureAwait(false);
            if (!connected)
            {
                throw new TimeoutException("Redis did not connect within the resilience pipeline's bounds.");
            }
        }
    }

    /// <summary>Whether a read can fetch value and expiration in one script; otherwise it sends a <c>GET</c> with <c>PTTL</c>.</summary>
    private protected bool IsReadScriptAvailable() => SupportsExpireTime && !_noReadScript;

    /// <summary>Runs a read-only script on Redis 7 and later when the server has not refused scripts. Null tells the caller to read with a <c>GET</c> and <c>PTTL</c>: scripts are off, or the server just refused one, which turns them off for good. Until one script has succeeded, any error the server replies with counts as a refusal, so a server or proxy that cannot run them never turns reads into misses; after that, only a refusal (unknown or not permitted) does. A timeout, a lost connection or a transient reply (loading, busy, failing over, cluster down) never does: it propagates to the read pipeline. A key the ACL refuses never turns them off: the pair would be refused the same key. <paramref name="flags"/> replaces the read flags of the keys, for a read that must reach the primary.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private protected async ValueTask<RedisResult?> TryReadScriptAsync(string script, RedisKey[] keys, Action<Exception> logUnavailable, RedisValue[]? values = null, CommandFlags? flags = null)
    {
        if (!SupportsExpireTime || _noReadScript)
        {
            return null;
        }

        try
        {
            var reply = await Database.ScriptEvaluateReadOnlyAsync(script, keys, values, flags ?? ReadFlagsFor(keys)).ConfigureAwait(false);
            _readScriptWorked = true;
            return reply;
        }
        catch (Exception ex) when (!RedisUtils.IsKeyDenied(ex) && ((!_readScriptWorked && RedisUtils.IsLastingServerError(ex)) || RedisUtils.IsUnsupportedCommand(ex) || RedisUtils.IsDenied(ex)))
        {
            _noReadScript = true;
            logUnavailable(ex);
            return null;
        }
    }

    /// <summary>The key as a log line should show it. Nothing is rendered unless the line is written.</summary>
    private protected LoggedKey Logged(CacheKey key, RedisKey composed, Type? valueType = null) =>
        LoggedKey.For(_masker, key, composed, valueType);

    /// <inheritdoc cref="Logged(CacheKey, RedisKey, Type?)"/>
    private protected LoggedKey Logged(CacheKey key, Type? valueType = null) => LoggedKey.For(_masker, key, valueType);

    /// <summary>For the sites that only hold the composed key; it is judged, and masked, whole.</summary>
    private protected LoggedKey Logged(RedisKey composed, Type? valueType = null) =>
        LoggedKey.Composed(_masker, composed, valueType);

    /// <summary>The positions of <paramref name="redisKeys"/> by Redis Cluster slot; inside the command's try, since it resolves the connection.</summary>
    private protected int[][] SlotGroups(RedisKey[] redisKeys, ILogger logger) =>
        GroupsOfSlots(redisKeys, logger) ?? [[.. Enumerable.Range(0, redisKeys.Length)]];

    /// <summary><see cref="SlotGroups"/>, or null when one slot holds every key.</summary>
    private protected int[][]? GroupsOfSlots(RedisKey[] redisKeys, ILogger logger)
    {
        if (redisKeys.Length < 2)
        {
            return null;
        }

        var database = Database;
        var multiplexer = database.Multiplexer;
        if (multiplexer.GetHashSlot(AnyKey) < 0)
        {
            // Not a cluster: no key has a slot, whatever its prefix.
            return null;
        }

        // Outside the pipeline's latency cap, so this never waits on the probe.
        var prefix = _connectorPrefix.GetKey(database, _keyPrefix, _keyPrefixKey, logger);
        var first = multiplexer.GetHashSlot(WithConnectorPrefix(prefix, redisKeys[0]));
        Dictionary<int, List<int>>? groups = null;
        for (var i = 1; i < redisKeys.Length; i++)
        {
            var slot = multiplexer.GetHashSlot(WithConnectorPrefix(prefix, redisKeys[i]));
            if (groups is null)
            {
                if (slot == first)
                {
                    continue;
                }

                groups = new() { [first] = [.. Enumerable.Range(0, i)] };
            }

            if (!groups.TryGetValue(slot, out var group))
            {
                groups[slot] = group = [];
            }

            group.Add(i);
        }

        return groups is null ? null : [.. groups.Values.Select(g => g.ToArray())];
    }

    /// <summary>Whether Redis Cluster would keep the two keys on one slot, with the connector's prefix on both.</summary>
    private protected bool SameSlot(RedisKey first, RedisKey second, ILogger logger)
    {
        var database = Database;
        var prefix = _connectorPrefix.GetKey(database, _keyPrefix, _keyPrefixKey, logger);
        var multiplexer = database.Multiplexer;
        return multiplexer.GetHashSlot(WithConnectorPrefix(prefix, first)) == multiplexer.GetHashSlot(WithConnectorPrefix(prefix, second));
    }

    private protected virtual Task<TimeSpan?> TimeToLiveOfAsync(RedisKey key) => Database.KeyTimeToLiveAsync(key, ReadFlagsFor(key));

    private static ValueTask<TimeSpan?> TimeToLiveCommand(RedisCacheBase self, IRedisKeyStrategy keyStrategy, CacheKey cacheKey, CancellationToken token)
    {
        var key = ToRedisKey(keyStrategy, cacheKey, token);
        return self.TimeToLiveOfAsync(key).AsValueTask();
    }

    /// <summary>The key as the server hashes it, with the prefix the connector's <see cref="IDatabase"/> applies through <c>WithKeyPrefix</c>.</summary>
    private static RedisKey WithConnectorPrefix(RedisKey prefix, RedisKey key) => key.Prepend(prefix);

    /// <summary>Runs inside the command, so a null key or a cancelled token is logged and answered like any other failed read.</summary>
    private static RedisKey ToRedisKey(IRedisKeyStrategy keyStrategy, CacheKey cacheKey, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (cacheKey.IsNull)
        {
            throw new ArgumentNullException(nameof(cacheKey));
        }

        return keyStrategy.GetRedisKey(cacheKey);
    }

    // The counter keeps the AsyncLocal off the hot path while no scope is open anywhere.
    private static bool MasterIsDemanded() => Volatile.Read(ref Demands) != 0 && MasterDemanded.Value;

    private async ValueTask<TResult> NoteAfterAsync<TResult>(RedisKey key, ValueTask<TResult> write)
    {
        try
        {
            return await write.ConfigureAwait(false);
        }
        finally
        {
            NoteWritten(key);
        }
    }

    private sealed class MasterScope : IDisposable
    {
        private readonly bool _outer = MasterDemanded.Value;
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                MasterDemanded.Value = _outer;
                Interlocked.Decrement(ref Demands);
            }
        }
    }
}
