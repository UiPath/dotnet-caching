using System.Runtime.CompilerServices;
using StackExchange.Redis;

namespace UiPath.Caching.Redis;

public sealed partial class RedisSetCache : RedisCacheBase, ISetCache
{
    internal const string RedisSetKeyspace = "se";

    private readonly ILogger<RedisSetCache> _logger;

    public RedisSetCache(
        IRedisConnector redis,
        ISerializerProxy<byte[]> serializer,
        IResiliencePipelineProvider resiliencePipelineProvider,
        ICachingTelemetryProvider telemetryProvider,
        RedisCacheOptions redisCacheOptions,
        CacheOptions cacheOptions,
        RedisSetCacheOptions setCacheOptions,
        ICachePolicyFactory policyFactory,
        TimeProvider clock,
        ILogger<RedisSetCache> logger)
        : base(redis, telemetryProvider, redisCacheOptions, cacheOptions, policyFactory, clock)
    {
        Serializer = serializer;
        _logger = logger;
        LogFailure = LogRedisSetCacheException;
        ReadPipeline = resiliencePipelineProvider.Get(ResiliencePipelineNames.Read);
        WritePipeline = resiliencePipelineProvider.Get(ResiliencePipelineNames.Write);
        RemovePipeline = RemovalPipeline(WritePipeline);
        if (string.Equals(setCacheOptions.ResilienceKeyName, ResiliencePipelineNames.Read, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"{nameof(RedisSetCacheOptions)}.{nameof(RedisSetCacheOptions.ResilienceKeyName)} cannot be '{ResiliencePipelineNames.Read}': that pipeline abandons calls at its timeout, and a destructive read such as SPOP would lose the items it popped. Register a pipeline of your own.");
        }

        PopPipeline = resiliencePipelineProvider.Get(setCacheOptions.ResilienceKeyName);
        RedisKeyStrategy = (redisCacheOptions.KeyFormat, redisCacheOptions.RedisKeyStrategyFactory) switch
        {
            (null, var factory) => (factory ?? new DefaultRedisKeyStrategyFactory()).Create(cacheOptions, RedisSetKeyspace),
            (var format, null) => format.CreateStrategy(cacheOptions.KeyNamespace, RedisSetKeyspace),
            _ => throw new InvalidOperationException(
                $"{nameof(RedisCacheOptions)}.{nameof(RedisCacheOptions.KeyFormat)} cannot be combined with a custom {nameof(RedisCacheOptions.RedisKeyStrategyFactory)}."),
        };
    }

    public string Name => KnownCacheProviderNames.Redis;

    // What a key move's drain switch takes from this cache, so its calls serialize, expire, retry, log and report as this cache's own.
    internal ISerializerProxy<byte[]> Serializer { get; }

    internal IResiliencePipeline ReadPipeline { get; }

    internal IResiliencePipeline WritePipeline { get; }

    internal IResiliencePipeline RemovePipeline { get; }

    internal IResiliencePipeline PopPipeline { get; }

    // The key layout this cache's own options give, which a key move checks against the layout of the other caches in the move.
    internal IRedisKeyStrategy RedisKeyStrategy { get; }

    internal ICachingTelemetryProvider TelemetryProvider => Telemetry;

    internal Action<Exception> LogFailure { get; }

    public async ValueTask<bool> AddAsync<T>(CacheKey cacheKey, T item, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var value = Serializer.Serialize(item);
        var added = await AddManyInnerAsync<T>(cacheKey, [value], GetExpiration(policy), token).ConfigureAwait(false);
        return added > 0;
    }

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CachePolicy? policy, CancellationToken token = default) =>
        AddCoreAsync<T>(cacheKey, items, GetExpiration(policy), token);

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        AddCoreAsync<T>(cacheKey, items, GetExpiration(expiration), token);

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        AddCoreAsync<T>(cacheKey, items, GetExpiration(expiration), token);

    public async ValueTask<T?> PopAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        NoteWritten(redisKey);
        if (!IsConnected)
        {
            return default;
        }

        var value = await NoteWrittenAfterAsync(
            redisKey,
            RunAsync(
                PopPipeline,
                StartOperation<T>(),
                static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return s.Self.Database.SetPopAsync(s.Key, CommandFlags.DemandMaster).AsValueTask();
                },
                (Self: this, Key: redisKey),
                RedisValue.Null,
                static popped => !popped.IsNull,
                LogFailure,
                token)).ConfigureAwait(false);
        try
        {
            return value.IsNull ? default : Serializer.Deserialize<T>(value);
        }
        catch (Exception ex)
        {
            // As for a failed command: logged, and the call answers no item.
            LogRedisSetCacheException(ex);
            return default;
        }
    }

    public async ValueTask<IReadOnlyCollection<T?>> PopAsync<T>(CacheKey cacheKey, long count, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        if (count <= 0)
        {
            return [];
        }

        var redisKey = ToRedisKey(cacheKey, token);
        NoteWritten(redisKey);
        if (!IsConnected)
        {
            return [];
        }

        var values = await NoteWrittenAfterAsync(
            redisKey,
            RunAsync(
                PopPipeline,
                StartOperation<T>(),
                static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return s.Self.Database.SetPopAsync(s.Key, s.Count, CommandFlags.DemandMaster).AsValueTask();
                },
                (Self: this, Key: redisKey, Count: count),
                [],
                static popped => popped is { Length: > 0 },
                LogFailure,
                token)).ConfigureAwait(false);
        return Deserialize<T>(values, skipUnreadable: true);
    }

    public async ValueTask<IReadOnlyCollection<T?>> MembersAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        if (!IsConnected)
        {
            return [];
        }

        var values = await RunAsync(
            ReadPipeline,
            StartOperation<T>(),
            static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return s.Self.Database.SetMembersAsync(s.Key, s.Self.ReadFlagsFor(s.Key)).AsValueTask();
            },
            (Self: this, Key: redisKey),
            [],
            static members => members is { Length: > 0 },
            LogFailure,
            token).ConfigureAwait(false);
        return Deserialize<T>(values, skipUnreadable: false);
    }

    public ValueTask<bool> ContainsItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        var value = Serializer.Serialize(item);
        return RunAsync(ReadPipeline, StartOperation<T>(), static (s, token) => s.Self.Database.SetContainsAsync(s.Key, s.Value, s.Self.ReadFlagsFor(s.Key)).AsValueTask(), (Self: this, Key: redisKey, Value: value), false, static hit => hit, LogFailure, token);
    }

    public ValueTask<long> CountAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        return RunAsync(ReadPipeline, StartOperation<T>(), static (s, token) => s.Self.Database.SetLengthAsync(s.Key, s.Self.ReadFlagsFor(s.Key)).AsValueTask(), (Self: this, Key: redisKey), 0L, static count => count > 0, LogFailure, token);
    }

    public ValueTask<bool> RemoveItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        NoteWritten(redisKey);
        var value = Serializer.Serialize(item);
        return NoteWrittenAfterAsync(redisKey, RunAsync(RemovePipeline, StartOperation<T>(), static (s, token) => s.Self.Database.SetRemoveAsync(s.Key, s.Value, CommandFlags.DemandMaster).AsValueTask(), (Self: this, Key: redisKey, Value: value), false, static removed => removed, LogFailure, token));
    }

    public ValueTask<long> RemoveItemsAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ArgumentNullException.ThrowIfNull(items);
        var redisKey = ToRedisKey(cacheKey, token);
        NoteWritten(redisKey);
        var values = items.Select(i => (RedisValue)Serializer.Serialize(i)).ToArray();
        if (values.Length == 0)
        {
            return ValueTask.FromResult(0L);
        }

        return NoteWrittenAfterAsync(redisKey, RunAsync(RemovePipeline, StartOperation<T>(), static (s, token) => s.Self.Database.SetRemoveAsync(s.Key, s.Values, CommandFlags.DemandMaster).AsValueTask(), (Self: this, Key: redisKey, Values: values), 0L, static removed => removed > 0, LogFailure, token));
    }

    public ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        NoteWritten(redisKey);
        return NoteWrittenAfterAsync(redisKey, RunAsync(RemovePipeline, StartOperation<T>(), static (s, token) => s.Self.DeleteOnceAsync(s.Key), (Self: this, Key: redisKey), false, static removed => removed, LogFailure, token));
    }

    public ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        return RunAsync(ReadPipeline, StartOperation<T>(), static (s, token) => s.Self.Database.KeyExistsAsync(s.Key, s.Self.ReadFlagsFor(s.Key)).AsValueTask(), (Self: this, Key: redisKey), false, static hit => hit, LogFailure, token);
    }

    internal TimeSpan LifeFor(CachePolicy? policy) => PolicyDuration(policy);

    /// <summary>Queues the expiry as <paramref name="left"/>, the life left on this node's clock as the attempt is built: an instant on this node's clock means nothing on the server's. Null persists the key.</summary>
    private static void QueueExpirationUpdate(ITransaction transaction, RedisKey redisKey, TimeSpan? left)
    {
        if (left is { } ttl)
        {
            transaction.KeyExpireAsync(redisKey, ttl, CommandFlags.DemandMaster | CommandFlags.FireAndForget).Forget();
            return;
        }
        transaction.KeyPersistAsync(redisKey, CommandFlags.DemandMaster | CommandFlags.FireAndForget).Forget();
    }

    /// <summary>The client sends a TTL in whole milliseconds, and Redis refuses 0: a life left under 1 ms is not sent.</summary>
    private static bool Sendable(TimeSpan ttl) => ttl.Ticks >= TimeSpan.TicksPerMillisecond;

    /// <summary>One attempt of an add. StackExchange.Redis runs a transaction once, and executing the same one again sends nothing and answers true, so each attempt builds its own. An attempt whose life left is under 1 ms sends nothing and answers false.</summary>
    private static ValueTask<bool> AddOnceAsync(SetAdd add, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        add.Ran = true;
        add.Added = null;
        var expires = add.Expiration != DateTimeOffset.MaxValue;
        var left = expires ? add.Expiration - add.Cache.Clock.GetUtcNow() : TimeSpan.Zero;
        add.Lapsed = expires && !Sendable(left);
        if (add.Lapsed)
        {
            return new ValueTask<bool>(false);
        }

        var transaction = add.Cache.Database.CreateTransaction();
        add.Added = transaction.SetAddAsync(add.Key, add.Values, CommandFlags.DemandMaster);

        // Observed now: an uncommitted transaction leaves it unawaited.
        add.Added.Forget();
        QueueExpirationUpdate(transaction, add.Key, expires ? left : null);
        return transaction.ExecuteAsync(CommandFlags.DemandMaster).AsValueTask();
    }

    private ValueTask<long> AddCoreAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ArgumentNullException.ThrowIfNull(items);
        var values = items.Select(i => (RedisValue)Serializer.Serialize(i)).ToArray();
        return AddManyInnerAsync<T>(cacheKey, values, expiration, token);
    }

    private async ValueTask<long> AddManyInnerAsync<T>(CacheKey cacheKey, RedisValue[] values, DateTimeOffset expiration, CancellationToken token)
    {
        var redisKey = ToRedisKey(cacheKey, token);
        NoteWritten(redisKey);
        var now = Clock.GetUtcNow();
        long ret = 0;
        if (!IsConnected || values.Length == 0)
        {
            return ret;
        }

        if (expiration < now)
        {
            await DeleteLapsedAsync(redisKey, token).ConfigureAwait(false);
            return ret;
        }

        var operation = StartOperation<T>(nameof(AddAsync));
        try
        {
            // The add of the attempt that ran last answers.
            var add = new SetAdd(this, redisKey, values, expiration);
            var committed = await WritePipeline.ExecuteAsync(static (add, token) => AddOnceAsync(add, token), add, false, token).ConfigureAwait(false);
            if (committed)
            {
                ret = await add.Added!.ConfigureAwait(false);
            }
            else if (add.Ran && !add.Lapsed)
            {
                // Not for a call the pipeline gave up, as an open breaker does: no transaction was sent.
                LogRedisTransactionFailed();
            }
            operation.Stop();
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            operation.Stop();
            LogRedisSetCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
        }

        // After the try: a call its token cancelled reports neither a hit nor a miss.
        operation.Track(ret > 0);
        return ret;
    }

    /// <summary>True once Redis answered: a key that was not there is gone as well.</summary>
    private async ValueTask<bool> DeleteOnceAsync(RedisKey redisKey)
    {
        await Database.KeyDeleteAsync(redisKey, CommandFlags.DemandMaster).ConfigureAwait(false);
        return true;
    }

    private async ValueTask DeleteLapsedAsync(RedisKey redisKey, CancellationToken token)
    {
        try
        {
            _ = await NoteWrittenAfterAsync(redisKey, RemovePipeline.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return s.Self.Database.KeyDeleteAsync(s.Key, CommandFlags.DemandMaster).AsValueTask();
            },
            (Self: this, Key: redisKey),
            default,
            token)).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogRedisSetCacheException(ex);
        }
    }

    // A count pop has already removed every item, so it answers the readable ones. A members answer is kept as the whole set, so it is all or nothing.
    private List<T?> Deserialize<T>(RedisValue[] values, bool skipUnreadable)
    {
        if (values is null || values.Length == 0)
        {
            return [];
        }
        var list = new List<T?>(values.Length);
        Exception? failure = null;
        foreach (var v in values)
        {
            if (v.IsNull)
            {
                continue;
            }
            try
            {
                list.Add(Serializer.Deserialize<T>(v));
            }
            catch (Exception ex)
            {
                failure ??= ex;
                if (!skipUnreadable)
                {
                    break;
                }
            }
        }
        if (failure is null)
        {
            return list;
        }
        LogRedisSetCacheException(failure);
        return skipUnreadable ? list : [];
    }

    private RedisKey ToRedisKey(CacheKey cacheKey, CancellationToken token = default)
    {
        if (cacheKey.IsNull)
        {
            throw new ArgumentNullException(nameof(cacheKey));
        }
        token.ThrowIfCancellationRequested();
        return RedisKeyStrategy.GetRedisKey(cacheKey);
    }

    private TelemetryScope StartOperation<T>([CallerMemberName] string methodName = "") =>
        new(Telemetry, Clock, Name, methodName, typeof(T));

    [LoggerMessage(Level = LogLevel.Warning, Message = "RedisSetCache exception.")]
    private partial void LogRedisSetCacheException(Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Redis transaction failed.")]
    private partial void LogRedisTransactionFailed();

    /// <summary>What each attempt of an add needs to build its transaction, and the add the attempt that ran last queued.</summary>
    private sealed class SetAdd(RedisSetCache cache, RedisKey key, RedisValue[] values, DateTimeOffset expiration)
    {
        public RedisSetCache Cache { get; } = cache;

        public RedisKey Key { get; } = key;

        public RedisValue[] Values { get; } = values;

        public DateTimeOffset Expiration { get; } = expiration;

        public Task<long>? Added { get; set; }

        /// <summary>The attempt that ran last sent nothing: the life left was under 1 ms.</summary>
        public bool Lapsed { get; set; }

        /// <summary>An attempt started. False after the call, the pipeline gave it up without one.</summary>
        public bool Ran { get; set; }
    }
}
