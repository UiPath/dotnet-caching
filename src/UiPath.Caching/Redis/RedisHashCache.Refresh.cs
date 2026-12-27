using UiPath.Caching.Policies;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisHashCache
{
    private static CommandFlags QueuedFlags(List<Task>? commands) =>
        commands is null ? CommandFlags.DemandMaster | CommandFlags.FireAndForget : CommandFlags.DemandMaster;

    /// <summary>Queues the key's TTL: <paramref name="left"/>, the life left on this node's clock as the attempt is built, so the server's clock never moves it; null persists the key.</summary>
    private static void QueueExpirationUpdate(ITransaction transaction, RedisKey redisKey, TimeSpan? left, List<Task>? commands = null)
    {
        var flags = QueuedFlags(commands);
        var update = left is { } ttl
            ? transaction.KeyExpireAsync(redisKey, ttl, flags)
            : transaction.KeyPersistAsync(redisKey, flags);
        update.Forget();
        commands?.Add(update);
    }

    /// <summary>Runs the transaction; a traced one is answered only when its commands succeeded too, because EXEC commits even when one of them fails, for example on a key of another type.</summary>
    private static async ValueTask<bool> ExecuteTracedAsync(ITransaction transaction, SendTrace trace, List<Task> commands, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        trace.MarkSent();
        bool executed;
        try
        {
            executed = await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch (RedisServerException)
        {
            // The server answered with an error, to a condition for example: nothing was applied.
            trace.MarkAnswered(false);
            return false;
        }

        if (executed && !await SucceededAsync(commands).ConfigureAwait(false))
        {
            trace.MarkRanWithFault();
        }
        else
        {
            trace.MarkAnswered(executed);
        }

        return executed;
    }

    private static ValueTask<bool> ExecuteUntracedAsync(ITransaction transaction, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        return transaction.ExecuteAsync(CommandFlags.DemandMaster).AsValueTask();
    }

    private static async ValueTask<bool> SucceededAsync(List<Task> commands)
    {
        try
        {
            await Task.WhenAll(commands).ConfigureAwait(false);
            return true;
        }
        catch (RedisException)
        {
            return false;
        }
    }

    private async ValueTask<bool> RefreshWithOptionsAsync<T>(CacheKey cacheKey, HashCacheEntryOptions options, CachePolicy? policy, ICacheValueSerializer? writer, CancellationToken token, SendTrace? trace = null, bool requireKey = false, bool expiryOnly = false)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        var expiration = GetExpiration(options, policy);
        var now = Clock.GetUtcNow();
        var ret = false;
        NoteWritten(redisKey);
        var operation = StartOperation<T>(nameof(RefreshAsync));
        try
        {
            if (expiration < now && !requireKey)
            {
                ret = await _remove.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return s.Self.Database.KeyDeleteAsync(s.Key, CommandFlags.DemandMaster).AsValueTask();
                },
                (Self: this, Key: redisKey),
                default,
                token).ConfigureAwait(false);
            }
            else
            {
                ret = await RefreshInTransactionAsync<T>(cacheKey, redisKey, options, expiration, now, writer, trace, requireKey, expiryOnly, token).ConfigureAwait(false);
            }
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
            LogRedisHashCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }

        return ret;
    }

    private async ValueTask<bool> RefreshInTransactionAsync<T>(CacheKey cacheKey, RedisKey redisKey, HashCacheEntryOptions options, DateTimeOffset expiration, DateTimeOffset now, ICacheValueSerializer? writer, SendTrace? trace, bool requireKey, bool expiryOnly, CancellationToken token)
    {
        await EnsureConnectedAsync(_atMostOnceWrite, token).ConfigureAwait(false);
        var expired = expiration < now;
        var refresh = HashRefresh.Pool.Rent();
        try
        {
            // Serialized once, before the pipeline: a value that cannot be serialized is no Redis failure, and each attempt queues the same bytes. The holder keeps it, so a refresh that waits on Redis carries one reference across the wait.
            var metadata = expired || expiryOnly ? default : SerializeMetadataWrite(Logged(cacheKey, redisKey, typeof(T)), options.Metadata, writer);
            refresh.Start(this, redisKey, expiration, expired, requireKey, expiryOnly, metadata, trace);

            var refreshed = await RefreshFor(expired, requireKey, changesMetadata: !expiryOnly).ExecuteAsync(static (refresh, token) => refresh.Cache.RefreshOnceAsync(refresh, token), refresh, false, token).ConfigureAwait(false);

            // Not for a call the pipeline gave up, as an open breaker does: no transaction was sent.
            if (!refreshed && refresh.Ran)
            {
                LogRedisTransactionFailed();
            }

            return refreshed;
        }
        finally
        {
            refresh.Metadata.Dispose();
            refresh.Clear();
            HashRefresh.Pool.Return(refresh);
        }
    }

    /// <summary>The pipeline of a refresh. Metadata is not written or cleared again once that may have landed: it would undo the metadata a peer wrote since or, on a key a peer removed since, leave a hash of the metadata alone. A removal that needs the hash to be there is not run twice either: it would answer that there was none.</summary>
    private IResiliencePipeline RefreshFor(bool expired, bool requireKey, bool changesMetadata)
    {
        if (expired)
        {
            return requireKey ? _atMostOnceRemove : _remove;
        }

        return changesMetadata ? _atMostOnceWrite : _write;
    }

    /// <summary>One attempt of a refresh. StackExchange.Redis runs a transaction once, and executing the same one again sends nothing and answers true, so each attempt builds its own. An attempt whose life left is under 1 ms sends nothing and answers false.</summary>
    private ValueTask<bool> RefreshOnceAsync(HashRefresh refresh, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        refresh.Ran = true;
        var expires = !refresh.Expired && refresh.Expiration != DateTimeOffset.MaxValue;
        var left = expires ? refresh.Expiration - Clock.GetUtcNow() : TimeSpan.Zero;
        if (expires && !RedisUtils.Sendable(left))
        {
            return new ValueTask<bool>(false);
        }

        var commands = refresh.Trace is null ? null : new List<Task>();
        var transaction = Database.CreateTransaction();
        if (refresh.RequireKey)
        {
            // A refresh that reports acts on a hash that is there, and on nothing otherwise: the library's own would make a key of the metadata alone. The condition is held under WATCH, so the key cannot become another type, or go, between it and the commit.
            transaction.AddCondition(Condition.HashLengthGreaterThan(refresh.Key, 0));
        }

        if (refresh.Expired)
        {
            var deleted = transaction.KeyDeleteAsync(refresh.Key, QueuedFlags(commands));
            deleted.Forget();
            commands?.Add(deleted);
        }
        else
        {
            if (!refresh.ExpiryOnly)
            {
                QueueMetadataWrite(transaction, refresh.Key, refresh.Metadata, commands);
            }

            QueueExpirationUpdate(transaction, refresh.Key, expires ? left : null, commands);
        }

        return refresh.Trace is null ? ExecuteUntracedAsync(transaction, token) : ExecuteTracedAsync(transaction, refresh.Trace, commands!, token);
    }

    private async ValueTask<bool> RefreshCoreAsync<T>(CacheKey cacheKey, DateTimeOffset localExpiration, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        LogRefreshingKey(Logged(cacheKey, redisKey, typeof(T)), localExpiration);
        var ret = false;
        NoteWritten(redisKey);
        var operation = StartOperation<T>();
        try
        {
            ret = localExpiration != DateTimeOffset.MaxValue
                ? await _write.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return s.Self.Database.KeyExpireAsync(s.Key, s.Self.LifeLeft(s.LocalExpiration), s.Self.RefreshFlags).AsValueTask();
                },
                (Self: this, Key: redisKey, LocalExpiration: localExpiration),
                default,
                token).ConfigureAwait(false)
                : await _write.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return s.Self.Database.KeyPersistAsync(s.Key, s.Self.RefreshFlags).AsValueTask();
                },
                (Self: this, Key: redisKey),
                default,
                token).ConfigureAwait(false);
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
            LogRedisHashCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }

        return ret;
    }

    /// <summary>What each attempt of a refresh needs to build its transaction. Rented from <see cref="Pool"/> for one call.</summary>
    private sealed class HashRefresh
    {
        public static readonly AttemptPool<HashRefresh> Pool = new();

        public RedisHashCache Cache { get; private set; } = null!;

        public RedisKey Key { get; private set; }

        public DateTimeOffset Expiration { get; private set; }

        /// <summary>The expiry had passed when the call began: the attempt removes the key.</summary>
        public bool Expired { get; private set; }

        public bool RequireKey { get; private set; }

        public bool ExpiryOnly { get; private set; }

        public MetadataWrite Metadata { get; private set; }

        public SendTrace? Trace { get; private set; }

        /// <summary>An attempt started. False after the call, the pipeline gave it up without one.</summary>
        public bool Ran { get; set; }

        public void Start(RedisHashCache cache, RedisKey key, DateTimeOffset expiration, bool expired, bool requireKey, bool expiryOnly, MetadataWrite metadata, SendTrace? trace)
        {
            Cache = cache;
            Key = key;
            Expiration = expiration;
            Expired = expired;
            RequireKey = requireKey;
            ExpiryOnly = expiryOnly;
            Metadata = metadata;
            Trace = trace;
        }

        /// <summary>Drops every reference, so a pooled holder keeps nothing of the call alive.</summary>
        public void Clear()
        {
            Start(null!, default, default, false, false, false, default, null);
            Ran = false;
        }
    }
}
