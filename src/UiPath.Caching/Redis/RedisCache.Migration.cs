using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache
{
    public ValueTask<StoreOutcome> WriteAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        _libraryFrames is null ? WritePlainAsync(cacheKey, value, expiration, policy, token) : WriteLibraryAsync(cacheKey, value, expiration, policy, token);

    public async ValueTask<AddOutcome> TryCreateAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        RedisKey redisKey;
        RedisValue serialized;
        SerializedPayload payload;
        TimeSpan duration;
        long since;
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            if (token.IsCancellationRequested || !IsConnected || !TryToRedisKey(cacheKey, token, out redisKey))
            {
                return AddOutcome.NotSent;
            }

            since = Clock.GetTimestamp();
            duration = CallerDuration(expiration);
            if (IsDefault(value))
            {
                if (!_cacheNullValues || duration <= TimeSpan.Zero)
                {
                    return AddOutcome.NotSent;
                }

                (serialized, payload) = (RedisValue.EmptyString, default(SerializedPayload));
            }
            else
            {
                var format = FormatFor(policy, forWrite: true);
                (serialized, payload) = format.IsDefault ? SerializeValue(value, default(PlainFormat)) : SerializeValue(value, format);
                _auditKeySize?.Invoke(Logged(cacheKey, redisKey, typeof(T)), serialized);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogRedisCacheException(ex);
            return AddOutcome.NotSent;
        }

        var trace = new SendTrace();
        using (payload)
        {
            NoteWritten(redisKey);
            var operation = StartOperation<T>(nameof(TryCreateAsync));
            var added = false;
            try
            {
                added = await _atMostOnceWrite.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return s.Self.SendCreateOnceAsync(s.Key, s.Serialized, s.Life, s.Trace);
                },
                (Self: this, Key: redisKey, Serialized: serialized, Life: new SendLife(duration, since), Trace: trace),
                default,
                token).ConfigureAwait(false);
                operation.Stop();
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                operation.Cancel();
            }
            catch (Exception ex)
            {
                operation.Stop();
                LogRedisCacheException(ex);
            }
            finally
            {
                NoteWritten(redisKey);
                operation.Track(added);
            }
        }

        // An answered false is the key already holding a value; a retry after an unanswered send stays unknown, since the first may have added.
        return trace.Outcome() switch
        {
            StoreOutcome.Committed => AddOutcome.Added,
            StoreOutcome.Failed => AddOutcome.Exists,
            StoreOutcome.NotSent => AddOutcome.NotSent,
            _ => AddOutcome.Unknown,
        };
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<StoreOutcome> DeleteAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        RedisKey redisKey;
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            if (token.IsCancellationRequested || !IsConnected || !TryToRedisKey(cacheKey, token, out redisKey))
            {
                return StoreOutcome.NotSent;
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogRedisCacheException(ex);
            return StoreOutcome.NotSent;
        }

        var trace = new SendTrace();
        try
        {
            await SendDeleteAsync<T>(redisKey, trace, token).ConfigureAwait(false);
            return trace.Outcome();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return trace.Outcome();
        }
    }

    /// <summary>One attempt of <c>TryCreateAsync</c> with the life left now; nothing is sent, nor marked sent, once that life has run out.</summary>
    private ValueTask<bool> SendCreateOnceAsync(RedisKey key, RedisValue serialized, SendLife life, SendTrace trace)
    {
        var left = life.Left(Clock);
        if (!RedisUtils.Sendable(left))
        {
            return new ValueTask<bool>(false);
        }

        trace.MarkSent();
        return _readsTombstones
            ? trace.AcknowledgeAsync((Self: this, Key: key, Value: serialized, Left: left), static c => c.Self.AddOverTombstoneAsync(c.Key, c.Value, c.Left).AsTask())
            : trace.AcknowledgeAsync((Self: this, Key: key, Value: serialized, Left: left), static c => c.Self.Database.StringSetAsync(c.Key, c.Value, c.Left, When.NotExists, CommandFlags.DemandMaster));
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<StoreOutcome> WritePlainAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
    {
        RedisKey redisKey;
        ValueFormat format;
        SendLife duration;
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            if (token.IsCancellationRequested || !IsConnected || !TryToRedisKey(cacheKey, token, out redisKey))
            {
                return StoreOutcome.NotSent;
            }

            // The migration seam writes plain values, so it asks for no frame and keeps today's conversion of the instant.
            format = FormatFor(policy, forWrite: true);
            var since = Clock.GetTimestamp();
            duration = new SendLife(CallerDuration(expiration), since);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogRedisCacheException(ex);
            return StoreOutcome.NotSent;
        }

        var trace = new SendTrace();
        try
        {
            if (format.IsDefault)
            {
                await SendSetAsync(cacheKey, redisKey, value, duration, default(PlainFormat), trace, token).ConfigureAwait(false);
            }
            else
            {
                await SendSetAsync(cacheKey, redisKey, value, duration, format, trace, token).ConfigureAwait(false);
            }

            return trace.Outcome();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return trace.Outcome();
        }
    }

    /// <summary>The write of <c>SetAsync</c>, with the trace owned by this one command through every retry.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask SendSetAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, SendLife expiration, TFormat format, SendTrace trace, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        NoteWritten(redisKey);
        var operation = StartOperation<T>(nameof(SetAsync));
        var ret = false;
        try
        {
            if (IsDefault(value))
            {
                if (_cacheNullValues && expiration.Life > TimeSpan.Zero)
                {
                    ret = await _write.ExecuteAsync(static (s, token) =>
                    {
                        token.ThrowIfCancellationRequested();
                        return s.Self.SendSetOnceAsync(s.Key, s.Value, s.Life, s.Trace);
                    },
                    (Self: this, Key: redisKey, Value: RedisValue.EmptyString, Life: expiration, Trace: trace),
                    default,
                    token).ConfigureAwait(false);
                }
                else
                {
                    ret = await SendDeleteAsync<T>(redisKey, trace, token).ConfigureAwait(false);
                }
            }
            else
            {
                var (serialized, payload) = SerializeValue(value, format);
                _auditKeySize?.Invoke(Logged(cacheKey, redisKey, typeof(T)), serialized);
                using (payload)
                {
                    ret = await _write.ExecuteAsync(static (s, token) =>
                    {
                        token.ThrowIfCancellationRequested();
                        return s.Self.SendSetOnceAsync(s.Key, s.Serialized, s.Life, s.Trace);
                    },
                    (Self: this, Key: redisKey, Serialized: serialized, Life: expiration, Trace: trace),
                    default,
                    token).ConfigureAwait(false);
                }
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
            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }
    }

    /// <summary>One attempt of <c>SetAsync</c> with the life left now; nothing is sent, nor marked sent, once that life has run out.</summary>
    private ValueTask<bool> SendSetOnceAsync(RedisKey key, RedisValue value, SendLife life, SendTrace trace)
    {
        var left = life.Left(Clock);
        if (!RedisUtils.Sendable(left))
        {
            return new ValueTask<bool>(false);
        }

        trace.MarkSent();
        return trace.AcknowledgeAsync((Self: this, Key: key, Value: value, Left: left), static c => c.Self.Database.StringSetAsync(c.Key, c.Value, c.Left, When.Always, CommandFlags.DemandMaster));
    }

    /// <summary>The delete of <c>RemoveAsync</c>, with the trace owned by this one command through every retry.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> SendDeleteAsync<T>(RedisKey redisKey, SendTrace trace, CancellationToken token)
    {
        var ret = false;
        token.ThrowIfCancellationRequested();
        NoteWritten(redisKey);
        var operation = StartOperation<T>();
        try
        {
            ret = await _remove.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                s.Trace.MarkSent();
                return s.Trace.AcknowledgeRanAsync((s.Self, s.Key), static c => c.Self.RemoveKeyAsync(c.Key));
            },
            (Self: this, Key: redisKey, Trace: trace),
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
            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }

        return ret;
    }
}
