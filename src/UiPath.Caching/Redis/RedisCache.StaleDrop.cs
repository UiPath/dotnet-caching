namespace UiPath.Caching.Redis;

/// <summary>The checked removal of a key's expired copy, for a generated value that skips fail-safe and is not written here. A Redis-only cache keeps no note of a copy it could not remove.</summary>
internal sealed partial class RedisCache
{
    /// <summary>The removal for a layered cache, which notes the key when it fails, so a failure is reported here and not logged away.</summary>
    ValueTask IStaleCopyTier.DropStaleCopyAsync<T>(CacheKey cacheKey, CancellationToken token) =>
        EntryMetadataEnabled ? RemoveStaleCopyAsync<T>(ToRedisKey(cacheKey, token), token) : default;

    /// <summary>The removal for this provider's own generated value: best effort, a failure is logged.</summary>
    private async ValueTask DropStaleCopyAsync<T>(RedisKey redisKey, CancellationToken token)
    {
        try
        {
            await RemoveStaleCopyAsync<T>(redisKey, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // The caller has its value; the removal is best effort.
        }
        catch (StaleCopyUnansweredException)
        {
            // The pipeline gave the call up, as an open breaker does on every call: a Warning each time would flood the log. This cache keeps no note, so the copy may stay.
            LogStaleCopyRemovalUnanswered();
        }
        catch (Exception ex)
        {
            LogRedisCacheException(ex);
        }
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "The removal of an expired copy was given up by the resilience pipeline, so the copy may stay.")]
    private partial void LogStaleCopyRemovalUnanswered();

    /// <summary>
    /// Removes the key's copy while it is in its stale window, so no fallback adopts it again: read on the master, then deleted only if the key still
    /// holds the same bytes. A fresh value, a value with no window and a key that changed since the read stay. A failure is thrown, and so is a read or a removal the resilience pipeline gave up.
    /// </summary>
    private async ValueTask RemoveStaleCopyAsync<T>(RedisKey redisKey, CancellationToken token)
    {
        var (value, life) = await ReadAtomicAsync(redisKey, token, onMaster: true).ConfigureAwait(false);
        if (!life.IsAnchored)
        {
            // The pipeline gave the read up, as an open breaker does, so it says nothing about the key.
            throw new StaleCopyUnansweredException("The read of the key's expired copy was not answered");
        }

        if (value.IsNull || !TryReadFrame(value, out var frame, decodeETag: false) || !frame.HasWindow)
        {
            return;
        }

        var (_, _, fresh, observed) = JudgeAnchoredWindow(frame, life);
        if (!fresh && observed.IsSet)
        {
            await RemoveIfUnchangedAsync<T>(redisKey, value, token, throwFailure: true).ConfigureAwait(false);
        }
    }
}
