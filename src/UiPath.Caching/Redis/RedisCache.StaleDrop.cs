namespace UiPath.Caching.Redis;

/// <summary>The checked removal of a key's expired copy, for a generated value that skips fail-safe and is not written here.</summary>
internal sealed partial class RedisCache
{
    ValueTask IStaleCopyTier.DropStaleCopyAsync<T>(CacheKey cacheKey, CancellationToken token) =>
        EntryMetadataEnabled ? DropStaleCopyAsync<T>(ToRedisKey(cacheKey, token), token) : default;

    /// <summary>
    /// Removes the key's copy while it is in its stale window, so no fallback adopts it again: read on the master, then deleted only if the key still
    /// holds the same bytes. A fresh value, a value with no window and a key that changed since the read stay. Best effort: a failure is logged.
    /// </summary>
    private async ValueTask DropStaleCopyAsync<T>(RedisKey redisKey, CancellationToken token)
    {
        try
        {
            var (value, life) = await ReadAtomicAsync(redisKey, token, onMaster: true).ConfigureAwait(false);
            if (!life.IsAnchored || value.IsNull || !TryReadFrame(value, out var frame, decodeETag: false) || !frame.HasWindow)
            {
                return;
            }

            var (_, _, fresh, observed) = JudgeAnchoredWindow(frame, life);
            if (!fresh && observed.IsSet)
            {
                await RemoveIfUnchangedAsync<T>(redisKey, value, token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // The caller has its value; the removal is best effort.
        }
        catch (Exception ex)
        {
            LogRedisCacheException(ex);
        }
    }
}
