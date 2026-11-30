using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

/// <summary>The entry read under a format with a window: the anchored read first, since only it can say "fresh" and publish a deadline.</summary>
internal sealed partial class RedisCache
{
    private async ValueTask<ICacheEntry<T?>> GetCacheEntryAnchoredAsync<T, TFormat>(CacheKey cacheKey, TFormat format, string methodName, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        token.ThrowIfCancellationRequested();
        var redisKey = ToRedisKey(cacheKey, token);
        if (!IsConnected)
        {
            return DefaultEntry<T>();
        }

        var operation = StartOperation<T>(methodName);
        ICacheEntry<T?> ret = DefaultEntry<T>();
        try
        {
            var (value, life) = await ReadAtomicAsync(redisKey, token).ConfigureAwait(false);
            if (!life.IsAnchored)
            {
                operation.Stop();
                return ret;
            }

            var (found, deserialized, unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, life, format, out _, out var frame);
            if (found)
            {
                ret = EntryOf(deserialized, frame.LogicalExpiration ?? DateTimeOffset.MaxValue, frame);
            }

            if (unreadable != 0)
            {
                await RemoveUnreadableAsync<T>(redisKey, value, unreadable, token).ConfigureAwait(false);
            }

            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex) when (format.Handles(ex))
        {
            operation.Stop();
            LogRedisCacheException(ex);
        }
        finally
        {
            TrackRead(operation, ret.Found, redisKey);
        }

        return ret;
    }
}
