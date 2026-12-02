using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

/// <summary>The entry read under a format with a window: the anchored read first, since only it can say "fresh" and publish a deadline.</summary>
internal sealed partial class RedisCache
{
    /// <summary>The entry read using only the anchored observation.</summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2436:Types and methods should not have too many generic parameters", Justification = "The struct format and result shape keep the shared Redis read free of boxing and virtual dispatch. The entry value and shaped result types are separate type parameters.")]
    private async ValueTask<TResult> GetCacheEntryAnchoredAsync<T, TFormat, TShape, TResult>(CacheKey cacheKey, TFormat format, string methodName, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TShape : struct, IReadShape<T, TResult>
    {
        var ret = StartEntryRead<T>(cacheKey, methodName, out var redisKey, out var operation, out var connected, token);
        if (!connected)
        {
            return TShape.Of(ret, false, redisKey, operation);
        }

        var expired = false;
        try
        {
            var (value, life) = await ReadAtomicAsync(redisKey, token).ConfigureAwait(false);
            if (!life.IsAnchored)
            {
                return TShape.Of(ret, false, redisKey, operation);
            }

            (var entry, _, expired, var unreadable) = InterpretEntryRead<T, TFormat>(redisKey, value, life, null, format);
            ret = entry ?? ret;

            await RemoveUnreadableEntryAsync<T>(redisKey, value, unreadable, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex) when (format.Handles(ex))
        {
            LogRedisCacheException(ex);
        }
        finally
        {
            TrackEntryRead(ref operation, ret, redisKey, TShape.DeferTelemetry);
        }

        return TShape.Of(ret, expired, redisKey, operation);
    }
}
