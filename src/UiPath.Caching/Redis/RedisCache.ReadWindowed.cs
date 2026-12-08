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
        StartEntryRead<T>(cacheKey, methodName, out var redisKey, out var operation, out var connected, token);
        if (!connected)
        {
            return TShape.Of(DefaultEntry<T>(), fromRead: false, expired: false, redisKey, operation);
        }

        // The miss entry is made only when the read ends without one, and after the read is reported. A hit would discard it.
        ICacheEntry<T?>? ret = null;

        var expired = false;
        // Until the server answers, a failure says nothing about the key: the miss it leaves is unconfirmed.
        var answered = false;
        try
        {
            var (value, life) = await ReadAtomicAsync(redisKey, token).ConfigureAwait(false);
            if (!life.IsAnchored)
            {
                // The pipeline gave its default: the read was refused.
                ret = UnconfirmedMiss<T>.Instance;
                return TShape.Of(ret, fromRead: true, expired: false, redisKey, operation);
            }

            answered = true;

            (var entry, _, expired, var unreadable) = InterpretEntryRead<T, TFormat>(redisKey, value, life, null, format);
            ret = entry;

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
            if (!answered)
            {
                ret = UnconfirmedMiss<T>.Instance;
            }
        }
        finally
        {
            // Reported from what the read found. The miss entry is made after this, so a factory that throws replaces no exception of the read and leaves no read unreported.
            TrackEntryRead(ref operation, ret is { Found: true }, redisKey, TShape.DeferTelemetry);
        }

        return TShape.Of(ret ?? MissAfterRead<T>(operation, redisKey, TShape.DeferTelemetry), fromRead: ret is not null, expired, redisKey, operation);
    }
}
