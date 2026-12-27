using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

/// <summary>The stores of the framed branch that hold an instant: one helper for a caller's instant and for a generated value, and the add that evaluates its anchor at every attempt.</summary>
internal sealed partial class RedisCache
{
    /// <summary>A caller's instant validated as today, with its anchor: the timestamp first, then the UTC reading of <see cref="RedisCacheBase.CallerDuration(DateTimeOffset, string?)"/>. "Never" takes none.</summary>
    private TimeSpan CallerDurationAnchored(DateTimeOffset expiration, out WriteAnchor anchor, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        anchor = default;
        if (expiration == DateTimeOffset.MaxValue)
        {
            return CallerDuration(expiration, paramName);
        }

        var stamp = Clock.GetTimestamp();
        var duration = CallerDuration(expiration, paramName);
        anchor = new WriteAnchor(stamp, duration);
        return duration;
    }

    /// <summary>A caller's duration made a deadline with its anchor: the timestamp, then the one UTC reading that makes the deadline.</summary>
    private DateTimeOffset ExpirationAnchored(TimeSpan expiration, out WriteAnchor anchor, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        var duration = CallerDuration(expiration, paramName);
        anchor = WriteAnchor.Capture(Clock, duration, out var deadline);
        return deadline;
    }

    /// <summary>A caller's instant validated with its anchor: the timestamp, then the one UTC reading that validates it and gives its life.</summary>
    private DateTimeOffset ExpirationAnchored(DateTimeOffset expiration, out WriteAnchor anchor, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        anchor = default;
        if (expiration == DateTimeOffset.MaxValue)
        {
            return expiration;
        }

        var stamp = Clock.GetTimestamp();
        var now = Clock.GetUtcNow();
        CacheExpiration.ThrowIfNotFuture(expiration, now, paramName);
        anchor = new WriteAnchor(stamp, expiration - now);
        return expiration;
    }

    /// <summary>The framed single-key set: a caller's instant is a store with an instant, a duration is counted from the store.</summary>
    private ValueTask<bool> SetFramedAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, TimeSpan duration, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        format.Frame.Until is { } until
            ? StoreGeneratedUntilAsync(cacheKey, redisKey, value, until, format.Frame.Anchor, format, null, token)
            : SetInternalAsync(cacheKey, redisKey, value, duration, format, token);

    /// <summary>The generated store of a run on the framed branch: one clock reading before the value is serialized is the frame expiration and the run's, unless the caller's instant rides in the format.</summary>
    private ValueTask<bool> StoreGeneratedAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, TimeSpan lifetime, TFormat format, IInFlightEnd<T?> run, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        DateTimeOffset until;
        WriteAnchor anchor;
        if (format.Frame.Until is { } at)
        {
            until = at;
            anchor = format.Frame.Anchor;
        }
        else
        {
            anchor = WriteAnchor.Capture(Clock, lifetime, out until);
        }

        return StoreGeneratedUntilAsync(cacheKey, redisKey, value, until, anchor, format, run, token);
    }

    /// <summary>A store that holds an instant: <paramref name="until"/> is the frame expiration, the bound of every send and the run's expiration. Each send takes the remainder of <paramref name="anchor"/> on both clocks plus the window of its form, and sends nothing once that remainder is not positive.</summary>
    private async ValueTask<bool> StoreGeneratedUntilAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, DateTimeOffset until, WriteAnchor anchor, TFormat format, IInFlightEnd<T?>? run, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        bool ret = default;
        token.ThrowIfCancellationRequested();

        if (!IsConnected)
        {
            return false;
        }

        NoteWritten(redisKey);
        var operation = StartOperation<T>(nameof(SetAsync));
        try
        {
            if (IsDefault(value) && !_cacheNullValues)
            {
                // False when the removal failed or the pipeline gave it up, as an open breaker does: the old value is still there.
                ret = await RemoveAsync<T>(redisKey, token).ConfigureAwait(false);
            }
            else
            {
                var (serialized, payload) = IsDefault(value) ? (RedisValue.EmptyString, default(SerializedPayload)) : SerializeValue(value, format);
                _auditKeySize?.Invoke(Logged(cacheKey, redisKey, typeof(T)), serialized);
                using (payload)
                {
                    var stored = FramedUntil(serialized, until, format.Frame, payload.HeadRoom).Stored;
                    ret = await WriteFramedUntilAsync(redisKey, stored, until, anchor, token).ConfigureAwait(false);
                }

                if (ret && run is not null)
                {
                    run.Expiration = until == DateTimeOffset.MaxValue ? null : until;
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

        return ret;
    }

    private ValueTask<bool> WriteFramedUntilAsync(RedisKey redisKey, RedisValue stored, DateTimeOffset until, WriteAnchor anchor, CancellationToken token) =>
        _write.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            return s.Self.SendFormLeft(s.Stored, s.Until, s.Anchor) is { } send
                ? s.Self.Database.StringSetAsync(s.Key, send.Bytes, send.Ttl, When.Always, CommandFlags.DemandMaster).AsValueTask()
                : new ValueTask<bool>(false);
        },
        (Self: this, Key: redisKey, Stored: stored, Until: until, Anchor: anchor),
        default,
        token);

    /// <summary>The send form of a relative life, or of an instant through its anchor; null once the instant's remainder is not positive.</summary>
    private (RedisValue Bytes, TimeSpan Ttl)? SendFormOf(RedisValue stored, TimeSpan life, DateTimeOffset? until, in WriteAnchor anchor) =>
        until is { } at ? SendFormLeft(stored, at, anchor) : SendForm(stored, life);
}
