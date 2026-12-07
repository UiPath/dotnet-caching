using System.Runtime.CompilerServices;
using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache : IStampedTier
{
    public ValueTask<(SnapshotRead<T> Snapshot, object? Stamp)> ReadStampedAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var format = FormatFor(policy, forWrite: false);
        if (FrameFor(policy) is { Window.Ticks: > 0 } frame)
        {
            return format.Sniff
                ? ReadStampedCoreAsync<T, FramedFormat<ValueFormat>>(cacheKey, new(format, frame), token)
                : ReadStampedCoreAsync<T, FramedFormat<PlainFormat>>(cacheKey, new(default, frame), token);
        }

        return format.Sniff
            ? ReadStampedCoreAsync<T, ValueFormat>(cacheKey, format, token)
            : ReadStampedCoreAsync<T, PlainFormat>(cacheKey, default, token);
    }

    public ValueTask<StampedWrite> WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, object? stamp, CancellationToken token) =>
        WriteIfStampAsync(cacheKey, value, expiration, policy, stamp, default, token);

    public bool Holds<T>(object? stamp, T? value, CachePolicy? policy)
    {
        if (stamp is not RedisValue expected || expected.IsNull)
        {
            return false;
        }

        try
        {
            // A frame holds the value as its inner bytes.
            ReadOnlyMemory<byte> held = TryReadFrame(expected, out var frame) ? frame.Inner : expected;
            if (IsDefault(value))
            {
                return held.IsEmpty;
            }

            var format = FormatFor(policy, forWrite: true, alsoReads: true);
            var (serialized, payload) = format.IsDefault
                ? SerializeValue(value, default(PlainFormat))
                : SerializeValue(value, format);
            using (payload)
            {
                ReadOnlyMemory<byte> candidate = serialized;
                return held.Span.SequenceEqual(candidate.Span);
            }
        }
        catch (Exception)
        {
            return false;
        }
    }

    /// <summary>The stamped write with the anchor of its deadline; a caller without one has its instant anchored here when a frame is written.</summary>
    internal ValueTask<StampedWrite> WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, object? stamp, WriteAnchor anchor, CancellationToken token, EntryValidators? validators = null)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        var expected = stamp is RedisValue seen ? seen : RedisValue.Null;
        var frame = FrameFor(policy, validators);
        if (!frame.IsNone)
        {
            // Both branches of the stamped write take the one anchor of the deadline; a step back that already happened is the boundary.
            if (!anchor.IsSet && expiration != DateTimeOffset.MaxValue && WriteAnchor.Validate(Clock, expiration, out anchor) is null)
            {
                return new ValueTask<StampedWrite>(StampedWrite.Failed);
            }

            var anchored = new AnchoredWriteDeadline(expiration, anchor);
            return format.IsDefault
                ? WriteIfStampCoreAsync(cacheKey, redisKey, value, anchored, expected, new FramedFormat<PlainFormat>(default, frame), token)
                : WriteIfStampCoreAsync(cacheKey, redisKey, value, anchored, expected, new FramedFormat<ValueFormat>(format, frame), token);
        }

        return format.IsDefault
            ? WriteIfStampCoreAsync(cacheKey, redisKey, value, new PlainWriteDeadline(expiration), expected, default(PlainFormat), token)
            : WriteIfStampCoreAsync(cacheKey, redisKey, value, new PlainWriteDeadline(expiration), expected, format, token);
    }

    private async ValueTask<(SnapshotRead<T> Snapshot, object? Stamp)> ReadStampedCoreAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var raw = new StrongBox<RedisValue>();
        var snapshot = await ReadSnapshotInternalAsync<T, TFormat>(cacheKey, format, token, raw).ConfigureAwait(false);
        // An expired frame is absent, and its bytes are the stamp, so the write replaces exactly them.
        return (snapshot, snapshot.Outcome is SnapshotOutcome.Found or SnapshotOutcome.Unreadable || (snapshot.Outcome == SnapshotOutcome.Absent && TryReadFrame(raw.Value, out _)) ? (object)raw.Value : null);
    }

    private async ValueTask<StampedWrite> WriteIfStampCoreAsync<T, TFormat, TDeadline>(CacheKey cacheKey, RedisKey redisKey, T? value, TDeadline deadline, RedisValue expected, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        token.ThrowIfCancellationRequested();
        if (!IsConnected)
        {
            return default;
        }

        var operation = StartOperation<T>(nameof(WriteIfStampAsync));
        var result = StampedWrite.Failed;
        try
        {
            var isNull = IsDefault(value);
            if (!CanStore(cacheKey, redisKey, isNull, typeof(T)))
            {
                operation.Stop();
                return default;
            }

            NoteWritten(redisKey);
            var (serialized, payload) = isNull ? (RedisValue.EmptyString, default(SerializedPayload)) : SerializeValue(value, format);
            _auditKeySize?.Invoke(Logged(cacheKey, redisKey, typeof(T)), serialized);
            using (payload)
            {
                if (!NeverFramed<TFormat>())
                {
                    serialized = FramedUntil(serialized, deadline.At, format.Frame, payload.HeadRoom).Stored;
                }

                var written = await _write.ExecuteAsync(static async (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    if (!s.Expected.IsNull)
                    {
                        // The compare-and-set asks for the send form at the send of the command it picks.
                        return await s.Self.ReplaceIfUnchangedAsync(s.Key, s.Expected, s.Serialized, s.Deadline, new ChangeRun()).ConfigureAwait(false);
                    }

                    return s.Deadline.Send(s.Self, s.Serialized) is { } send
                        ? await s.Self.StoreIfAbsentAsync(s.Key, send.Bytes, send.Ttl).ConfigureAwait(false)
                        : null;
                },
                (Self: this, Key: redisKey, Serialized: serialized, Deadline: deadline, Expected: expected),
                null,
                token).ConfigureAwait(false);
                result = written switch
                {
                    true => StampedWrite.Won,
                    false => StampedWrite.Lost,
                    _ => StampedWrite.Failed,
                };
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
            result = StampedWrite.Failed;
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(result != StampedWrite.Failed);
        }

        return result;
    }
}
