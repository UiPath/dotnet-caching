using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache
{
    /// <summary>Answers the value and remaining lifetime of an existing key, otherwise stores the value.</summary>
    private const string FillScript = "local v = redis.call('GET', KEYS[1]) if v then return {v, redis.call('PTTL', KEYS[1])} end if tonumber(ARGV[2]) > 0 then redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2]) else redis.call('SET', KEYS[1], ARGV[1]) end return false";

    private const int FillAttempts = 3;

    private const string ExpirationPassed = "the requested expiration passed before the write, so the entry would retain nothing";

    // Set by the first fill script that succeeds; until then an error the server replies with counts as a refusal (a timeout, a lost connection or a transient reply does not count).
    private volatile bool _fillScriptWorked;

    private enum ChangeStep
    {
        Settled,
        Stopped,
        Lost,
    }

    public ValueTask<FillResult<T>> TryFillAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        EntryMetadataEnabled
            ? TryFillCoreAsync(cacheKey, value, ExpirationAnchored(expiration, out var anchor), policy, default, token, anchor)
            : TryFillCoreAsync(cacheKey, value, GetExpiration(expiration), policy, default, token);

    public ValueTask<FillResult<T>> TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        EntryMetadataEnabled
            ? TryFillCoreAsync(cacheKey, value, ExpirationAnchored(expiration, out var anchor), policy, default, token, anchor)
            : TryFillCoreAsync(cacheKey, value, GetExpiration(expiration), policy, default, token);

    public ValueTask<FillResult<T>> TryFillAfterAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, TimeSpan generatorElapsed, CachePolicy? policy, CancellationToken token) =>
        EntryMetadataEnabled
            ? TryFillCoreAsync(cacheKey, value, ExpirationAnchored(expiration, out var anchor), policy, NewFence(generatorElapsed), token, anchor)
            : TryFillCoreAsync(cacheKey, value, GetExpiration(expiration), policy, NewFence(generatorElapsed), token);

    public ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        EntryMetadataEnabled
            ? SetIfChangedCoreAsync(cacheKey, value, comparer, ExpirationAnchored(expiration, out var anchor), policy, token, anchor)
            : SetIfChangedCoreAsync(cacheKey, value, comparer, GetExpiration(expiration), policy, token);

    public ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        EntryMetadataEnabled
            ? SetIfChangedCoreAsync(cacheKey, value, comparer, ExpirationAnchored(expiration, out var anchor), policy, token, anchor)
            : SetIfChangedCoreAsync(cacheKey, value, comparer, GetExpiration(expiration), policy, token);

    /// <summary>The attempts after a plain NX lost: one read of the winner, then whole attempts if it was gone again.</summary>
    private static async ValueTask<FillRaw?> FillAfterAsync<TDeadline>(RedisCache self, RedisKey key, RedisValue serialized, TDeadline until, bool lost, FillFence fence, CancellationToken token)
        where TDeadline : struct, IWriteDeadline
    {
        var read = lost;
        for (var attempt = 0; attempt < FillAttempts; attempt++)
        {
            token.ThrowIfCancellationRequested();
            FillRaw? filled;
            if (read)
            {
                filled = until.Left(self) <= TimeSpan.Zero ? FillRaw.Lapsed : await ReadWinnerAsync(self, key, fence).ConfigureAwait(false);
            }
            else
            {
                filled = await FillOnceAsync(self, key, serialized, until, fence).ConfigureAwait(false);
            }

            read = false;
            if (filled is { } held && (held.IsTombstone || held.IsExpiredFrame))
            {
                filled = await SettleHeldAsync(self, key, held, serialized, until).ConfigureAwait(false);
            }

            if (filled is { } done)
            {
                return done;
            }
        }

        return null;
    }

    private static ValueTask<FillRaw?> SettleHeldAsync<TDeadline>(RedisCache self, RedisKey key, FillRaw held, RedisValue serialized, TDeadline until)
        where TDeadline : struct, IWriteDeadline
    {
        if (held.IsTombstone)
        {
            return SettleTombstoneAsync(self, key, held, serialized, until);
        }

        return SettleExpiredFrameAsync(self, key, held, serialized, until);
    }

    private static ValueTask<FillRaw?> ReadWinnerAsync(RedisCache self, RedisKey key, FillFence fence) =>
        !self._readsTombstones ? ReadPlainWinnerAsync(self, key) : ReadFencedWinnerAsync(self, key, fence);

    private static async ValueTask<FillRaw?> ReadPlainWinnerAsync(RedisCache self, RedisKey key)
    {
        var read = new EntryReadSlot();
        await ReadOnceAsync(self, key, read, atomic: true).ConfigureAwait(false);
        read.TryGet(out var value, out var deadline);
        // Gone again since the NX lost: the caller tries once more.
        if (value.IsNull)
        {
            return null;
        }

        return Winner(self, value, self.Clock.ToDateTimeOffset(deadline));
    }

    private static async ValueTask<FillRaw?> ReadFencedWinnerAsync(RedisCache self, RedisKey key, FillFence fence)
    {
        var (value, left) = await self.ReadWithLifetimeAsync(key).ConfigureAwait(false);
        if (value.IsNull)
        {
            return null;
        }

        return TombstoneValue.TryRead(value, out var grace) ? JudgeTombstone(self, value, grace, left, fence) : Winner(self, value, self.Clock.ToDateTimeOffset(left));
    }

    /// <summary>The fill's verdict on the tombstone it met, as a marker for <see cref="SettleTombstoneAsync"/>.</summary>
    private static FillRaw JudgeTombstone(RedisCache self, RedisValue tombstone, long grace, TimeSpan? left, FillFence fence)
    {
        self.AfterFillRead?.Invoke();
        return TombstoneValue.Judge(grace, left, fence.Active ? fence.ElapsedMilliseconds(self) : null) switch
        {
            TombstoneVerdict.Replace => new FillRaw(false, tombstone, DateTimeOffset.MinValue, IsTombstone: true),
            TombstoneVerdict.Young => FillRaw.Removed,
            _ => new FillRaw(false, tombstone, DateTimeOffset.MinValue, IsRemoved: true, IsTombstone: true),
        };
    }

    /// <summary>Whether a fill takes the fill script. Under a fail-safe window a key outlives its frame, so a refill meets the expired frame, and its SET NX would lose and cost a second round trip. Any other missed key is absent or, for a short time after a removal, a tombstone. It goes as SET NX, since a script costs the client and Redis more.</summary>
    private static bool FillsByScript<TFormat>(TFormat format)
        where TFormat : struct, IValueFormat =>
        format.Frame.Window > TimeSpan.Zero;

    /// <summary>Null when the tombstone changed since it was read, for another attempt.</summary>
    private static async ValueTask<FillRaw?> SettleTombstoneAsync<TDeadline>(RedisCache self, RedisKey key, FillRaw held, RedisValue serialized, TDeadline until)
        where TDeadline : struct, IWriteDeadline
    {
        if (held.IsRemoved)
        {
            // A tombstone with no deadline or one past its grace is what a refresh race leaves; it is put back to its grace and the fill is refused.
            if (TombstoneValue.TryRead(held.Value, out var grace))
            {
                await self.RestoreGraceQuietlyAsync(key, held.Value, grace).ConfigureAwait(false);
            }

            return FillRaw.Removed;
        }

        return await ReplaceHeldAsync(self, key, held, serialized, until).ConfigureAwait(false);
    }

    /// <summary>The expired frame a winner read found is absent: the fill replaces exactly its bytes by compare-and-set, on the deadline and the anchor of the fill. Null when the key changed since it was read, for another attempt.</summary>
    private static ValueTask<FillRaw?> SettleExpiredFrameAsync<TDeadline>(RedisCache self, RedisKey key, FillRaw held, RedisValue serialized, TDeadline until)
        where TDeadline : struct, IWriteDeadline =>
        ReplaceHeldAsync(self, key, held, serialized, until);

    private static async ValueTask<FillRaw?> ReplaceHeldAsync<TDeadline>(RedisCache self, RedisKey key, FillRaw held, RedisValue serialized, TDeadline until)
        where TDeadline : struct, IWriteDeadline
    {
        if (self.BeforeTombstoneSwap is { } hook)
        {
            await hook().ConfigureAwait(false);
        }

        var replaced = await self.ReplaceUntilAsync(key, held.Value, serialized, until).ConfigureAwait(false);
        return replaced switch
        {
            true => new FillRaw(true, RedisValue.Null, DateTimeOffset.MaxValue),
            null => FillRaw.Lapsed,
            false => null,
        };
    }

    /// <summary>A winner a late read found, judged after a tombstone: an expired frame is marked for <see cref="SettleExpiredFrameAsync{TDeadline}"/>, on every node whatever <c>EntryMetadataEnabled</c> says.</summary>
    private static FillRaw Winner(RedisCache self, RedisValue stored, DateTimeOffset expiration) =>
        new(false, stored, expiration, IsExpiredFrame: HoldsExpiredFrame(self, stored, expiration));

    /// <summary>Whether a late read saw an expired frame: a late deadline is never too early, so it may end a frame and never keeps one.</summary>
    private static bool HoldsExpiredFrame(RedisCache self, in RedisValue stored, DateTimeOffset expiration) =>
        TryReadFrame(stored, out var entry) && !self.JudgeFrame(entry, KeyLife.Late(expiration), out var frame) && frame.Expired;

    private static async ValueTask<FillRaw?> FillOnceAsync<TDeadline>(RedisCache self, RedisKey key, RedisValue serialized, TDeadline until, FillFence fence)
        where TDeadline : struct, IWriteDeadline
    {
        if (until.Send(self, serialized) is not { } send)
        {
            return FillRaw.Lapsed;
        }

        if (self.RewriteScriptsOn)
        {
            try
            {
                var milliseconds = send.Ttl == TimeSpan.MaxValue ? 0 : Math.Max(1, (long)Math.Ceiling(send.Ttl.TotalMilliseconds));
                var reply = await self.Database.ScriptEvaluateAsync(FillScript, [key], [send.Bytes, milliseconds], CommandFlags.DemandMaster).ConfigureAwait(false);
                self._fillScriptWorked = true;
                if (reply.IsNull)
                {
                    return new FillRaw(true, RedisValue.Null, DateTimeOffset.MaxValue);
                }

                var parts = ((RedisResult[]?)reply)!;
                var ttl = (long)parts[1];
                var stored = (RedisValue)parts[0];
                TimeSpan? left = ttl < 0 ? null : TimeSpan.FromMilliseconds(ttl);
                return self._readsTombstones && TombstoneValue.TryRead(stored, out var grace)
                    ? JudgeTombstone(self, stored, grace, left, fence)
                    : Winner(self, stored, self.Clock.ToDateTimeOffset(left));
            }
            catch (Exception ex) when (self.FillScriptFailedForGood(ex))
            {
                self._rewriteScriptRefused(ex);
            }
        }

        // A refused script cost a round trip, so the lifetime is worked out again.
        if (until.Send(self, serialized) is not { } again)
        {
            return FillRaw.Lapsed;
        }

        // SET NX is atomic by itself; the read after a lost NX is a snapshot.
        if (await self.Database.StringSetAsync(key, again.Bytes, again.Ttl, When.NotExists, CommandFlags.DemandMaster).ConfigureAwait(false))
        {
            return new FillRaw(true, RedisValue.Null, DateTimeOffset.MaxValue);
        }

        return await ReadWinnerAsync(self, key, fence).ConfigureAwait(false);
    }

    /// <summary>Until one fill script has succeeded any error the server replies with counts as a refusal, like a read script's; after that only a refusal does. A timeout, a lost connection or a transient reply never does.</summary>
    private bool FillScriptFailedForGood(Exception ex) => (!_fillScriptWorked && RedisUtils.IsLastingServerError(ex)) || RedisUtils.RefusesScript(ex);

    private FillFence NewFence(TimeSpan generatorElapsed) => !_readsTombstones ? default : new FillFence(generatorElapsed, Clock.GetTimestamp(), true);

    private ValueTask<FillResult<T>> TryFillCoreAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset deadline, CachePolicy? policy, FillFence fence, CancellationToken token, WriteAnchor anchor = default, EntryValidators? validators = null)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        var frame = FrameFor(policy, validators);
        if (!frame.IsNone)
        {
            frame = frame with { Anchor = anchor };
            return format.IsDefault
                ? TryFillInternalAsync(cacheKey, redisKey, value, deadline, new FramedFormat<PlainFormat>(default, frame), fence, token)
                : TryFillInternalAsync(cacheKey, redisKey, value, deadline, new FramedFormat<ValueFormat>(format, frame), fence, token);
        }

        return format.IsDefault
            ? TryFillInternalAsync(cacheKey, redisKey, value, deadline, default(PlainFormat), fence, token)
            : TryFillInternalAsync(cacheKey, redisKey, value, deadline, format, fence, token);
    }

    private ValueTask<ChangeResult<T>> SetIfChangedCoreAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset deadline, CachePolicy? policy, CancellationToken token, WriteAnchor anchor = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ArgumentNullException.ThrowIfNull(comparer);
        var redisKey = ToRedisKey(cacheKey, token);
        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        var frame = FrameFor(policy);
        if (!frame.IsNone)
        {
            frame = frame with { Anchor = anchor };
            return format.IsDefault
                ? SetIfChangedInternalAsync(cacheKey, redisKey, value, comparer, deadline, new FramedFormat<PlainFormat>(default, frame), token)
                : SetIfChangedInternalAsync(cacheKey, redisKey, value, comparer, deadline, new FramedFormat<ValueFormat>(format, frame), token);
        }

        return format.IsDefault
            ? SetIfChangedInternalAsync(cacheKey, redisKey, value, comparer, deadline, default(PlainFormat), token)
            : SetIfChangedInternalAsync(cacheKey, redisKey, value, comparer, deadline, format, token);
    }

    /// <summary>The fill of one key; the framed branch carries the anchor of its format with the deadline.</summary>
    private ValueTask<FillResult<T>> TryFillInternalAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, DateTimeOffset deadline, TFormat format, FillFence fence, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        NeverFramed<TFormat>()
            ? FillInternalAsync(cacheKey, redisKey, value, new PlainWriteDeadline(deadline), format, fence, token)
            : FillInternalAsync(cacheKey, redisKey, value, new AnchoredWriteDeadline(deadline, format.Frame.Anchor), format, fence, token);

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<FillResult<T>> FillInternalAsync<T, TFormat, TDeadline>(CacheKey cacheKey, RedisKey redisKey, T? value, TDeadline deadline, TFormat format, FillFence fence, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        token.ThrowIfCancellationRequested();

        if (!IsConnected)
        {
            return default;
        }

        var operation = StartOperation<T>(nameof(TryFillAsync));
        FillResult<T> result = default;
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
                    serialized = FramedUntil(serialized, deadline.At, format.Frame, payload.HeadRoom, format.Frame.Stamps ? fence.Age(this) : default).Stored;
                }

                // One plain NX, which a win answers as a write does. Null is a command the pipeline gave up on, which is not a loss.
                var plain = !RewriteScriptsOn || !FillsByScript(format);
                bool? won = plain
                    ? await _atMostOnceWrite.ExecuteAsync(
                        [AsyncMethodBuilder(typeof(Pooled<>))] static async ValueTask<bool?> (s, token) =>
                        {
                            token.ThrowIfCancellationRequested();
                            return s.Deadline.Send(s.Self, s.Serialized) is { } send && await s.Self.Database.StringSetAsync(s.Key, send.Bytes, send.Ttl, When.NotExists, CommandFlags.DemandMaster).ConfigureAwait(false);
                        },
                        (Self: this, Key: redisKey, Serialized: serialized, Deadline: deadline),
                        null,
                        token).ConfigureAwait(false)
                    : false;

                if (won == true)
                {
                    result = new(FillOutcome.Added, default, deadline.At);
                }
                else if (won is not null)
                {
                    result = await FillAfterNxAsync<T, TFormat, TDeadline>(cacheKey, redisKey, serialized, deadline, plain, format, fence, token).ConfigureAwait(false);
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
            result = default;
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(result.Outcome is not (FillOutcome.Failed or FillOutcome.Unreadable));
        }

        return result;
    }

    /// <summary>The fill when its plain NX lost, or when scripts are on and the script decides: the stored value is the answer.</summary>
    private async ValueTask<FillResult<T>> FillAfterNxAsync<T, TFormat, TDeadline>(CacheKey cacheKey, RedisKey redisKey, RedisValue serialized, TDeadline deadline, bool lost, TFormat format, FillFence fence, CancellationToken token, bool reread = true)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        var raw = await _atMostOnceWrite.ExecuteAsync(static (s, token) => FillAfterAsync(s.Self, s.Key, s.Serialized, s.Deadline, s.Lost, s.Fence, token),
        (Self: this, Key: redisKey, Serialized: serialized, Deadline: deadline, Lost: lost, Fence: fence),
        null,
        token).ConfigureAwait(false);

        if (raw is { IsLapsed: true })
        {
            LogFillSkipped(Logged(cacheKey, redisKey, typeof(T)), ExpirationPassed);
            return default;
        }

        if (raw is { IsRemoved: true })
        {
            LogFillSkipped(Logged(cacheKey, redisKey, typeof(T)), "the key was removed while its generator ran");
            return new(FillOutcome.Removed, default);
        }

        if (raw is not { } stored)
        {
            return default;
        }

        if (stored.Added)
        {
            return new(FillOutcome.Added, default, deadline.At);
        }

        var existing = ExistingEntry<T, TFormat>(redisKey, stored, format, out var frame);
        if (!frame.ReadAgain)
        {
            return existing;
        }

        return reread ? await ExistingAgainAsync<T, TFormat, TDeadline>(cacheKey, redisKey, serialized, deadline, format, fence, token).ConfigureAwait(false) : default;
    }

    /// <summary>A fill that met a fresh frame with a window on a late read: the winner again through the anchored read, whose answer alone is the fill's. A key gone by then is a lost race, and the fill tries once more.</summary>
    private async ValueTask<FillResult<T>> ExistingAgainAsync<T, TFormat, TDeadline>(CacheKey cacheKey, RedisKey redisKey, RedisValue serialized, TDeadline deadline, TFormat format, FillFence fence, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        var (value, life) = await ReadAtomicAsync(redisKey, token, onMaster: true).ConfigureAwait(false);
        var result = ReadAnchoredFillWinner<T, TFormat>(redisKey, value, life, format, out var retry, out var expired);
        return retry
            ? await RetryAnchoredFillAsync<T, TFormat, TDeadline>(cacheKey, redisKey, serialized, deadline, format, fence, expired, token).ConfigureAwait(false)
            : result;
    }

    private FillResult<T> ReadAnchoredFillWinner<T, TFormat>(RedisKey redisKey, RedisValue value, KeyLife life, TFormat format, out bool retry, out RedisValue? expired)
        where TFormat : struct, IValueFormat
    {
        retry = false;
        expired = null;
        if (!life.IsAnchored)
        {
            return default;
        }

        var (found, deserialized) = ReadStored<T, TFormat>(redisKey, value, life, format, out var frame);
        if (found)
        {
            return new(FillOutcome.Existed, deserialized, frame.LogicalExpiration ?? DateTimeOffset.MaxValue);
        }

        if (frame.Expired)
        {
            retry = true;
            expired = value;
            return default;
        }

        if (IsAlive(value, life) && !TombstoneValue.Is(value))
        {
            return new(FillOutcome.Unreadable, default);
        }

        retry = true;
        return default;
    }

    private ValueTask<FillResult<T>> RetryAnchoredFillAsync<T, TFormat, TDeadline>(CacheKey cacheKey, RedisKey redisKey, RedisValue serialized, TDeadline deadline, TFormat format, FillFence fence, RedisValue? expired, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline =>
        expired is { } bytes
            ? ReplaceExpiredAgainAsync<T, TFormat, TDeadline>(cacheKey, redisKey, bytes, serialized, deadline, format, fence, token)
            : FillAfterNxAsync<T, TFormat, TDeadline>(cacheKey, redisKey, serialized, deadline, lost: false, format, fence, token, reread: false);

    /// <summary>The expired frame that the anchored read found: replaced by compare-and-set on its bytes. A key that changed since is a lost race, and the fill tries once more.</summary>
    private async ValueTask<FillResult<T>> ReplaceExpiredAgainAsync<T, TFormat, TDeadline>(CacheKey cacheKey, RedisKey redisKey, RedisValue expired, RedisValue serialized, TDeadline deadline, TFormat format, FillFence fence, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        var settled = await _atMostOnceWrite.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            return SettleExpiredFrameAsync(s.Self, s.Key, new FillRaw(false, s.Expired, DateTimeOffset.MinValue, IsExpiredFrame: true), s.Serialized, s.Deadline);
        },
        (Self: this, Key: redisKey, Expired: expired, Serialized: serialized, Deadline: deadline),
        null,
        token).ConfigureAwait(false);

        if (settled is { IsLapsed: true })
        {
            LogFillSkipped(Logged(cacheKey, redisKey, typeof(T)), ExpirationPassed);
            return default;
        }

        return settled is { Added: true }
            ? new(FillOutcome.Added, default, deadline.At)
            : await FillAfterNxAsync<T, TFormat, TDeadline>(cacheKey, redisKey, serialized, deadline, lost: true, format, fence, token, reread: false).ConfigureAwait(false);
    }

    /// <summary>A stored value as a read sees it, judged by <paramref name="life"/>; one its serializer throws on is logged and unreadable.</summary>
    private (bool Found, T? Value) ReadStored<T, TFormat>(RedisKey redisKey, RedisValue stored, KeyLife life, TFormat format, out FrameRead frame)
        where TFormat : struct, IValueFormat
    {
        frame = default;
        try
        {
            var (found, deserialized, _) = InterpretReadResult<T, TFormat>(redisKey, stored, life, format, out _, out frame);
            return (found, deserialized);
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or OutOfMemoryException))
        {
            LogRedisCacheException(ex);
            return (false, default);
        }
    }

    /// <summary>The fill's answer from a winner that a late read found. A frame with a window it met is read again (<see cref="FrameRead.ReadAgain"/>), or is expired, which stores nothing.</summary>
    private FillResult<T> ExistingEntry<T, TFormat>(RedisKey redisKey, FillRaw stored, TFormat format, out FrameRead frame)
        where TFormat : struct, IValueFormat
    {
        var (found, deserialized) = ReadStored<T, TFormat>(redisKey, stored.Value, KeyLife.Late(stored.StoredExpiration), format, out frame);
        if (found)
        {
            return new(FillOutcome.Existed, deserialized, frame.LogicalExpiration ?? stored.StoredExpiration);
        }

        return frame.ReadAgain || frame.Expired ? default : new(FillOutcome.Unreadable, default);
    }

    private ValueTask<ChangeResult<T>> SetIfChangedInternalAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset deadline, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        NeverFramed<TFormat>()
            ? ChangeInternalAsync(cacheKey, redisKey, value, comparer, new PlainWriteDeadline(deadline), format, token)
            : ChangeInternalAsync(cacheKey, redisKey, value, comparer, new AnchoredWriteDeadline(deadline, format.Frame.Anchor), format, token);

    private async ValueTask<ChangeResult<T>> ChangeInternalAsync<T, TFormat, TDeadline>(CacheKey cacheKey, RedisKey redisKey, T? value, IEqualityComparer<T> comparer, TDeadline deadline, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        token.ThrowIfCancellationRequested();

        if (!IsConnected)
        {
            return default;
        }

        var operation = StartOperation<T>(nameof(SetIfChangedAsync));
        ChangeResult<T> result = default;
        var run = new ChangeRun();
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

                result = await ChangeWithRetriesAsync(cacheKey, redisKey, value, comparer, deadline, format, serialized, run, token).ConfigureAwait(false);
            }

            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex) when (!run.Comparing)
        {
            operation.Stop();
            LogRedisCacheException(ex);
            result = default;
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(result.Outcome != ChangeOutcome.Failed);
        }

        return result;
    }

    private async ValueTask<ChangeResult<T>> ChangeWithRetriesAsync<T, TFormat, TDeadline>(CacheKey cacheKey, RedisKey redisKey, T? value, IEqualityComparer<T> comparer, TDeadline deadline, TFormat format, RedisValue serialized, ChangeRun run, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        ChangeResult<T> result = default;
        var losses = 0;
        for (var attempt = 0; attempt < FillAttempts && result.Outcome == ChangeOutcome.Failed; attempt++)
        {
            var (step, attempted) = await ChangeAttemptAsync(redisKey, value, comparer, deadline, format, serialized, run, token).ConfigureAwait(false);
            if (step == ChangeStep.Stopped)
            {
                break;
            }

            if (step == ChangeStep.Lost)
            {
                losses++;
            }
            else
            {
                result = attempted;
            }
        }

        if (result.Outcome == ChangeOutcome.Failed && losses == FillAttempts)
        {
            result = await OverwriteAfterLossesAsync(redisKey, value, deadline, serialized, run, token).ConfigureAwait(false);
        }

        if (run.Lapsed)
        {
            LogFillSkipped(Logged(cacheKey, redisKey, typeof(T)), ExpirationPassed);
            result = default;
        }

        return result;
    }

    private async ValueTask<(ChangeStep Step, ChangeResult<T> Result)> ChangeAttemptAsync<T, TFormat, TDeadline>(RedisKey redisKey, T? value, IEqualityComparer<T> comparer, TDeadline deadline, TFormat format, RedisValue serialized, ChangeRun run, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        (RedisValue Value, DateTimeOffset Expiration) snapshot = default;
        ChangeResult<T>? unchanged = null;
        var expired = false;
        var anchored = format.Frame.Window > TimeSpan.Zero;
        if (!anchored)
        {
            var read = await ReadSnapshotRawAsync(redisKey, token).ConfigureAwait(false);
            if (read is not { } late)
            {
                return (ChangeStep.Stopped, default);
            }

            snapshot = late;
            unchanged = UnchangedAgainst(redisKey, snapshot, KeyLife.Late(snapshot.Expiration), value, comparer, format, run, out var lateFrame);
            anchored = lateFrame.ReadAgain;
            expired = lateFrame.Expired;
        }

        if (anchored)
        {
            // A windowed read starts here. If a late read saw a window, only the anchored read supplies the value, bytes and deadline.
            var (held, life) = await ReadAtomicAsync(redisKey, token, onMaster: true).ConfigureAwait(false);
            if (!life.IsAnchored)
            {
                return (ChangeStep.Stopped, default);
            }

            snapshot = (held, DateTimeOffset.MaxValue);
            unchanged = UnchangedAgainst(redisKey, snapshot, life, value, comparer, format, run, out var judged);
            expired = judged.Expired;
        }

        if (unchanged is { } same)
        {
            return (ChangeStep.Settled, same);
        }

        // An unreadable stored value is replaced like a different one, which is the only way it ever heals.
        var written = await _atMostOnceWrite.ExecuteAsync(static async (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            if (s.Deadline.Send(s.Self, s.Serialized) is not { } send)
            {
                s.Run.Lapsed = true;
                return null;
            }

            return s.Absent
                ? await s.Self.StoreIfAbsentAsync(s.Key, send.Bytes, send.Ttl).ConfigureAwait(false)
                : await s.Self.ReplaceIfUnchangedAsync(s.Key, s.Expected, s.Serialized, s.Deadline, s.Run).ConfigureAwait(false);
        },
        (Self: this, Key: redisKey, Serialized: serialized, Deadline: deadline, Absent: snapshot.Value.IsNull, Expected: snapshot.Value, Run: run),
        null,
        token).ConfigureAwait(false);
        if (written is null)
        {
            return (ChangeStep.Stopped, default);
        }

        if (written == false)
        {
            return (ChangeStep.Lost, default);
        }

        return (ChangeStep.Settled, new ChangeResult<T>(ChangeWriteOutcome(snapshot.Value, expired), value, deadline.At));
    }

    private ChangeOutcome ChangeWriteOutcome(in RedisValue held, bool expired) =>
        held.IsNull || expired || (_readsTombstones && TombstoneValue.Is(held))
            ? ChangeOutcome.Filled
            : ChangeOutcome.Replaced;

    /// <summary>The unchanged answer, or null for a write. An expired frame counts as absent and the comparer is not called; a frame the read cannot judge answers nothing yet (<see cref="FrameRead.ReadAgain"/>).</summary>
    private ChangeResult<T>? UnchangedAgainst<T, TFormat>(RedisKey redisKey, (RedisValue Value, DateTimeOffset Expiration) snapshot, KeyLife life, T? value, IEqualityComparer<T> comparer, TFormat format, ChangeRun run, out FrameRead frame)
        where TFormat : struct, IValueFormat
    {
        frame = default;
        if (snapshot.Value.IsNull)
        {
            return null;
        }

        var (found, deserialized) = ReadStored<T, TFormat>(redisKey, snapshot.Value, life, format, out frame);
        if (!found)
        {
            return null;
        }

        run.Comparing = true;
        var equal = ChangeComparison.AreEqual(comparer, deserialized, value);
        run.Comparing = false;
        return equal ? new ChangeResult<T>(ChangeOutcome.Unchanged, deserialized, frame.LogicalExpiration ?? snapshot.Expiration) : null;
    }

    private async ValueTask<bool?> StoreIfAbsentAsync(RedisKey key, RedisValue serialized, TimeSpan remaining) =>
        await Database.StringSetAsync(key, serialized, remaining, When.NotExists, CommandFlags.DemandMaster).ConfigureAwait(false);

    private async ValueTask<bool?> ReplaceIfUnchangedAsync<TDeadline>(RedisKey key, RedisValue expected, RedisValue serialized, TDeadline deadline, ChangeRun run)
        where TDeadline : struct, IWriteDeadline
    {
        var done = await ReplaceUntilAsync(key, expected, serialized, deadline).ConfigureAwait(false);
        run.Lapsed |= done is null;
        return done;
    }

    private async ValueTask<ChangeResult<T>> OverwriteAfterLossesAsync<T, TDeadline>(RedisKey redisKey, T? value, TDeadline deadline, RedisValue serialized, ChangeRun run, CancellationToken token)
        where TDeadline : struct, IWriteDeadline
    {
        var overwritten = await _write.ExecuteAsync(static async (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            if (s.Deadline.Send(s.Self, s.Serialized) is not { } send)
            {
                s.Run.Lapsed = true;
                return null;
            }

            return (bool?)await s.Self.Database.StringSetAsync(s.Key, send.Bytes, send.Ttl, When.Always, CommandFlags.DemandMaster).ConfigureAwait(false);
        },
        (Self: this, Key: redisKey, Serialized: serialized, Deadline: deadline, Run: run),
        null,
        token).ConfigureAwait(false);
        return overwritten == true ? new ChangeResult<T>(ChangeOutcome.Replaced, value, deadline.At) : default;
    }

    private async ValueTask<(RedisValue Value, DateTimeOffset Expiration)?> ReadSnapshotRawAsync(RedisKey redisKey, CancellationToken token)
    {
        var read = new EntryReadSlot();
        var committed = await _read.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            return ReadOnceAsync(s.Self, s.Key, s.Read, atomic: true);
        },
        (Self: this, Key: redisKey, Read: read),
        false,
        token).ConfigureAwait(false);

        if (!committed || !read.TryGet(out var value, out var expiration))
        {
            return null;
        }

        return (value, Clock.ToDateTimeOffset(expiration));
    }

    /// <summary>A compare-and-set of <paramref name="serialized"/> over <paramref name="expected"/>, whose form and life are asked again before the transaction after a refused script.</summary>
    private Task<bool?> ReplaceUntilAsync<TDeadline>(RedisKey key, RedisValue expected, RedisValue serialized, TDeadline deadline)
        where TDeadline : struct, IWriteDeadline =>
        FormatRewriteScripts.ReplaceStringAsync(
            Database,
            key,
            expected,
            (Self: this, Stored: serialized, Deadline: deadline),
            static s => s.Deadline.Send(s.Self, s.Stored) ?? (RedisValue.Null, TimeSpan.Zero),
            RewriteScriptsOn,
            _rewriteScriptRefused);

    /// <summary><see cref="TimeSpan.MaxValue"/> for no deadline.</summary>
    private TimeSpan RemainingOrZero(DateTimeOffset deadline) => Remaining(deadline) ?? TimeSpan.Zero;

    private bool CanStore(CacheKey cacheKey, RedisKey redisKey, bool isNull, Type valueType)
    {
        if (isNull && !_cacheNullValues)
        {
            LogFillSkipped(Logged(cacheKey, redisKey, valueType), "a default value cannot be represented unless CacheNullValues is on");
            return false;
        }

        return true;
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "TryFill or SetIfChanged skipped for {RedisKey}: {Reason}.")]
    private partial void LogFillSkipped(LoggedKey redisKey, string reason);

    private readonly record struct FillRaw(bool Added, RedisValue Value, DateTimeOffset StoredExpiration, bool IsLapsed = false, bool IsRemoved = false, bool IsTombstone = false, bool IsExpiredFrame = false)
    {
        public static FillRaw Lapsed { get; } = new(false, RedisValue.Null, DateTimeOffset.MinValue, true);

        public static FillRaw Removed { get; } = new(false, RedisValue.Null, DateTimeOffset.MinValue, false, true);
    }

    /// <summary>How long a fill's generator had run when the fill arrived; inactive with no generator or no tombstone.</summary>
    private readonly record struct FillFence(TimeSpan Elapsed, long ReceivedAt, bool Active)
    {
        public long ElapsedMilliseconds(RedisCache self) => (long)Math.Ceiling((Elapsed + self.Clock.GetElapsedTime(ReceivedAt)).TotalMilliseconds);

        /// <summary>How long ago the generator started, which a fill's write stamp is that far behind the clock; none for a write that is no fill.</summary>
        public TimeSpan Age(RedisCache self) => Active ? Elapsed + self.Clock.GetElapsedTime(ReceivedAt) : default;
    }

    private sealed class ChangeRun
    {
        public bool Comparing { get; set; }

        public bool Lapsed { get; set; }
    }
}
