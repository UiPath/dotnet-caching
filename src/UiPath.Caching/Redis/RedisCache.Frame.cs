using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache : IValidatedTier
{
    private static readonly RedisValue[] AnchoredScriptArgs = [1];

    private volatile bool _metWindowedFrame;

    /// <summary>Set the first time the tier interprets a frame with a window, and never cleared.</summary>
    public bool MetWindowedFrame => _metWindowedFrame;

    /// <summary>Every entry the tier builds from a frame with a window is the observed one.</summary>
    public bool KeepsBounds => true;

    TimeProvider IFrameTier.ObservedClock => Clock;

    /// <summary>Runs before an anchored read is sent; tests write the key there.</summary>
    internal Func<Task>? BeforeAnchoredRead { get; set; }

    /// <summary>Runs when an anchored read's reply has arrived and before it is judged; tests move a clock or write the key there.</summary>
    internal Func<Task>? AfterAnchoredRead { get; set; }

    /// <summary>Runs before a fill reads again the unreadable bytes it is about to replace; tests write the key there.</summary>
    internal Func<Task>? BeforeUnreadableReread { get; set; }

    ValueTask<bool> IValidatedTier.SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, EntryValidators validators, CachePolicy? policy, CancellationToken token)
        where T : default =>
        CanUseValidatedDeadline(expiration, anchor)
            ? SetCoreAsync(cacheKey, value, null, policy, token, expiration, anchor, validators)
            : new(false);

    ValueTask<FillResult<T>> IValidatedTier.TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, EntryValidators validators, TimeSpan? generatorElapsed, CachePolicy? policy, CancellationToken token)
        where T : default
    {
        if (!CanUseValidatedDeadline(expiration, anchor))
        {
            return new(default(FillResult<T>));
        }

        var fence = generatorElapsed is { } elapsed ? NewFence(elapsed) : default;
        return TryFillCoreAsync(cacheKey, value, expiration, policy, fence, token, anchor, validators);
    }

    ValueTask<StampedWrite> IValidatedTier.WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, EntryValidators validators, CachePolicy? policy, object? stamp, CancellationToken token)
        where T : default =>
        CanUseValidatedDeadline(expiration, anchor)
            ? WriteIfStampAsync(cacheKey, value, expiration, policy, stamp, anchor, token, validators)
            : new(StampedWrite.Failed);

    private static bool TryReadFrame(in RedisValue value, out EntryFrame frame, bool decodeETag = true)
    {
        frame = default;
        if (value.IsNull || value.Length() < EntryFrame.ExpirationOffset)
        {
            return false;
        }

        ReadOnlyMemory<byte> bytes = value;
        return bytes.Span[0] == EntryFrame.Header && EntryFrame.TryRead(bytes, out frame, decodeETag);
    }

    private static (RedisValue Value, TimeSpan? TimeToLive) AnchoredReply(RedisResult reply)
    {
        if (reply.IsNull)
        {
            return (RedisValue.Null, null);
        }

        var parts = ((RedisResult[]?)reply)!;
        var timeToLive = (long)parts[2];
        return ((RedisValue)parts[0], timeToLive < 0 ? null : TimeSpan.FromMilliseconds(timeToLive));
    }

    /// <summary>One attempt at the anchored read: the read script, or its own transaction on the master.</summary>
    private static async ValueTask<(RedisValue Value, KeyLife Life)> ReadAtomicOnceAsync(RedisCache self, RedisKey key, bool onMaster, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (self.BeforeAnchoredRead is { } before)
        {
            await before().ConfigureAwait(false);
        }

        var sentAt = self.Clock.GetTimestamp();
        RedisValue value;
        TimeSpan? timeToLive;
        if (!onMaster && await self.TryReadScriptAsync(ReadWithExpirationScript, [key], self._logReadScriptUnavailable, AnchoredScriptArgs).ConfigureAwait(false) is { } reply)
        {
            (value, timeToLive) = AnchoredReply(reply);
        }
        else
        {
            sentAt = self.Clock.GetTimestamp();
            var transaction = self.Database.CreateTransaction();
            var get = transaction.StringGetAsync(key, CommandFlags.DemandMaster);
            var ttl = transaction.KeyTimeToLiveAsync(key, CommandFlags.DemandMaster);
            try
            {
                if (!await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("The read transaction was not committed");
                }

                value = await get.ConfigureAwait(false);
                timeToLive = await ttl.ConfigureAwait(false);
            }
            catch
            {
                get.Observe();
                ttl.Observe();
                throw;
            }
        }

        if (self.AfterAnchoredRead is { } after)
        {
            await after().ConfigureAwait(false);
        }

        return (value, KeyLife.Of(timeToLive, sentAt));
    }

    private async ValueTask<(RedisValue[] Values, KeyLife[] Lives)> ReadManyAtomicCoreAsync(RedisKey[] keys, bool onMaster, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var groups = SlotGroups(keys, _logger);
        if (BeforeAnchoredRead is { } before)
        {
            await before().ConfigureAwait(false);
        }

        var useScripts = !onMaster && IsReadScriptAvailable();
        var batchSentAt = new Lazy<long>(Clock.GetTimestamp);
        var reads = await PerSlotAsync(
            groups,
            (Self: this, Keys: keys, UseScripts: useScripts, BatchSentAt: batchSentAt, Token: token),
            static (s, group) => s.Self.ReadAtomicSlotAsync(Pick(s.Keys, group), s.UseScripts, s.BatchSentAt, s.Token),
            null,
            LogRedisCacheException).ConfigureAwait(false);

        if (AfterAnchoredRead is { } after)
        {
            await after().ConfigureAwait(false);
        }

        if (groups.Length == 1 && reads[0] is { } single)
        {
            return single;
        }

        var values = new RedisValue[keys.Length];
        var lives = new KeyLife[keys.Length];
        for (var g = 0; g < groups.Length; g++)
        {
            if (reads[g] is not { } read)
            {
                continue;
            }

            for (var j = 0; j < groups[g].Length; j++)
            {
                var i = groups[g][j];
                values[i] = read.Values[j];
                lives[i] = read.Lives[j];
            }
        }

        return (values, lives);
    }

    /// <summary>Each slot has its own read pipeline. The first attempts share the anchor captured before the first send.</summary>
    private ValueTask<(RedisValue[] Values, KeyLife[] Lives)?> ReadAtomicSlotAsync(RedisKey[] keys, bool useScripts, Lazy<long> batchSentAt, CancellationToken token) =>
        _read.ExecuteAsync(
            static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                var sentAt = Interlocked.Exchange(ref s.Attempt.Value, 1) == 0 ? s.BatchSentAt.Value : s.Self.Clock.GetTimestamp();
                return s.Self.ReadAtomicSlotOnceAsync(s.Keys, s.UseScripts, sentAt);
            },
            (Self: this, Keys: keys, UseScripts: useScripts, BatchSentAt: batchSentAt, Attempt: new StrongBox<int>()),
            null,
            token);

    private async ValueTask<(RedisValue[] Values, KeyLife[] Lives)?> ReadAtomicSlotOnceAsync(RedisKey[] keys, bool useScripts, long sentAt)
    {
        var lives = new KeyLife[keys.Length];
        if (useScripts)
        {
            if (await TryReadScriptAsync(ReadManyWithExpirationScript, keys, _logReadScriptUnavailable, AnchoredScriptArgs).ConfigureAwait(false) is { } reply)
            {
                var values = new RedisValue[keys.Length];
                var parts = ((RedisResult[]?)reply)!;
                for (var i = 0; i < keys.Length; i++)
                {
                    values[i] = (RedisValue)parts[2 * i];
                    var timeToLive = (long)parts[(2 * keys.Length) + i];
                    lives[i] = KeyLife.Of(timeToLive < 0 ? null : TimeSpan.FromMilliseconds(timeToLive), sentAt);
                }

                return (values, lives);
            }

            sentAt = Clock.GetTimestamp();
        }

        var transaction = Database.CreateTransaction();
        var get = transaction.StringGetAsync(keys, CommandFlags.DemandMaster);
        var ttls = Array.ConvertAll(keys, key => transaction.KeyTimeToLiveAsync(key, CommandFlags.DemandMaster));
        try
        {
            if (!await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false))
            {
                throw new InvalidOperationException("The read transaction was not committed");
            }

            var values = await get.ConfigureAwait(false);
            var timesToLive = await Task.WhenAll(ttls).ConfigureAwait(false);
            for (var i = 0; i < keys.Length; i++)
            {
                lives[i] = KeyLife.Of(timesToLive[i], sentAt);
            }

            return (values, lives);
        }
        catch
        {
            get.Observe();
            Array.ForEach(ttls, TaskObservation.Observe);
            throw;
        }
    }

    // A finite deadline with no anchor already elapsed at the layered origin. A UTC rollback must not revive it.
    private bool CanUseValidatedDeadline(DateTimeOffset expiration, WriteAnchor anchor) =>
        !EntryMetadataEnabled || expiration == DateTimeOffset.MaxValue || anchor.IsSet;

    /// <summary>The anchored atomic read: the read script when it runs, else its own transaction on the master; <paramref name="onMaster"/> always takes the transaction. A read the pipeline gave up on answers no value and a life that is not anchored.</summary>
    private ValueTask<(RedisValue Value, KeyLife Life)> ReadAtomicAsync(RedisKey redisKey, CancellationToken token, bool onMaster = false) =>
        _read.ExecuteAsync(
            static (s, token) => ReadAtomicOnceAsync(s.Self, s.Key, s.OnMaster, token),
            (Self: this, Key: redisKey, OnMaster: onMaster),
            (RedisValue.Null, KeyLife.Unknown),
            token);

    /// <summary>The batch form of <see cref="ReadAtomicAsync"/>. Failed slots have no value and no anchored life.</summary>
    private async ValueTask<(RedisValue[] Values, KeyLife[] Lives)> ReadManyAtomicAsync(RedisKey[] redisKeys, CancellationToken token, bool onMaster = false)
    {
        try
        {
            return await ReadManyAtomicCoreAsync(redisKeys, onMaster, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or OutOfMemoryException))
        {
            LogRedisCacheException(ex);
            return (new RedisValue[redisKeys.Length], new KeyLife[redisKeys.Length]);
        }
    }

    /// <summary>The entry read under a policy that wants stale copies: the ordinary read, then the confirm read when it met an expired frame, reported as one read.</summary>
    private async ValueTask<ICacheEntry<T?>> GetCacheEntryOrStaleAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var (entry, expired, key, operation) = await GetCacheEntryBeforeConfirmationAsync<T, TFormat>(cacheKey, format, token).ConfigureAwait(false);
        try
        {
            if (expired)
            {
                token.ThrowIfCancellationRequested();
                entry = await ReadStaleCandidateAsync<T, TFormat>(key, format, token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        finally
        {
            operation.Stop();
            TrackRead(operation, entry.Found, key);
        }

        return entry;
    }

    /// <summary>Confirms the value and TTL in one anchored transaction on the master.</summary>
    private async ValueTask<ICacheEntry<T?>> ReadStaleCandidateAsync<T, TFormat>(RedisKey redisKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        try
        {
            var (value, life) = await ReadAtomicAsync(redisKey, token, onMaster: true).ConfigureAwait(false);
            if (!life.IsAnchored || value.IsNull)
            {
                return DefaultEntry<T>();
            }

            if (TryReadFrame(value, out var entry) && entry.HasWindow)
            {
                var deadline = AnchoredDeadline(life, out var now, out var judgedAt);
                if (entry.LogicalExpiration(deadline) <= now)
                {
                    return StaleCandidate<T, TFormat>(redisKey, entry, deadline, now, judgedAt, format);
                }
            }

            var (found, deserialized, unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, life, format, out _, out var frame);
            if (unreadable != 0)
            {
                await RemoveUnreadableAsync<T>(redisKey, value, unreadable, token).ConfigureAwait(false);
            }

            return found ? EntryOf(deserialized, frame.LogicalExpiration ?? DateTimeOffset.MaxValue, frame) : DefaultEntry<T>();
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested) && format.Handles(ex))
        {
            LogRedisCacheException(ex);
            return DefaultEntry<T>();
        }
    }

    /// <summary>The stale miss of an expired frame, or the default entry when its bounds are past or its inner value does not decode into <typeparamref name="T"/>.</summary>
    private ICacheEntry<T?> StaleCandidate<T, TFormat>(RedisKey redisKey, in EntryFrame entry, DateTimeOffset? deadline, DateTimeOffset now, long judgedAt, TFormat format)
        where TFormat : struct, IValueFormat
    {
        var until = entry.StaleUntil(deadline);
        if (now >= until)
        {
            return DefaultEntry<T>();
        }

        var (found, value, _) = DecodeStored<T, TFormat>(redisKey, entry.Inner, format, out _, offerRewrite: false, quiet: true);
        if (!found)
        {
            return DefaultEntry<T>();
        }

        // Use the monotonic timestamp from JudgeFrame so later UTC changes cannot move the bounds.
        var logical = entry.LogicalExpiration(deadline);
        var observed = ObservedLife.From(Clock, judgedAt, logical - now, entry.Window);
        var kept = CacheEntryFactory.CreateObserved<T?>(value, logical, observed, EntryValidators.From(entry.ETag, entry.LastModified));
        return new StaleMiss<T>(kept, DefaultEntry<T>(), logical, until, observed);
    }

    /// <summary>The anchored read that keeps the verdict alone: null for an absent key, for a frame with a window that is not fresh and for any other value whose key ended before the judgment.</summary>
    private async ValueTask<RedisValue> ReadJudgedAsync(RedisKey redisKey, CancellationToken token)
    {
        var (value, life) = await ReadAtomicAsync(redisKey, token).ConfigureAwait(false);
        return IsAlive(value, life) ? value : RedisValue.Null;
    }

    /// <summary>The batch form of <see cref="ReadJudgedAsync"/>.</summary>
    private async ValueTask<RedisValue[]> ReadManyJudgedAsync(RedisKey[] redisKeys, CancellationToken token)
    {
        var (values, lives) = await ReadManyAtomicAsync(redisKeys, token).ConfigureAwait(false);
        for (var i = 0; i < values.Length; i++)
        {
            if (!IsAlive(values[i], lives[i]))
            {
                values[i] = RedisValue.Null;
            }
        }

        return values;
    }

    /// <summary>Whether an anchored answer is alive at its judgment: a frame with a window while it is fresh, any other value while its key has life left.</summary>
    private bool IsAlive(in RedisValue value, KeyLife life)
    {
        if (value.IsNull || !life.IsAnchored)
        {
            return false;
        }

        var deadline = AnchoredDeadline(life, out var now);
        if (TryReadFrame(value, out var frame) && frame.HasWindow)
        {
            return frame.LogicalExpiration(deadline) > now;
        }

        return deadline is not { } end || end > now;
    }

    /// <summary>The key's deadline at the judgment: the UTC clock now plus the life left, with one reading of each clock; null for a key without a TTL.</summary>
    private DateTimeOffset? AnchoredDeadline(KeyLife life, out DateTimeOffset now) => AnchoredDeadline(life, out now, out _);

    /// <param name="judgedAt">The timestamp of the judgment: the life left was measured to it.</param>
    private DateTimeOffset? AnchoredDeadline(KeyLife life, out DateTimeOffset now, out long judgedAt)
    {
        var remaining = life.Remaining(Clock, out judgedAt);
        now = Clock.GetUtcNow();
        return remaining is { } left ? now + left : null;
    }

    /// <summary>Judges a frame by what the caller knows of the key's life; false when the read stops here, true when it goes on with the inner value.</summary>
    private bool JudgeFrame(in EntryFrame entry, KeyLife life, out FrameRead frame)
    {
        var validators = EntryValidators.From(entry.ETag, entry.LastModified);
        if (!entry.HasWindow)
        {
            return JudgeUnwindowedFrame(life, validators, out frame);
        }

        // Before any answer that came out of the frame leaves the tier.
        if (!_metWindowedFrame)
        {
            _metWindowedFrame = true;
        }

        if (life.IsJudged)
        {
            frame = new FrameRead(true, true, false, false, null, validators);
            return true;
        }

        if (life.IsAnchored)
        {
            var deadline = AnchoredDeadline(life, out var now, out var judgedAt);
            var logical = entry.LogicalExpiration(deadline);
            var fresh = logical > now;
            // The bounds count from the judgment on the monotonic clock, so no later reading of the UTC clock moves them.
            var observed = fresh || now < entry.StaleUntil(deadline) ? ObservedLife.From(Clock, judgedAt, logical - now, entry.Window) : default;
            frame = new FrameRead(true, true, false, !fresh, fresh ? logical : null, validators, observed);
            return fresh;
        }

        // A late deadline is never too early, so it may end the frame; it never proves it fresh. Unknown proves nothing.
        var expired = life.IsLate && entry.LogicalExpiration(life.Deadline) <= Clock.GetUtcNow();
        frame = new FrameRead(true, true, !expired, expired, null, validators);
        return false;
    }

    private bool JudgeUnwindowedFrame(KeyLife life, EntryValidators? validators, out FrameRead frame)
    {
        DateTimeOffset? expiration = null;
        if (life.IsAnchored && AnchoredDeadline(life, out var at) is { } end)
        {
            if (end <= at)
            {
                frame = new FrameRead(true, false, false, false, null, validators);
                return false;
            }

            expiration = end;
        }

        frame = new FrameRead(true, false, false, false, expiration, validators);
        return true;
    }

    /// <summary>Judges a value that is no frame on an anchored read: a hit while its key has life left. False for a key that ended before the judgment.</summary>
    private bool JudgePlain(KeyLife life, out FrameRead frame)
    {
        frame = default;
        if (!life.IsAnchored || AnchoredDeadline(life, out var now) is not { } end)
        {
            return true;
        }

        if (end <= now)
        {
            return false;
        }

        frame = new FrameRead(false, false, false, false, end, null);
        return true;
    }
}
