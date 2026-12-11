using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache : IValidatorWriteTier
{
    private static readonly RedisValue[] AnchoredScriptArgs = [1];

    private volatile bool _metWindowedFrame;
    private int _failureFallbackIgnoredWarned;
    private int _staleReadIgnoredWarned;
    private StaleReadMeter? _staleReadMeter;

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

    ValueTask<bool> IValidatorWriteTier.SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, EntryValidators validators, CachePolicy? policy, CancellationToken token)
        where T : default =>
        CanUseValidatedDeadline(expiration, anchor)
            ? SetCoreAsync(cacheKey, value, null, policy, token, expiration, anchor, validators)
            : new(false);

    ValueTask<FillResult<T>> IValidatorWriteTier.TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, EntryValidators validators, TimeSpan? generatorElapsed, CachePolicy? policy, CancellationToken token)
        where T : default
    {
        if (!CanUseValidatedDeadline(expiration, anchor))
        {
            return new(default(FillResult<T>));
        }

        var fence = generatorElapsed is { } elapsed ? NewFence(elapsed) : default;
        return TryFillCoreAsync(cacheKey, value, expiration, policy, fence, token, anchor, validators);
    }

    ValueTask<StampedWrite> IValidatorWriteTier.WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, EntryValidators validators, CachePolicy? policy, object? stamp, CancellationToken token)
        where T : default =>
        CanUseValidatedDeadline(expiration, anchor)
            ? WriteIfStampAsync(cacheKey, value, expiration, policy, stamp, anchor, token, validators)
            : new(StampedWrite.Failed);

    /// <summary>Reports the stale reads no later read has reported yet.</summary>
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            Volatile.Read(ref _staleReadMeter)?.Flush();
            _replayEngine?.Detach();
        }

        base.Dispose(disposing);
    }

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

    /// <summary>Whether the failure of a call may be answered from the expired copy: not the caller's own cancellation, and not a storage the generator named that the cache does not define, which is the caller's error and not a failed generator.</summary>
    private static bool FallsBack(Exception failure, CancellationToken token) =>
        !(failure is OperationCanceledException && token.IsCancellationRequested) && failure is not GeneratedStorageCheck.UndefinedStorageException;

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
                get.Forget();
                ttl.Forget();
                throw;
            }
        }

        if (self.AfterAnchoredRead is { } after)
        {
            await after().ConfigureAwait(false);
        }

        return (value, KeyLife.Of(timeToLive, sentAt));
    }

    private static async ValueTask<(RedisValue Value, KeyLife Life)> WaitForConfirmationAsync(Task<(RedisValue Value, KeyLife Life)> pending, CancellationToken token)
    {
        try
        {
            return await pending.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            pending.Forget();
            throw;
        }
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
            get.Forget();
            Array.ForEach(ttls, TaskObservation.Forget);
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
    private ValueTask<(RedisValue[] Values, KeyLife[] Lives)> ReadManyAtomicAsync(RedisKey[] redisKeys, CancellationToken token, bool onMaster = false)
    {
        return TryCompleteAtomicBatchRead(redisKeys, onMaster, out var result, out var pending, token)
            ? new(result)
            : new(pending);
    }

    // Keep the result inline when the read completed and use a task awaiter on suspension.
    private bool TryCompleteAtomicBatchRead(
        RedisKey[] redisKeys,
        bool onMaster,
        out (RedisValue[] Values, KeyLife[] Lives) result,
        [NotNullWhen(false)] out Task<(RedisValue[] Values, KeyLife[] Lives)>? pending,
        CancellationToken token)
    {
        try
        {
            var read = new ConfiguredRead<(RedisValue[] Values, KeyLife[] Lives)>(ReadManyAtomicCoreAsync(redisKeys, onMaster, token));
            var awaiter = read.GetAwaiter();
            if (awaiter.IsCompleted)
            {
                result = awaiter.GetResult();
                pending = null;
                return true;
            }

            result = default;
            pending = CompleteAtomicBatchReadAsync(read, redisKeys.Length);
            return false;
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or OutOfMemoryException))
        {
            result = FailedAtomicBatchRead(ex, redisKeys.Length);
            pending = null;
            return true;
        }
    }

    private async Task<(RedisValue[] Values, KeyLife[] Lives)> CompleteAtomicBatchReadAsync(
        ConfiguredRead<(RedisValue[] Values, KeyLife[] Lives)> pending, int count)
    {
        try
        {
            return await pending;
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or OutOfMemoryException))
        {
            return FailedAtomicBatchRead(ex, count);
        }
    }

    private (RedisValue[] Values, KeyLife[] Lives) FailedAtomicBatchRead(Exception exception, int count)
    {
        LogRedisCacheException(exception);
        return (new RedisValue[count], new KeyLife[count]);
    }

    /// <summary>Whether a plain read under <paramref name="policy"/> may return the confirmed expired copy. Warns once when it cannot, unless the policy turned fail-safe off.</summary>
    private bool ServesStaleReads(CachePolicy policy)
    {
        if (policy.FailSafeAllowStaleReads != true || policy.FailSafeEnabled == false)
        {
            return false;
        }

        if (EntryMetadataEnabled && StaleCopy.Wanted(policy) && StaleRead.Wanted(policy))
        {
            return true;
        }

        if (Volatile.Read(ref _staleReadIgnoredWarned) == 0 && Interlocked.Exchange(ref _staleReadIgnoredWarned, 1) == 0)
        {
            LogStaleReadIgnored(Name);
        }

        return false;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cache {Cache} ignores FailSafeAllowStaleReads because Redis stale reads need FailSafeEnabled, FailSafeDistributedEnabled and EntryMetadataEnabled.")]
    private partial void LogStaleReadIgnored(string cache);

    private async ValueTask<ICacheEntry<T?>> GetCacheEntryOrStaleReadAsync<T>(CacheKey cacheKey, CachePolicy policy, CancellationToken token)
    {
        var entry = await ReadEntryAsync<T, StaleReadEntryReader>(cacheKey, policy, token).ConfigureAwait(false);
        if (entry is not IStaleMiss miss)
        {
            return entry;
        }

        // A copy the caller may not have reaches it as the plain miss.
        if (!StaleRead.Serves(miss, policy, Clock))
        {
            return (ICacheEntry<T?>)miss.Miss;
        }

        var meter = Volatile.Read(ref _staleReadMeter);
        if (meter is null)
        {
            meter = new StaleReadMeter(Name, Telemetry, Clock, _logger);
            meter = Interlocked.CompareExchange(ref _staleReadMeter, meter, null) ?? meter;
        }

        meter.Served("redis");
        return new StaleReadEntry<T>(EntryValidators.PublicEntry(miss.Kept), miss.LogicalExpiration);
    }

    private async ValueTask<T?> GetOrStaleReadAsync<T>(CacheKey cacheKey, CachePolicy policy, CancellationToken token)
    {
        var entry = await GetCacheEntryOrStaleReadAsync<T>(cacheKey, policy, token).ConfigureAwait(false);
        return entry.Found ? entry.Value : default;
    }

    private bool WantsFailureFallback(CachePolicy policy)
    {
        if (EntryMetadataEnabled && StaleCopy.Wanted(policy))
        {
            return true;
        }

        if (policy.FailSafeDistributedEnabled == true
            && Volatile.Read(ref _failureFallbackIgnoredWarned) == 0
            && Interlocked.Exchange(ref _failureFallbackIgnoredWarned, 1) == 0)
        {
            LogFailureFallbackIgnored(Name);
        }

        return false;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cache {Cache} ignores FailSafeDistributedEnabled because Redis-only fallback needs both FailSafeEnabled and EntryMetadataEnabled.")]
    private partial void LogFailureFallbackIgnored(string cache);

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> OrStaleAsync<T, TFormat>(ValueTask<T?> call, RedisKey redisKey, TFormat format, CachePolicy policy, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        try
        {
            return await call.ConfigureAwait(false);
        }
        catch (Exception ex) when (FallsBack(ex, token))
        {
            if (await ConfirmFailureFallbackAsync<T, TFormat>(redisKey, format, policy, token).ConfigureAwait(false) is { } fallback)
            {
                return fallback.Value;
            }

            throw;
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<CacheResult<T>> OrStaleResultAsync<T, TFormat>(ValueTask<CacheResult<T>> call, RedisKey redisKey, TFormat format, CachePolicy policy, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        try
        {
            return await call.ConfigureAwait(false);
        }
        catch (Exception ex) when (FallsBack(ex, token))
        {
            if (await ConfirmFailureFallbackAsync<T, TFormat>(redisKey, format, policy, token).ConfigureAwait(false) is { } fallback)
            {
                return fallback;
            }

            throw;
        }
    }

    private async ValueTask<CacheResult<T>?> ConfirmFailureFallbackAsync<T, TFormat>(RedisKey redisKey, TFormat format, CachePolicy policy, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        ICacheEntry<T?>? entry = null;
        try
        {
            var operation = StartOperation<T>(nameof(ReadStaleCandidateAsync));
            try
            {
                entry = await ReadStaleCandidateAsync<T, TFormat>(redisKey, format, readOnly: true, token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                operation.Cancel();
                throw;
            }
            finally
            {
                operation.Stop();
                TrackRead(operation, entry?.Found == true, redisKey);
            }
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogRedisCacheException(ex);
            return null;
        }

        token.ThrowIfCancellationRequested();
        if (entry is { Found: true })
        {
            return new CacheResult<T>(entry.Value, entry.Expiration == DateTimeOffset.MaxValue ? null : entry.Expiration, false);
        }

        if (entry is not IStaleMiss { Kept: ICacheEntry<T?> kept } stale)
        {
            return null;
        }

        if (!StaleRead.Serves(stale, policy, Clock))
        {
            return null;
        }

        Telemetry.TryTrackEvent("uipath.caching.fail_safe.served", [new("cache.name", Name), new("reason", "error"), new("source", "redis")]);
        return new CacheResult<T>(kept.Value, null, false);
    }

    /// <summary>The entry read under a policy that wants stale copies: the ordinary read, then the confirm read when it met an expired frame, reported as one read. A read-only confirm read writes nothing and gives up when the caller cancels. The report is a hit only for an entry a read found, so the miss entry of a custom factory is a miss whatever it says.</summary>
    private async ValueTask<ICacheEntry<T?>> GetCacheEntryOrStaleAsync<T, TFormat>(CacheKey cacheKey, TFormat format, bool readOnly, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var (entry, fromRead, expired, key, operation) = await GetCacheEntryBeforeConfirmationAsync<T, TFormat>(cacheKey, format, token).ConfigureAwait(false);
        try
        {
            if (expired)
            {
                token.ThrowIfCancellationRequested();
                var confirmed = await ReadStaleCandidateAsync<T, TFormat>(key, format, readOnly, token).ConfigureAwait(false);
                fromRead = confirmed is not null;
                entry = confirmed ?? DefaultEntry<T>();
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
            TrackRead(operation, fromRead && entry.Found, key);
        }

        return entry;
    }

    /// <summary>Confirms the value and TTL in one anchored transaction on the master. Null when it found no entry, so the caller makes the miss entry and reports the read from what it found.</summary>
    private async ValueTask<ICacheEntry<T?>?> ReadStaleCandidateAsync<T, TFormat>(RedisKey redisKey, TFormat format, bool readOnly, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        try
        {
            var read = ReadAtomicAsync(redisKey, token, onMaster: true);
            var (value, life) = readOnly && token.CanBeCanceled && !read.IsCompleted
                ? await WaitForConfirmationAsync(read.AsTask(), token).ConfigureAwait(false)
                : await read.ConfigureAwait(false);
            if (readOnly)
            {
                token.ThrowIfCancellationRequested();
            }

            if (!life.IsAnchored || value.IsNull)
            {
                return null;
            }

            if (TryReadFrame(value, out var entry) && entry.HasWindow)
            {
                return await ReadConfirmedWindowAsync<T, TFormat>(redisKey, value, entry, life, format, readOnly, token).ConfigureAwait(false);
            }

            var (found, deserialized, unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, life, format, out _, out var frame, offerRewrite: !readOnly);
            if (!readOnly && unreadable != 0)
            {
                await RemoveUnreadableAsync<T>(redisKey, value, unreadable, token).ConfigureAwait(false);
            }

            return found ? EntryOf(deserialized, frame.LogicalExpiration ?? DateTimeOffset.MaxValue, frame) : null;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested) && format.Handles(ex))
        {
            LogRedisCacheException(ex);
            return null;
        }
    }

    private async ValueTask<ICacheEntry<T?>?> ReadConfirmedWindowAsync<T, TFormat>(RedisKey redisKey, RedisValue value, EntryFrame entry, KeyLife life, TFormat format, bool readOnly, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        MarkWindowedFrame();
        var (logical, until, fresh, observed) = JudgeAnchoredWindow(entry, life);
        if (!observed.IsSet)
        {
            return null;
        }

        var (found, decoded, unreadable) = DecodeStored<T, TFormat>(redisKey, entry.Inner, format, out _, offerRewrite: false, quiet: !fresh);
        if (fresh && !readOnly && unreadable != 0)
        {
            await RemoveUnreadableAsync<T>(redisKey, value, unreadable, token).ConfigureAwait(false);
        }

        if (!found)
        {
            return null;
        }

        var confirmed = CacheEntryFactory.CreateObserved<T?>(decoded, logical, observed, EntryValidators.From(entry.ETag, entry.LastModified));
        return fresh ? confirmed : new StaleMiss<T>(confirmed, DefaultEntry<T>(), logical, until, observed);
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
            return JudgeUnwindowedFrame(entry, life, validators, out frame);
        }

        MarkWindowedFrame();
        if (life.IsEmbedded || life.IsClient)
        {
            return JudgeByOwnExpiration(entry, life.IsClient, validators, out frame);
        }

        if (life.IsJudged)
        {
            frame = new FrameRead(true, true, false, false, null, validators);
            return true;
        }

        if (life.IsAnchored)
        {
            var (logical, _, fresh, observed) = JudgeAnchoredWindow(entry, life);
            frame = new FrameRead(true, true, false, !fresh, fresh ? logical : null, validators, observed);
            return fresh;
        }

        // A late deadline is never too early, so it may end the frame; it never proves it fresh. Unknown and Carried prove nothing.
        var expired = life.IsLate && entry.LogicalExpiration(life.Deadline) <= Clock.GetUtcNow();
        frame = new FrameRead(true, true, !expired, expired, null, validators);
        return false;
    }

    /// <summary>Judges a frame with a window by its own expiration on this node's clock. Under the client's clock the Never sentinel is no instant to judge by: the server misses a windowed frame on a key without a TTL, so the client misses it too. A framed point read keeps the sentinel as an expiration that is never reached.</summary>
    private bool JudgeByOwnExpiration(in EntryFrame entry, bool clientClock, EntryValidators? validators, out FrameRead frame)
    {
        var fresh = entry.Expiration > Clock.GetUtcNow() && !(clientClock && entry.Expiration == DateTimeOffset.MaxValue);
        frame = new FrameRead(true, true, false, !fresh, entry.Expiration, validators);
        return fresh;
    }

    private void MarkWindowedFrame()
    {
        // Before any answer that came out of the frame leaves the tier.
        if (!_metWindowedFrame)
        {
            _metWindowedFrame = true;
        }
    }

    private (DateTimeOffset Logical, DateTimeOffset Until, bool Fresh, ObservedBounds Observed) JudgeAnchoredWindow(in EntryFrame entry, KeyLife life)
    {
        var deadline = AnchoredDeadline(life, out var now, out var judgedAt);
        var logical = entry.LogicalExpiration(deadline);
        var fresh = logical > now;
        var until = fresh ? default : entry.StaleUntil(deadline);
        // Use the judgment's monotonic timestamp so later UTC changes cannot move the bounds.
        var observed = fresh || now < until ? ObservedBounds.From(Clock, judgedAt, logical - now, entry.Window) : default;
        return (logical, until, fresh, observed);
    }

    private bool JudgeUnwindowedFrame(in EntryFrame entry, KeyLife life, EntryValidators? validators, out FrameRead frame)
    {
        if (life.IsCarried)
        {
            if (!entry.HasDeadline)
            {
                frame = new FrameRead(true, false, true, false, null, validators);
                return false;
            }

            var fresh = entry.Expiration > Clock.GetUtcNow();
            frame = new FrameRead(true, false, false, !fresh, entry.Expiration, validators);
            return fresh;
        }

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

    private readonly struct ConfiguredRead<TResult>(ValueTask<TResult> pending)
    {
        private readonly ConfiguredValueTaskAwaitable<TResult>.ConfiguredValueTaskAwaiter _awaiter = pending.ConfigureAwait(false).GetAwaiter();

        public ConfiguredValueTaskAwaitable<TResult>.ConfiguredValueTaskAwaiter GetAwaiter() => _awaiter;
    }
}
