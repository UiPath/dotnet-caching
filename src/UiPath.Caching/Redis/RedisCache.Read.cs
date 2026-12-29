using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache
{
    bool IStaleCopyTier.GivesStaleCopies => EntryMetadataEnabled;

    /// <summary>Whether an entry read under a format without a window starts with a GET or MGET that a deadline frame answers alone.</summary>
    private bool OneGetEntryRead => _clientFrameClock && EntryMetadataEnabled && FrameWrites.Allowed;

    [OverloadResolutionPriority(1)]
    public ValueTask<T?> GetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var effectivePolicy = policy ?? DefaultPolicy;
        if (ServesStaleReads(effectivePolicy))
        {
            return GetOrStaleReadAsync<T>(cacheKey, effectivePolicy, token);
        }

        var format = FormatFor(policy, forWrite: false);
        var redisKey = ToRedisKey(cacheKey, token);
        if (FrameFor(policy) is { Window.Ticks: > 0 } frame)
        {
            return format.Sniff ? GetAsync<T, FramedFormat<ValueFormat>>(redisKey, new(format, frame), token) : GetAsync<T, FramedFormat<PlainFormat>>(redisKey, new(default, frame), token);
        }

        return format.Sniff ? GetAsync<T, ValueFormat>(redisKey, format, token) : GetAsync<T, PlainFormat>(redisKey, default, token);
    }

    public ValueTask<KeyValuePair<CacheKey, T?>[]> GetAsync<T>(CacheKey[] cacheKeys, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ReadValuesAsync<T, NamedValue<T>, KeyValuePair<CacheKey, T?>>(cacheKeys, policy, token);
    }

    ValueTask<TItem[]> IPositionalReadTier.GetByPositionAsync<T, TShape, TItem>(CacheKey[] keys, CachePolicy? policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ReadValuesAsync<T, TShape, TItem>(keys, policy, token);
    }

    public ValueTask<ICacheEntry<T?>> GetCacheEntryAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var effectivePolicy = policy ?? DefaultPolicy;
        return ServesStaleReads(effectivePolicy)
            ? GetCacheEntryOrStaleReadAsync<T>(cacheKey, effectivePolicy, token)
            : ReadEntryAsync<T, PlainEntryReader>(cacheKey, policy, token);
    }

    ValueTask<ICacheEntry<T?>> IStaleCopyTier.GetCacheEntryOrStaleAsync<T>(CacheKey cacheKey, CachePolicy policy, CancellationToken token)
        where T : default
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return EntryMetadataEnabled && StaleCopy.Wanted(policy)
            ? ReadEntryAsync<T, StaleCopyEntryReader>(cacheKey, policy, token)
            : ReadEntryAsync<T, PlainEntryReader>(cacheKey, policy, token);
    }

    public ValueTask<SnapshotRead<T>> ReadSnapshotAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) =>
        ReadSnapshotAsync<T>(cacheKey, policy, SnapshotReadForm.ValueAndTtl, token);

    public ValueTask<SnapshotRead<T>> ReadSnapshotAsync<T>(CacheKey cacheKey, CachePolicy? policy, SnapshotReadForm readForm, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var format = FormatFor(policy, forWrite: false);
        if (FrameFor(policy) is { Window.Ticks: > 0 } frame)
        {
            return format.Sniff
                ? ReadSnapshotInternalAsync<T, FramedFormat<ValueFormat>>(cacheKey, new(format, frame), token, readForm: readForm)
                : ReadSnapshotInternalAsync<T, FramedFormat<PlainFormat>>(cacheKey, new(default, frame), token, readForm: readForm);
        }

        return format.Sniff
            ? ReadSnapshotInternalAsync<T, ValueFormat>(cacheKey, format, token, readForm: readForm)
            : ReadSnapshotInternalAsync<T, PlainFormat>(cacheKey, default, token, readForm: readForm);
    }

    public ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> GetCacheEntriesAsync<T>(CacheKey[] cacheKeys, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var format = FormatFor(policy, forWrite: false);
        if (FrameFor(policy) is { Window.Ticks: > 0 } frame)
        {
            return format.Sniff ? GetCacheEntriesInternalAsync<T, FramedFormat<ValueFormat>>(cacheKeys, new(format, frame), token) : GetCacheEntriesInternalAsync<T, FramedFormat<PlainFormat>>(cacheKeys, new(default, frame), token);
        }

        return format.Sniff ? GetCacheEntriesInternalAsync<T, ValueFormat>(cacheKeys, format, token) : GetCacheEntriesInternalAsync<T, PlainFormat>(cacheKeys, default, token);
    }

    public ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        return RunAsync(_read, StartOperation<T>(), static (s, token) => s.Self.ExistsAsync(s.Key).AsValueTask(), (Self: this, Key: redisKey), false, static hit => hit, _logFailure, token);
    }

    public ValueTask<TimeSpan?> TimeToLiveAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return KeyTimeToLiveAsync(_read, StartOperation<T>(), _redisKeyStrategy, cacheKey, _logFailure, token);
    }

    public ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return KeyExpireTimeAsync(_read, StartOperation<T>(), _redisKeyStrategy, cacheKey, _logFailure, token);
    }

    private static (RedisKey Key, bool Hit)[] InitReads(RedisKey[] redisKeys)
    {
        var reads = new (RedisKey Key, bool Hit)[redisKeys.Length];
        for (int i = 0; i < redisKeys.Length; i++)
        {
            reads[i] = (redisKeys[i], false);
        }
        return reads;
    }

    /// <summary>What a read of several keys reports per key; null when nothing listens, so the read allocates nothing for it.</summary>
    private static (RedisKey Key, bool Hit)[]? InitReadsIfTracked(TelemetryScope operation, RedisKey[] redisKeys) =>
        operation.IsEnabled ? InitReads(redisKeys) : null;

    /// <summary>The script's answer as today's read takes it: the PTTL is added to this node's now on receipt, as a GET and PTTL pair's is, so the deadline is late and never depends on the server's clock.</summary>
    private static (RedisValue Value, DateTimeOffset? Expiration) ReadReply(RedisResult reply, TimeProvider clock)
    {
        if (reply.IsNull)
        {
            return (RedisValue.Null, null);
        }

        var parts = ((RedisResult[]?)reply)!;
        return ((RedisValue)parts[0], LateDeadline((long)parts[1], clock.GetUtcNow()));
    }

    /// <summary>As <see cref="ReadReply"/>, for the batch script's value and PTTL pairs.</summary>
    private static (RedisValue[] Values, DateTimeOffset?[] Expirations) ReadManyReply(RedisResult reply, int count, TimeProvider clock)
    {
        var parts = ((RedisResult[]?)reply)!;
        var values = new RedisValue[count];
        var expirations = new DateTimeOffset?[count];
        var now = clock.GetUtcNow();
        for (var i = 0; i < count; i++)
        {
            values[i] = (RedisValue)parts[2 * i];
            expirations[i] = LateDeadline((long)parts[(2 * i) + 1], now);
        }

        return (values, expirations);
    }

    // PTTL answers -1 for a key without a TTL and -2 for a missing one; a batch passes the one clock reading it took for all its keys.
    private static DateTimeOffset? LateDeadline(long timeToLive, DateTimeOffset now)
    {
        if (timeToLive < 0)
        {
            return null;
        }

        var left = TimeSpan.FromMilliseconds(timeToLive);
        return left.Ticks > DateTimeOffset.MaxValue.UtcTicks - now.UtcTicks ? DateTimeOffset.MaxValue : now + left;
    }

    /// <summary>Whether a first read under the client's clock needs the key's PTTL: a missing key, a frame with a window and a deadline frame still ahead of <paramref name="now"/> answer without it.</summary>
    // A deadline that passed on this clock may be skew, so the server's TTL judges it.
    private static bool NeedsTimeToLive(in RedisValue value, DateTimeOffset now) =>
        !value.IsNull && !(TryReadFrame(value, out var frame, decodeETag: false) && (frame.HasWindow || (frame.HasDeadline && frame.Expiration > now)));

    /// <summary>One attempt at the read: the script, or without it the snapshot transaction or a GET with a PTTL.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private static async ValueTask<bool> ReadOnceAsync(RedisCache self, RedisKey key, EntryReadSlot read, bool atomic)
    {
        if (atomic)
        {
            // One script reads the pair as one command where the transaction sends five; it runs on the primary, as the transaction does.
            if (await self.TryReadScriptAsync(ReadWithExpirationScript, [key], self._logReadScriptUnavailable, flags: CommandFlags.DemandMaster).ConfigureAwait(false) is { } snapshot)
            {
                var (snapshotScriptValue, snapshotScriptExpiration) = ReadReply(snapshot, self.Clock);
                read.TrySet(snapshotScriptValue, snapshotScriptExpiration);
                return true;
            }

            var transaction = self.Database.CreateTransaction();
            var snapshotValue = transaction.StringGetAsync(key, CommandFlags.DemandMaster);
            var snapshotTimeToLive = transaction.KeyTimeToLiveAsync(key, CommandFlags.DemandMaster);
            if (!await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false))
            {
                throw new InvalidOperationException("The read transaction was not committed");
            }

            read.TrySet(await snapshotValue.ConfigureAwait(false), self.Clock.ToDateTimeOffset(await snapshotTimeToLive.ConfigureAwait(false)));
            return true;
        }

        if (await self.TryReadScriptAsync(ReadWithExpirationScript, [key], self._logReadScriptUnavailable).ConfigureAwait(false) is { } reply)
        {
            var (scriptValue, scriptExpiration) = ReadReply(reply, self.Clock);
            read.TrySet(scriptValue, scriptExpiration);
            return true;
        }

        // A GET with a PTTL in one round trip. Not atomic: a key that expires between them reads as a value without a TTL.
        var flags = self.ReadFlagsFor(key);
        var valueTask = self.Database.StringGetAsync(key, flags);
        var timeToLiveTask = self.Database.KeyTimeToLiveAsync(key, flags);
        try
        {
            var value = await valueTask.ConfigureAwait(false);
            var expiration = self.Clock.ToDateTimeOffset(await timeToLiveTask.ConfigureAwait(false));
            read.TrySet(value, expiration);
            return true;
        }
        catch
        {
            valueTask.Forget();
            timeToLiveTask.Forget();
            throw;
        }
    }

    /// <summary>One attempt at a batch read: the script, or an MGET with a PTTL per key.</summary>
    private static async ValueTask<bool> ReadManyAsync((RedisCache Self, RedisKey[] Keys, StrongBox<StrongBox<(RedisValue[] Values, DateTimeOffset?[] Expirations)>?> Read) s, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (await s.Self.TryReadScriptAsync(ReadManyWithExpirationScript, s.Keys, s.Self._logReadScriptUnavailable).ConfigureAwait(false) is { } reply)
        {
            Interlocked.CompareExchange(ref s.Read.Value, new(ReadManyReply(reply, s.Keys.Length, s.Self.Clock)), null);
            return true;
        }

        // An MGET with a PTTL per key in one round trip; not atomic, see GetCacheEntryInternalAsync.
        var flags = s.Self.ReadFlagsFor(s.Keys);
        var mgetTask = s.Self.Database.StringGetAsync(s.Keys, flags);
        var expirationTasks = new Task<TimeSpan?>[s.Keys.Length];
        for (var i = 0; i < expirationTasks.Length; i++)
        {
            expirationTasks[i] = s.Self.Database.KeyTimeToLiveAsync(s.Keys[i], flags);
        }

        try
        {
            var values = await mgetTask.ConfigureAwait(false);
            var timesToLive = await Task.WhenAll(expirationTasks).ConfigureAwait(false);
            var clock = s.Self.Clock;
            Interlocked.CompareExchange(ref s.Read.Value, new((values, Array.ConvertAll(timesToLive, t => (DateTimeOffset?)clock.ToDateTimeOffset(t)))), null);
        }
        catch
        {
            mgetTask.Forget();
            Array.ForEach(expirationTasks, TaskObservation.Forget);
            throw;
        }

        return true;
    }

    /// <summary>Every key as a miss the server did not confirm.</summary>
    private static KeyValuePair<CacheKey, ICacheEntry<T?>>[] GetUnconfirmedEntries<T>(CacheKey[] keys) =>
        Array.ConvertAll(keys, static k => new KeyValuePair<CacheKey, ICacheEntry<T?>>(k, UnconfirmedMiss<T>.Instance));

    /// <summary>Marks each key whose slot's anchored read failed or was refused as unconfirmed: the key may hold a value.</summary>
    private static void MarkUnanchored<T>(CacheKey[] keys, int[] positions, KeyLife[] lives, KeyValuePair<CacheKey, ICacheEntry<T?>>[] retValues)
    {
        for (var k = 0; k < positions.Length; k++)
        {
            if (!lives[k].IsAnchored)
            {
                retValues[positions[k]] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(keys[positions[k]], UnconfirmedMiss<T>.Instance);
            }
        }
    }

    private static TItem[] MissingValues<T, TShape, TItem>(CacheKey[] keys)
        where TShape : struct, IValueShape<T, TItem>
    {
        var items = new TItem[keys.Length];
        for (var i = 0; i < keys.Length; i++)
        {
            items[i] = TShape.Of(keys[i], default);
        }

        return items;
    }

    /// <summary>Tri-state read: <c>IsNull</c> is a miss; <c>Length == 0</c> is a cached-null hit (only honored when <c>CacheNullValues</c> is on); non-empty is deserialized. A legacy round-trip to <c>default(T)</c> is also a miss when the option is off. A frame is judged by <paramref name="life"/>: null, then a tombstone, then the frame, then the inner value.</summary>
    private (bool Found, T? Value, int Unreadable) InterpretReadResult<T, TFormat>(RedisKey key, RedisValue value, KeyLife life, TFormat format, out bool undecoded, out FrameRead frame, bool offerRewrite = true, bool quiet = false)
        where TFormat : struct, IValueFormat
    {
        undecoded = false;
        frame = default;
        if (value.IsNull || (_readsTombstones && TombstoneValue.Is(value)))
        {
            return (false, default, 0);
        }

        if (TryReadFrame(value, out var entry))
        {
            if (entry.HasWindow && !EntryMetadataEnabled)
            {
                WarnWindowedFrameWithOptionOff();
            }

            // A frame is never offered for a rewrite; an expired one, or one that cannot be judged here, is no unreadable value.
            return JudgeFrame(entry, life, out frame)
                ? DecodeStored<T, TFormat>(key, entry.Inner, format, out undecoded, offerRewrite: false, quiet)
                : (false, default, 0);
        }

        if (life.IsAnchored && !JudgePlain(life, out frame))
        {
            return (false, default, 0);
        }

        return DecodeStored<T, TFormat>(key, value, format, out undecoded, offerRewrite, quiet);
    }

    private void WarnWindowedFrameWithOptionOff()
    {
        if (Interlocked.Exchange(ref _windowedFrameWarned, 1) == 0)
        {
            LogWindowedFrameWithOptionOff(Name);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The {CacheName} cache has EntryMetadataEnabled off and read a windowed frame: EntryMetadataEnabled was turned off before every windowed frame had expired. Turn FailSafeDistributedEnabled off first and turn EntryMetadataEnabled off only after the longest stale window has passed. Its reads and fills judge the frame, but ContainsAsync, the TTL commands and RefreshAsync answer from the key and can over-report or end a value early.")]
    private partial void LogWindowedFrameWithOptionOff(string cacheName);

    /// <summary>The bytes of a value as today's read decodes them.</summary>
    private (bool Found, T? Value, int Unreadable) DecodeStored<T, TFormat>(RedisKey key, RedisValue value, TFormat format, out bool undecoded, bool offerRewrite, bool quiet)
        where TFormat : struct, IValueFormat
    {
        undecoded = false;
        T? deserialized;
        byte[]? stored = null;
        if (value.Length() == 0)
        {
            deserialized = default;
        }
        else if (format.Sniff)
        {
            var outcome = ReadSniffed<T>(value, format.Readable, offerRewrite, out stored);
            if (outcome.IsMiss)
            {
                return InterpretSniffedMiss(value, outcome, quiet, out undecoded);
            }

            deserialized = outcome.Value;
            TrackSniffedRead(outcome, quiet);
        }
        else
        {
            // Before the deserialiser, which may throw on a tombstone: a node with the option has returned above.
            if (TombstoneValue.Is(value))
            {
                return (false, default, 0);
            }

            deserialized = DeserializeHeaderless<T>(value);
        }

        undecoded = deserialized is null && value.Length() != 0;
        if (!_cacheNullValues && IsDefault(deserialized))
        {
            return (false, default, 0);
        }

        // Only a sniffed read that offers a rewrite kept the bytes.
        if (stored is not null)
        {
            OfferRewriteWhenWanted(key, stored, format, deserialized);
        }

        return (true, deserialized, 0);
    }

    /// <summary>Reads a value by its format header. Only a rewrite keeps the bytes, in <paramref name="stored"/>.</summary>
    private ReadOutcome<T> ReadSniffed<T>(in RedisValue value, ReadableFormats? readable, bool offerRewrite, out byte[]? stored)
    {
        if (offerRewrite)
        {
            stored = value;
            return _formats.Reader!.Read<T>(stored.AsMemory(), readable);
        }

        // The memory of a reply is a view of it, so a frame's inner bytes are read in place. An array of them would be a copy.
        stored = null;
        ReadOnlyMemory<byte> inPlace = value;
        return _formats.Reader!.Read<T>(inPlace, readable);
    }

    /// <summary>A value with no header, read in place by the default JSON proxy and by a memory serializer, and through an array by any other.</summary>
    private T? DeserializeHeaderless<T>(in RedisValue value)
    {
        // The memory of a reply is a view of it, where an array of a frame's inner bytes would be a copy.
        ReadOnlyMemory<byte> inPlace = value;
        return _defaultProxy is { } proxy ? proxy.DeserializeSpan<T>(inPlace.Span) : ValueReader.Deserialize<T>(_serializer, _memorySerializer, inPlace);
    }

    private void OfferRewriteWhenWanted<T, TFormat>(RedisKey key, byte[] stored, TFormat format, T? deserialized)
        where TFormat : struct, IValueFormat
    {
        if (format.Readable!.MigrateTo is { } target && Migration is { } migration && !IsDefault(deserialized) && migration.Wants(target, stored))
        {
            OfferRewrite<T>(key, stored, target, migration);
        }
    }

    private (bool Found, T? Value, int Unreadable) InterpretSniffedMiss<T>(in RedisValue value, in ReadOutcome<T> outcome, bool quiet, out bool undecoded)
    {
        // A tombstone a node with the option left is also a miss, even when this node does not set one.
        if (TombstoneValue.Is(value))
        {
            undecoded = false;
            return (false, default, 0);
        }

        if (!quiet)
        {
            ReportReadMiss(outcome);
        }

        undecoded = true;
        return (false, default, outcome.UnreadableFormat);
    }

    private void TrackSniffedRead<T>(in ReadOutcome<T> outcome, bool quiet)
    {
        if (SerializerMetricsOn && !quiet)
        {
            TrackSerializer(Metrics.SerializerRead, _formats.Reader!.NameOf(outcome.SourceFormat), Name);
        }
    }

    private void ReportReadMiss<T>(ReadOutcome<T> outcome)
    {
        if (outcome.Failure is { } failure)
        {
            LogRedisCacheException(failure);
        }
        else if (outcome.ExcludedFormat != 0)
        {
            TrackUnreadable(outcome.ExcludedFormat, Name);
        }
    }

    /// <summary>As <see cref="InterpretReadResult{T, TFormat}"/>, for one value of a batch: a format no serializer owns joins <paramref name="unreadableKeys"/>, which the batch drops after it has reported.</summary>
    private (bool Found, T? Value) InterpretBatchRead<T, TFormat>(RedisKey redisKey, RedisValue value, KeyLife life, TFormat format, ref List<(RedisKey Key, RedisValue Read, int FormatId)>? unreadableKeys, out FrameRead frame)
        where TFormat : struct, IValueFormat
    {
        var (found, deserialized, unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, life, format, out _, out frame);
        if (unreadable != 0)
        {
            (unreadableKeys ??= []).Add((redisKey, value, unreadable));
        }

        return (found, deserialized);
    }

    /// <summary>One GET. A read that the client's clock judges goes to the primary only: SE.Redis sends a <c>PreferMaster</c> read to a replica while the primary is unreachable, and a lagging replica could answer a frame the primary has removed or replaced.</summary>
    private ValueTask<RedisValue> ReadStringAsync(RedisKey redisKey, bool demandMaster, CancellationToken token) =>
        _read.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            var flags = s.DemandMaster ? CommandFlags.DemandMaster : s.Self.ReadFlagsFor(s.Key);
            return s.Self.Database.StringGetAsync(s.Key, flags).AsValueTask();
        },
        (Self: this, Key: redisKey, DemandMaster: demandMaster),
        RedisValue.Null,
        token);

    /// <summary>What the first read of a value knows of its key: with the client's clock, nothing but the frame's own expiration.</summary>
    private KeyLife FirstReadLife(TimeSpan window)
    {
        if (_clientFrameClock)
        {
            return KeyLife.Client;
        }

        return window > TimeSpan.Zero ? KeyLife.Judged : KeyLife.Unknown;
    }

    private ValueTask<RedisValue> ReadValueForWindowAsync(RedisKey redisKey, TimeSpan window, CancellationToken token)
    {
        if (window > TimeSpan.Zero && !_clientFrameClock)
        {
            return ReadJudgedAsync(redisKey, token);
        }

        return ReadStringAsync(redisKey, _clientFrameClock, token);
    }

    // GenerateAndStoreAsync carries an inlined copy of this read; a change to one goes in both.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<(bool Found, T? Value, bool Windowed)> ReadGetOrAddProbeAsync<T, TFormat>(RedisKey redisKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        token.ThrowIfCancellationRequested();

        if (!IsConnected)
        {
            return (false, default, false);
        }

        var operation = StartOperation<T>(nameof(GetOrAddAsync));
        bool found = false;
        T? deserialized = default;
        var windowed = false;
        try
        {
            // Under a format with a window the first read is the judged one, so a hit costs one round trip. Under the client's clock it is one GET to the primary, whatever the window.
            var value = await ReadValueForWindowAsync(redisKey, format.Frame.Window, token).ConfigureAwait(false);
            (found, deserialized, var unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, FirstReadLife(format.Frame.Window), format, out _, out var frame);
            if (frame.ReadAgain)
            {
                value = await ReadJudgedAsync(redisKey, token).ConfigureAwait(false);
                (found, deserialized, unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, KeyLife.Judged, format, out _, out frame);
            }

            windowed = frame.Windowed;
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
            TrackRead(operation, found, redisKey);
        }

        return (found, deserialized, windowed);
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> GetAsync<T, TFormat>(RedisKey redisKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        T? ret = default;
        bool found = false;
        token.ThrowIfCancellationRequested();

        if (!IsConnected)
        {
            return default;
        }

        var operation = StartOperation<T>(nameof(GetAsync));

        try
        {
            // Under a format with a window the first read is the judged one, so a hit costs one round trip. Under the client's clock it is one GET to the primary, whatever the window.
            var value = await ReadValueForWindowAsync(redisKey, format.Frame.Window, token).ConfigureAwait(false);
            (found, ret, var unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, FirstReadLife(format.Frame.Window), format, out _, out var frame);
            if (frame.ReadAgain)
            {
                value = await ReadJudgedAsync(redisKey, token).ConfigureAwait(false);
                (found, ret, unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, KeyLife.Judged, format, out _, out _);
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
            TrackRead(operation, found, redisKey);
        }

        return ret;
    }

    private ValueTask<TItem[]> ReadValuesAsync<T, TShape, TItem>(CacheKey[] keys, CachePolicy? policy, CancellationToken token)
        where TShape : struct, IValueShape<T, TItem>
    {
        var format = FormatFor(policy, forWrite: false);
        if (FrameFor(policy) is { Window.Ticks: > 0 } frame)
        {
            return format.Sniff
                ? GetAsyncInternal<T, FramedFormat<ValueFormat>, TShape, TItem>(keys, new(format, frame), token)
                : GetAsyncInternal<T, FramedFormat<PlainFormat>, TShape, TItem>(keys, new(default, frame), token);
        }

        return format.Sniff
            ? GetAsyncInternal<T, ValueFormat, TShape, TItem>(keys, format, token)
            : GetAsyncInternal<T, PlainFormat, TShape, TItem>(keys, default, token);
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2436:Types and methods should not have too many generic parameters", Justification = "The struct format and result shape keep the shared Redis read free of boxing and virtual dispatch.")]
    private async ValueTask<TItem[]> GetAsyncInternal<T, TFormat, TShape, TItem>(CacheKey[] keys, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TShape : struct, IValueShape<T, TItem>
    {
        token.ThrowIfCancellationRequested();
        if (keys.Length == 0)
        {
            return [];
        }

        TItem[] retValues;
        var redisKeys = ToRedisKeys(keys, token);
        if (!IsConnected)
        {
            return MissingValues<T, TShape, TItem>(keys);
        }
        var operation = StartOperation<T>(nameof(GetAsyncInternal));
        var reads = InitReadsIfTracked(operation, redisKeys);
        List<(RedisKey Key, RedisValue Read, int FormatId)>? unreadableKeys = null;
        try
        {
            await EnsureConnectedAsync(_read, token).ConfigureAwait(false);
            retValues = MissingValues<T, TShape, TItem>(keys);
            List<int>? again = null;
            // Under a format with a window no MGET is sent: every key goes to the judged read.
            if (format.Frame.Window > TimeSpan.Zero)
            {
                again = [.. Enumerable.Range(0, keys.Length)];
            }
            else if (GroupsOfSlots(redisKeys, _logger) is { } groups)
            {
                var groupValues = await PerSlotAsync(
                    groups,
                    (Self: this, Keys: redisKeys, Token: token),
                    static (s, group) => s.Self.ReadSlotAsync(Pick(s.Keys, group), s.Token),
                    [],
                    LogRedisCacheException).ConfigureAwait(false);
                for (var g = 0; g < groups.Length; g++)
                {
                    RecordValues<T, TFormat, TShape, TItem>(keys, redisKeys, groups[g], groupValues[g], reads, retValues, format, ref unreadableKeys, ref again);
                }
            }
            else
            {
                var values = await ReadSlotAsync(redisKeys, token).ConfigureAwait(false);
                RecordValues<T, TFormat, TShape, TItem>(keys, redisKeys, null, values, reads, retValues, format, ref unreadableKeys, ref again);
            }

            if (again is not null)
            {
                // A frame with a window that MGET cannot judge: those keys again, through the judged read.
                var positions = again.ToArray();
                var judged = await ReadManyJudgedAsync(Pick(redisKeys, positions), token).ConfigureAwait(false);
                for (var k = 0; k < positions.Length; k++)
                {
                    var i = positions[k];
                    var (found, obj) = InterpretBatchRead<T, TFormat>(redisKeys[i], judged[k], KeyLife.Judged, format, ref unreadableKeys, out _);
                    reads?[i].Hit = found;
                    retValues[i] = TShape.Of(keys[i], obj);
                }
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
            retValues = MissingValues<T, TShape, TItem>(keys);
            reads = InitReadsIfTracked(operation, redisKeys);
        }
        finally
        {
            if (reads is not null)
            {
                TrackPerKey(operation, reads);
            }
        }

        if (unreadableKeys is not null)
        {
            await RemoveUnreadableAsync<T, TFormat>(unreadableKeys, format, token).ConfigureAwait(false);
        }

        return retValues;
    }

    /// <summary>One MGET of keys that share a slot.</summary>
    private ValueTask<RedisValue[]> ReadSlotAsync(RedisKey[] redisKeys, CancellationToken token) =>
        _read.ExecuteAsync(
            static (r, token) =>
            {
                token.ThrowIfCancellationRequested();
                return r.Self.Database.StringGetAsync(r.Keys, r.Self.ReadFlagsFor(r.Keys)).AsValueTask();
            },
            (Self: this, Keys: redisKeys),
            [],
            token);

    /// <summary>Records what one slot answered for the keys at <paramref name="group"/>, or for every key when it is null.</summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2436:Types and methods should not have too many generic parameters", Justification = "The struct format and result shape keep the shared Redis read free of boxing and virtual dispatch.")]
    private void RecordValues<T, TFormat, TShape, TItem>(CacheKey[] keys, RedisKey[] redisKeys, int[]? group, RedisValue[] values, (RedisKey Key, bool Hit)[]? reads, TItem[] retValues, TFormat format, ref List<(RedisKey Key, RedisValue Read, int FormatId)>? unreadableKeys, ref List<int>? again)
        where TFormat : struct, IValueFormat
        where TShape : struct, IValueShape<T, TItem>
    {
        // A slot whose read answered nothing reads as misses; the others keep their values.
        if (values.Length != (group?.Length ?? keys.Length))
        {
            return;
        }

        for (var j = 0; j < values.Length; j++)
        {
            var i = group is null ? j : group[j];
            var (found, obj) = InterpretBatchRead<T, TFormat>(redisKeys[i], values[j], KeyLife.Unknown, format, ref unreadableKeys, out var frame);
            reads?[i].Hit = found;
            retValues[i] = TShape.Of(keys[i], obj);
            if (frame.ReadAgain)
            {
                (again ??= []).Add(i);
            }
        }
    }

    private ValueTask<ICacheEntry<T?>> GetCacheEntryInternalAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token, string methodName = nameof(GetCacheEntryInternalAsync))
        where TFormat : struct, IValueFormat =>
        format.Frame.Window > TimeSpan.Zero
            ? GetCacheEntryAnchoredAsync<T, TFormat, EntryShape<T>, ICacheEntry<T?>>(cacheKey, format, methodName, token)
            : GetCacheEntryReadAsync<T, TFormat, EntryShape<T>, ICacheEntry<T?>>(cacheKey, format, methodName, token, oneGet: OneGetEntryRead);

    private void StartEntryRead<T>(
        CacheKey cacheKey, string methodName, out RedisKey redisKey, out TelemetryScope operation, out bool connected, CancellationToken token)
    {
        redisKey = ToRedisKey(cacheKey, token);
        connected = IsConnected;
        operation = connected ? StartOperation<T>(methodName) : default;
    }

    private void TrackEntryRead(ref TelemetryScope operation, bool found, RedisKey redisKey, bool deferTelemetry)
    {
        if (!deferTelemetry)
        {
            operation.Stop();
            TrackRead(operation, found, redisKey);
        }
    }

    /// <summary>The miss entry of an entry read that ended without an entry. A custom factory may throw: the caller then gets that exception, and a read whose report was left to its caller is reported here, since that caller never gets the operation.</summary>
    private ICacheEntry<T?> MissAfterRead<T>(TelemetryScope operation, RedisKey redisKey, bool deferTelemetry)
    {
        try
        {
            return DefaultEntry<T>();
        }
        catch when (deferTelemetry)
        {
            operation.Stop();
            TrackRead(operation, false, redisKey);
            throw;
        }
    }

    private ValueTask<bool> RemoveUnreadableEntryAsync<T>(RedisKey key, RedisValue value, int unreadable, CancellationToken token) =>
        unreadable == 0 ? default : RemoveUnreadableAsync<T>(key, value, unreadable, token);

    /// <summary>The entry read starting with a plain value and TTL pair, or with <paramref name="oneGet"/> a GET that a deadline frame answers alone.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2436:Types and methods should not have too many generic parameters", Justification = "The struct format and result shape keep the shared Redis read free of boxing and virtual dispatch. The entry value and shaped result types are separate type parameters.")]
    private async ValueTask<TResult> GetCacheEntryReadAsync<T, TFormat, TShape, TResult>(CacheKey cacheKey, TFormat format, string methodName, CancellationToken token, bool oneGet = false)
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
            RedisValue value;
            DateTimeOffset? expiration;
            KeyLife life;
            if (oneGet)
            {
                (value, life) = await ReadCarriedAsync(redisKey, token).ConfigureAwait(false);
                if (!life.IsCarriedOrLate)
                {
                    // The pipeline gave its default: an open circuit refused the GET or the PTTL.
                    ret = UnconfirmedMiss<T>.Instance;
                    return TShape.Of(ret, fromRead: true, expired: false, redisKey, operation);
                }

                expiration = life.Deadline;
            }
            else
            {
                // Per attempt; one holder so the pipeline stays bool without allocating an inner box.
                var read = new EntryReadSlot();
                var committed = await _read.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return ReadOnceAsync(s.Self, s.Key, s.Read, atomic: false);
                },
                (Self: this, Key: redisKey, Read: read),
                default,
                token).ConfigureAwait(false);

                if (!committed || !read.TryGet(out value, out expiration))
                {
                    // The pipeline gave its default: an open circuit refused the read.
                    ret = UnconfirmedMiss<T>.Instance;
                    return TShape.Of(ret, fromRead: true, expired: false, redisKey, operation);
                }

                life = KeyLife.Late(expiration);
            }

            answered = true;
            var (entry, readAgain, frameExpired, unreadable) = InterpretEntryRead<T, TFormat>(redisKey, value, life, expiration, format);
            if (readAgain)
            {
                // Neither a late read nor a one-GET read accepts a frame with a window. The anchored read alone judges it, so until it answers the key may hold a value.
                answered = false;
                (value, life) = await ReadAtomicAsync(redisKey, token).ConfigureAwait(false);
                if (!life.IsAnchored)
                {
                    // The pipeline gave its default: the anchored read was refused.
                    ret = UnconfirmedMiss<T>.Instance;
                    return TShape.Of(ret, fromRead: true, expired: false, redisKey, operation);
                }

                answered = true;
                (entry, _, frameExpired, unreadable) = InterpretEntryRead<T, TFormat>(redisKey, value, life, null, format);
            }

            ret = entry;
            expired = frameExpired;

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

    /// <summary>The first read of an entry under the client's clock: one GET on the primary, then a PTTL only for a value that is neither a deadline frame still ahead nor one with a window. The default life is a refused read.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<(RedisValue Value, KeyLife Life)> ReadCarriedAsync(RedisKey redisKey, CancellationToken token)
    {
        // Pooled, as the pipelines consume a command's task once.
        var got = await _read.ExecuteAsync([AsyncMethodBuilder(typeof(Pooled<>))] static async ValueTask<RedisValue?> (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            return await s.Self.Database.StringGetAsync(s.Key, CommandFlags.DemandMaster).ConfigureAwait(false);
        },
        (Self: this, Key: redisKey),
        null,
        token).ConfigureAwait(false);

        if (got is not { } value)
        {
            return default;
        }

        if (!NeedsTimeToLive(value, Clock.GetUtcNow()))
        {
            return (value, KeyLife.Carried);
        }

        return await ReadTimeToLiveAsync(redisKey, token).ConfigureAwait(false) is { } timeToLive ? WithTimeToLive(value, timeToLive) : default;
    }

    /// <summary>The first read of a batch of entries under the client's clock, per slot. A default life is a key whose MGET or PTTL the server did not answer.</summary>
    private async Task<(RedisValue[] Values, KeyLife[] Lives)> ReadCarriedManyAsync(RedisKey[] redisKeys, int[][] groups, CancellationToken token)
    {
        var values = new RedisValue[redisKeys.Length];
        var lives = new KeyLife[redisKeys.Length];
        await PerSlotAsync(
            groups,
            (Self: this, Keys: redisKeys, Values: values, Lives: lives, Token: token),
            static (s, group) => s.Self.ReadCarriedSlotAsync(s.Keys, group, s.Values, s.Lives, s.Token),
            false,
            LogRedisCacheException).ConfigureAwait(false);
        return (values, lives);
    }

    /// <summary>One slot of <see cref="ReadCarriedManyAsync"/>: one MGET on the primary, then one pipelined PTTL for each value that needs it. False when the pipeline refused the MGET.</summary>
    private async ValueTask<bool> ReadCarriedSlotAsync(RedisKey[] redisKeys, int[] group, RedisValue[] values, KeyLife[] lives, CancellationToken token)
    {
        var got = await _read.ExecuteAsync(static async (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            return (RedisValue[]?)await s.Self.Database.StringGetAsync(s.Keys, CommandFlags.DemandMaster).ConfigureAwait(false);
        },
        (Self: this, Keys: Pick(redisKeys, group)),
        null,
        token).ConfigureAwait(false);

        if (got is not { } read)
        {
            return false;
        }

        List<int>? late = null;
        var now = Clock.GetUtcNow();
        for (var j = 0; j < group.Length; j++)
        {
            var i = group[j];
            values[i] = read[j];
            if (NeedsTimeToLive(read[j], now))
            {
                (late ??= []).Add(i);
            }
            else
            {
                lives[i] = KeyLife.Carried;
            }
        }

        if (late is null)
        {
            return true;
        }

        var positions = late.ToArray();
        if (await ReadTimesToLiveAsync(Pick(redisKeys, positions), token).ConfigureAwait(false) is { } timesToLive)
        {
            for (var k = 0; k < positions.Length; k++)
            {
                var i = positions[k];
                (values[i], lives[i]) = WithTimeToLive(values[i], timesToLive[k]);
            }
        }

        return true;
    }

    /// <summary>A value with its key's PTTL reply: -2 is a key that ended after the read, -1 a key without a TTL.</summary>
    private (RedisValue Value, KeyLife Life) WithTimeToLive(in RedisValue value, long timeToLive) =>
        timeToLive == -2 ? (RedisValue.Null, KeyLife.Carried) : (value, KeyLife.Late(LateDeadline(timeToLive, Clock.GetUtcNow())));

    /// <summary>One PTTL on the primary, as Redis answers it: -2 for a missing key, -1 for a key without a TTL. Null when the pipeline refused it.</summary>
    private ValueTask<long?> ReadTimeToLiveAsync(RedisKey key, CancellationToken token) =>
        _read.ExecuteAsync(static async (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            // The raw reply: SE.Redis answers a missing key and a key without a TTL with the same null.
            return (long?)(long)await s.Self.Database.ExecuteAsync("PTTL", [s.Key], CommandFlags.DemandMaster).ConfigureAwait(false);
        },
        (Self: this, Key: key),
        null,
        token);

    /// <summary>As <see cref="ReadTimeToLiveAsync"/>, one PTTL per key, pipelined in one attempt. Null when the pipeline refused them.</summary>
    private ValueTask<long[]?> ReadTimesToLiveAsync(RedisKey[] keys, CancellationToken token) =>
        _read.ExecuteAsync(static async (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            var sent = new Task<RedisResult>[s.Keys.Length];
            for (var i = 0; i < sent.Length; i++)
            {
                sent[i] = s.Self.Database.ExecuteAsync("PTTL", [s.Keys[i]], CommandFlags.DemandMaster);
            }

            try
            {
                var timesToLive = new long[sent.Length];
                for (var i = 0; i < sent.Length; i++)
                {
                    timesToLive[i] = (long)await sent[i].ConfigureAwait(false);
                }

                return (long[]?)timesToLive;
            }
            catch
            {
                Array.ForEach(sent, TaskObservation.Forget);
                throw;
            }
        },
        (Self: this, Keys: keys),
        null,
        token);

    /// <summary>The snapshot read: the plain pair, then the anchored read when the frame asks for it. Under a format with a window the anchored read on the master answers alone, with no plain pair first.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<SnapshotRead<T>> ReadSnapshotInternalAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token, StrongBox<RedisValue>? raw = null, SnapshotReadForm readForm = SnapshotReadForm.ValueAndTtl)
        where TFormat : struct, IValueFormat
    {
        token.ThrowIfCancellationRequested();
        if (!IsConnected)
        {
            return default;
        }

        if (!TryGetSnapshotKey(cacheKey, token, out var redisKey))
        {
            return default;
        }

        var operation = StartOperation<T>(nameof(ReadSnapshotAsync));
        var found = false;
        try
        {
            if (readForm != SnapshotReadForm.ValueAndTtl &&
                await TryPointSnapshotAsync<T, TFormat>(redisKey, format, readForm, token).ConfigureAwait(false) is { } probe)
            {
                found = probe.Outcome == SnapshotOutcome.Found;
                operation.Stop();
                return probe;
            }

            RedisValue value = default;
            SnapshotRead<T> snapshot = default;
            var anchoredOnly = format.Frame.Window > TimeSpan.Zero;
            if (!anchoredOnly)
            {
                var read = new EntryReadSlot();
                var committed = await _read.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return ReadOnceAsync(s.Self, s.Key, s.Read, atomic: true);
                },
                (Self: this, Key: redisKey, Read: read),
                default,
                token).ConfigureAwait(false);

                if (!committed || !read.TryGet(out value, out var expiration))
                {
                    operation.Stop();
                    return default;
                }
                snapshot = InterpretSnapshot<T, TFormat>(redisKey, value, KeyLife.Late(expiration), Clock.ToDateTimeOffset(expiration), format, out var frame);
                anchoredOnly = frame.ReadAgain;
            }

            if (anchoredOnly)
            {
                // The answer comes from the anchored read alone: its value, its bytes and its deadline.
                (value, var life) = await ReadAtomicAsync(redisKey, token, onMaster: true).ConfigureAwait(false);
                if (!life.IsAnchored)
                {
                    operation.Stop();
                    return default;
                }

                snapshot = InterpretSnapshot<T, TFormat>(redisKey, value, life, DateTimeOffset.MaxValue, format, out _);
            }

            raw?.Value = value;

            found = snapshot.Outcome == SnapshotOutcome.Found;
            operation.Stop();
            return snapshot;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            operation.Stop();
            LogRedisCacheException(ex);
            return default;
        }
        finally
        {
            TrackRead(operation, found, redisKey);
        }
    }

    private bool TryGetSnapshotKey(CacheKey cacheKey, CancellationToken token, out RedisKey redisKey)
    {
        try
        {
            redisKey = ToRedisKey(cacheKey, token);
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogRedisCacheException(ex);
            redisKey = default;
            return false;
        }
    }

    // Redis enforces expiry for unframed bytes on GET. Only a leftover windowed frame that needs the key lifetime requests the snapshot.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<SnapshotRead<T>?> TryPointSnapshotAsync<T, TFormat>(RedisKey key, TFormat format, SnapshotReadForm readForm, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var probe = await _read.ExecuteAsync(
            [AsyncMethodBuilder(typeof(Pooled<>))] static async ValueTask<RedisValue?> (state, ct) =>
            {
                ct.ThrowIfCancellationRequested();
                return await state.Cache.Database.StringGetAsync(state.Key, CommandFlags.DemandMaster).ConfigureAwait(false);
            },
            (Cache: this, Key: key),
            default,
            token).ConfigureAwait(false);

        if (probe is not { } value)
        {
            return default(SnapshotRead<T>);
        }

        if (value.IsNull)
        {
            return new SnapshotRead<T>(SnapshotOutcome.Absent, null);
        }

        var life = readForm == SnapshotReadForm.FramedPoint ? KeyLife.Embedded : KeyLife.Unknown;
        var snapshot = InterpretSnapshot<T, TFormat>(key, value, life, DateTimeOffset.MaxValue, format, out var frame);
        return frame.ReadAgain ? null : snapshot;
    }

    private (ICacheEntry<T?>? Entry, bool ReadAgain, bool Expired, int Unreadable) InterpretEntryRead<T, TFormat>(
        RedisKey key, RedisValue value, KeyLife life, DateTimeOffset? expiration, TFormat format)
        where TFormat : struct, IValueFormat
    {
        var (found, deserialized, unreadable) = InterpretReadResult<T, TFormat>(key, value, life, format, out _, out var frame);
        var entry = found ? EntryOf(deserialized, frame.LogicalExpiration ?? expiration ?? DateTimeOffset.MaxValue, frame) : null;
        return (entry, frame.ReadAgain, frame.Expired, unreadable);
    }

    /// <summary>The entry of a read: the library's observed entry when the frame handed on bounds, which no custom factory can hold, else the factory's.</summary>
    private ICacheEntry<T?> EntryOf<T>(T? value, DateTimeOffset expiration, in FrameRead frame) =>
        frame.Observed.IsSet
            ? CacheEntryFactory.CreateObserved(value, expiration, frame.Observed, frame.Validators)
            : _cacheEntryFactory.Create(value, expiration, frame.Validators);

    private SnapshotRead<T> InterpretSnapshot<T, TFormat>(RedisKey key, RedisValue value, KeyLife life, DateTimeOffset expiration, TFormat format, out FrameRead frame)
        where TFormat : struct, IValueFormat
    {
        var (outcome, deserialized) = InterpretStored<T, TFormat>(key, value, life, format, offerRewrite: true, out frame);
        return outcome == SnapshotOutcome.Found
            ? new SnapshotRead<T>(SnapshotOutcome.Found, EntryOf(deserialized, frame.LogicalExpiration ?? expiration, frame))
            : new SnapshotRead<T>(outcome, null);
    }

    /// <summary>What a snapshot read makes of stored bytes; the codec seam reads through it too, so the two cannot differ. A frame that is expired or cannot be judged is absent, not unreadable.</summary>
    private (SnapshotOutcome Outcome, T? Value) InterpretStored<T, TFormat>(RedisKey key, RedisValue value, KeyLife life, TFormat format, bool offerRewrite, out FrameRead frame, bool quiet = false)
        where TFormat : struct, IValueFormat
    {
        bool found;
        T? deserialized;
        bool undecoded;
        frame = default;
        try
        {
            (found, deserialized, _) = InterpretReadResult<T, TFormat>(key, value, life, format, out undecoded, out frame, offerRewrite, quiet);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            if (!quiet)
            {
                LogRedisCacheException(ex);
            }

            return (SnapshotOutcome.Unreadable, default);
        }

        if (undecoded)
        {
            return (SnapshotOutcome.Unreadable, default);
        }

        return found ? (SnapshotOutcome.Found, deserialized) : (SnapshotOutcome.Absent, default);
    }

    private async ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> GetCacheEntriesInternalAsync<T, TFormat>(CacheKey[] keys, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        token.ThrowIfCancellationRequested();
        if (keys.Length == 0)
        {
            return [];
        }
        var redisKeys = ToRedisKeys(keys, token);
        if (!IsConnected)
        {
            return GetDefaultEntries<T>(keys);
        }

        var operation = StartOperation<T>(nameof(GetCacheEntriesInternalAsync));
        var retValues = GetDefaultEntries<T>(keys);
        var reads = InitReads(redisKeys);
        List<(RedisKey Key, RedisValue Read, int FormatId)>? unreadableKeys = null;
        // Until the server answers, a failure says nothing about the keys: the misses it leaves are unconfirmed.
        var answered = false;
        try
        {
            await EnsureConnectedAsync(_read, token).ConfigureAwait(false);
            var groups = SlotGroups(redisKeys, _logger);
            List<int>? again;
            var windowed = format.Frame.Window > TimeSpan.Zero;
            if (!windowed && OneGetEntryRead)
            {
                var carried = await ReadCarriedManyAsync(redisKeys, groups, token).ConfigureAwait(false);
                answered = true;
                again = RecordCarriedEntries(keys, carried, reads, retValues, format, ref unreadableKeys);
            }
            else
            {
                var groupReads = await ReadEntryGroupsAsync(redisKeys, groups, windowed, token).ConfigureAwait(false);
                answered = true;
                again = RecordEntryGroups(keys, groups, groupReads, windowed, reads, retValues, format, ref unreadableKeys);
            }

            if (again is not null)
            {
                // A late read never accepts a frame with a window: those keys again, through the anchored read, whose answers alone make the entries.
                // Until it answers, a failure says nothing about them.
                answered = false;
                var positions = again.ToArray();
                if (!TryCompleteAtomicBatchRead(Pick(redisKeys, positions), onMaster: false, out var batch, out var pending, token))
                {
                    batch = await pending.ConfigureAwait(false);
                }

                // The server answered: a key whose slot it could not read stays unconfirmed, and a value that fails to decode is a miss, as in the plain read.
                MarkUnanchored(keys, positions, batch.Lives, retValues);
                answered = true;
                RecordAnchoredEntries(keys, reads, positions, batch, retValues, format, ref unreadableKeys);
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
            retValues = EntriesAfterFailure(keys, retValues, answered);
            reads = InitReads(redisKeys);
        }
        finally
        {
            TrackPerKey(operation, reads);
        }

        if (unreadableKeys is not null)
        {
            await RemoveUnreadableAsync<T, TFormat>(unreadableKeys, format, token).ConfigureAwait(false);
        }

        return retValues;
    }

    private RedisKey[] ToRedisKeys(CacheKey[] keys, CancellationToken token)
    {
        var redisKeys = new RedisKey[keys.Length];
        for (var i = 0; i < keys.Length; i++)
        {
            redisKeys[i] = ToRedisKey(keys[i], token);
        }

        return redisKeys;
    }

    /// <summary>The value and TTL pair of each slot group, one read per group. Under a format with a window no pair is sent: every key goes to the anchored read.</summary>
    private Task<StrongBox<(RedisValue[] Values, DateTimeOffset?[] Expirations)>?[]> ReadEntryGroupsAsync(RedisKey[] redisKeys, int[][] groups, bool windowed, CancellationToken token) =>
        PerSlotAsync(
            windowed ? [] : groups,
            (Self: this, Keys: redisKeys, Token: token),
            static async (s, group) =>
            {
                var read = new StrongBox<StrongBox<(RedisValue[] Values, DateTimeOffset?[] Expirations)>?>();
                var committed = await s.Self._read.ExecuteAsync(
                ReadManyAsync,
                (s.Self, Keys: Pick(s.Keys, group), Read: read),
                default,
                s.Token).ConfigureAwait(false);
                return committed ? read.Value : null;
            },
            null,
            LogRedisCacheException);

    /// <summary>The entries a failed batch read leaves: once the server answered, the unconfirmed ones stay and the rest are misses. Before that every key is unconfirmed.</summary>
    private KeyValuePair<CacheKey, ICacheEntry<T?>>[] EntriesAfterFailure<T>(CacheKey[] keys, KeyValuePair<CacheKey, ICacheEntry<T?>>[] entries, bool answered) =>
        answered ? GetDefaultEntriesKeepingUnconfirmed(entries) : GetUnconfirmedEntries<T>(keys);

    private void RecordAnchoredEntries<T, TFormat>(CacheKey[] keys, (RedisKey Key, bool Hit)[] reads, int[] positions, (RedisValue[] Values, KeyLife[] Lives) batch, KeyValuePair<CacheKey, ICacheEntry<T?>>[] retValues, TFormat format, ref List<(RedisKey Key, RedisValue Read, int FormatId)>? unreadableKeys)
        where TFormat : struct, IValueFormat
    {
        for (var k = 0; k < positions.Length; k++)
        {
            var i = positions[k];
            if (!batch.Lives[k].IsAnchored)
            {
                // Marked unconfirmed by MarkUnanchored.
                continue;
            }

            var (found, deserialized) = InterpretBatchRead<T, TFormat>(reads[i].Key, batch.Values[k], batch.Lives[k], format, ref unreadableKeys, out var frame);
            if (found)
            {
                reads[i].Hit = true;
                retValues[i] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(keys[i], EntryOf(deserialized, frame.LogicalExpiration ?? DateTimeOffset.MaxValue, frame));
            }
        }
    }

    private List<int>? RecordEntryGroups<T, TFormat>(CacheKey[] keys, int[][] groups, StrongBox<(RedisValue[] Values, DateTimeOffset?[] Expirations)>?[] groupReads, bool windowed, (RedisKey Key, bool Hit)[] reads, KeyValuePair<CacheKey, ICacheEntry<T?>>[] retValues, TFormat format, ref List<(RedisKey Key, RedisValue Read, int FormatId)>? unreadableKeys)
        where TFormat : struct, IValueFormat
    {
        if (windowed)
        {
            // No pair was read: every key goes to the anchored read.
            return [.. Enumerable.Range(0, keys.Length)];
        }

        List<int>? again = null;
        for (var g = 0; g < groups.Length; g++)
        {
            // A slot whose read did not commit reads as unconfirmed misses; the others keep their entries.
            var group = groups[g];
            if (groupReads[g] is not { } result)
            {
                foreach (var i in group)
                {
                    retValues[i] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(keys[i], UnconfirmedMiss<T>.Instance);
                }

                continue;
            }

            var (values, expirations) = result.Value;
            for (var j = 0; j < group.Length; j++)
            {
                var i = group[j];
                if (RecordEntry(keys, i, values[j], KeyLife.Late(expirations[j]), expirations[j], reads, retValues, format, ref unreadableKeys))
                {
                    (again ??= []).Add(i);
                }
            }
        }

        return again;
    }

    private List<int>? RecordCarriedEntries<T, TFormat>(CacheKey[] keys, (RedisValue[] Values, KeyLife[] Lives) batch, (RedisKey Key, bool Hit)[] reads, KeyValuePair<CacheKey, ICacheEntry<T?>>[] retValues, TFormat format, ref List<(RedisKey Key, RedisValue Read, int FormatId)>? unreadableKeys)
        where TFormat : struct, IValueFormat
    {
        List<int>? again = null;
        for (var i = 0; i < keys.Length; i++)
        {
            var life = batch.Lives[i];
            if (!life.IsCarriedOrLate)
            {
                // Its slot's MGET or its own PTTL went unanswered: the key may hold a value. The keys the server answered keep their entries.
                retValues[i] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(keys[i], UnconfirmedMiss<T>.Instance);
                continue;
            }

            if (RecordEntry(keys, i, batch.Values[i], life, life.Deadline, reads, retValues, format, ref unreadableKeys))
            {
                (again ??= []).Add(i);
            }
        }

        return again;
    }

    /// <summary>Records the entry of one key of a batch; true when its frame asks for the anchored read.</summary>
    private bool RecordEntry<T, TFormat>(CacheKey[] keys, int i, RedisValue value, KeyLife life, DateTimeOffset? expiration, (RedisKey Key, bool Hit)[] reads, KeyValuePair<CacheKey, ICacheEntry<T?>>[] retValues, TFormat format, ref List<(RedisKey Key, RedisValue Read, int FormatId)>? unreadableKeys)
        where TFormat : struct, IValueFormat
    {
        var (found, deserialized) = InterpretBatchRead<T, TFormat>(reads[i].Key, value, life, format, ref unreadableKeys, out var frame);
        if (found)
        {
            reads[i].Hit = true;
            retValues[i] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(
                keys[i],
                EntryOf(deserialized, frame.LogicalExpiration ?? Clock.ToDateTimeOffset(expiration), frame));
        }

        return frame.ReadAgain;
    }

    private ICacheEntry<T?> DefaultEntry<T>() =>
        _cacheEntryFactory.Create<T?>(default, DateTimeOffset.MinValue);

    private KeyValuePair<CacheKey, ICacheEntry<T?>>[] GetDefaultEntries<T>(CacheKey[] keys) =>
        [.. keys.Select(k => new KeyValuePair<CacheKey, ICacheEntry<T?>>(k, DefaultEntry<T>()))];

    /// <summary>Every key as a miss, except those already marked unconfirmed: a later failure does not confirm them.</summary>
    private KeyValuePair<CacheKey, ICacheEntry<T?>>[] GetDefaultEntriesKeepingUnconfirmed<T>(KeyValuePair<CacheKey, ICacheEntry<T?>>[] entries) =>
        Array.ConvertAll(entries, e => e.Value is IUnconfirmedMiss ? e : new KeyValuePair<CacheKey, ICacheEntry<T?>>(e.Key, DefaultEntry<T>()));

    private sealed class EntryReadSlot
    {
        private int _state;
        private RedisValue _value;
        private DateTimeOffset? _expiration;

        public void TrySet(RedisValue value, DateTimeOffset? expiration)
        {
            if (Interlocked.CompareExchange(ref _state, 1, 0) == 0)
            {
                _value = value;
                _expiration = expiration;
                Volatile.Write(ref _state, 2);
            }
        }

        public bool TryGet(out RedisValue value, out DateTimeOffset? expiration)
        {
            if (Volatile.Read(ref _state) == 2)
            {
                value = _value;
                expiration = _expiration;
                return true;
            }

            value = default;
            expiration = null;
            return false;
        }
    }
}
