using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache : IFillManyTier
{
    public ValueTask<FillResult<T>[]> TryFillManyAsync<T>(KeyValuePair<CacheKey, T?>[] entries, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token, TimeSpan? generatorElapsed = null) =>
        TryFillManyCoreAsync(entries, expiration, policy, generatorElapsed, default, token);

    private static List<int> StorableSlotPositions(bool[] storable, int[] group)
    {
        var open = new List<int>(group.Length);
        for (var j = 0; j < group.Length; j++)
        {
            if (storable[group[j]])
            {
                open.Add(j);
            }
        }

        return open;
    }

    /// <summary>Whether the keys of a batch take the fill script. One key does, and so do keys under a fail-safe window: they outlive their frame, so a refill meets the expired frame and its SET NX would lose. Other keys go as SET NX, since a script per key costs the client and Redis more and a lost NX is rare.</summary>
    private static bool FillsByScript<TFormat>(int storable, TFormat format)
        where TFormat : struct, IValueFormat =>
        storable == 1 || format.Frame.Window > TimeSpan.Zero;

    private static async ValueTask<FillRaw?[]?> FillSlotOnceAsync<TDeadline>(RedisCache self, RedisKey[] keys, RedisValue[] serialized, bool[] storable, int[] group, TDeadline deadline, FillFence fence, bool scripted, CancellationToken token)
        where TDeadline : struct, IWriteDeadline
    {
        token.ThrowIfCancellationRequested();
        var raws = new FillRaw?[group.Length];
        var open = StorableSlotPositions(storable, group);

        if (scripted && self.RewriteScriptsOn)
        {
            var fills = open.Select(j => FillAfterAsync(self, keys[group[j]], serialized[group[j]], deadline, lost: false, fence, token).AsTask()).ToArray();
            for (var k = 0; k < open.Count; k++)
            {
                raws[open[k]] = (await self.SettleAsync(fills[k], log: false).ConfigureAwait(false)).Value;
            }

            self.ReportFailures(fills);
            return raws;
        }

        // One remainder and one gate answer for every key of the slot attempt. A life under 1 ms has run out: the client would send a TTL of 0, which Redis refuses.
        var remaining = deadline.Left(self);
        if (!RedisUtils.Sendable(remaining))
        {
            foreach (var j in open)
            {
                raws[j] = FillRaw.Lapsed;
            }

            return raws;
        }

        // One flush for the slot: every key is sent before any reply is awaited.
        var gate = NeverFramedDeadline<TDeadline>() ? default : self.GateNow();
        var batch = self.Database.CreateBatch();
        var sets = new Task<bool>[open.Count];
        for (var k = 0; k < open.Count; k++)
        {
            var i = group[open[k]];
            var (bytes, ttl) = deadline.Form(serialized[i], remaining, gate);
            sets[k] = batch.StringSetAsync(keys[i], bytes, ttl, When.NotExists, CommandFlags.DemandMaster);
        }

        batch.Execute();

        // Each command answers for its own key: one that failed leaves the others' outcomes standing.
        List<int>? lost = null;
        for (var k = 0; k < open.Count; k++)
        {
            switch (await self.SettleAsync(sets[k], log: false).ConfigureAwait(false))
            {
                case (true, true):
                    raws[open[k]] = new FillRaw(true, RedisValue.Null, DateTimeOffset.MaxValue);
                    break;
                case (true, false):
                    (lost ??= []).Add(open[k]);
                    break;
            }
        }

        self.ReportFailures(sets);
        if (lost is not null)
        {
            var reads = lost.Select(j => FillAfterAsync(self, keys[group[j]], serialized[group[j]], deadline, lost: true, fence, token).AsTask()).ToArray();
            for (var k = 0; k < lost.Count; k++)
            {
                raws[lost[k]] = (await self.SettleAsync(reads[k]).ConfigureAwait(false)).Value;
            }
        }

        return raws;
    }

    private ValueTask<FillResult<T>[]> TryFillManyCoreAsync<T>(KeyValuePair<CacheKey, T?>[] entries, DateTimeOffset expiration, CachePolicy? policy, TimeSpan? generatorElapsed, WriteAnchor anchor, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        var frame = FrameFor(policy);
        // A caller of the Redis tier itself takes the anchor of its instant here; a layered caller hands its own.
        var deadline = !frame.IsNone && !anchor.IsSet ? ExpirationAnchored(expiration, out anchor) : GetExpiration(expiration);
        var fence = generatorElapsed is { } elapsed ? NewFence(elapsed) : default;
        if (!frame.IsNone)
        {
            frame = frame with { Anchor = anchor };
            return format.IsDefault
                ? TryFillManyInternalAsync(entries, deadline, new FramedFormat<PlainFormat>(default, frame), fence, token)
                : TryFillManyInternalAsync(entries, deadline, new FramedFormat<ValueFormat>(format, frame), fence, token);
        }

        return format.IsDefault
            ? TryFillManyInternalAsync(entries, deadline, default(PlainFormat), fence, token)
            : TryFillManyInternalAsync(entries, deadline, format, fence, token);
    }

    /// <summary>The command's answer, or none when it failed; a cancellation is not a failure of the key.</summary>
    private async ValueTask<(bool Answered, TResult? Value)> SettleAsync<TResult>(Task<TResult> command, bool log = true)
    {
        try
        {
            return (true, await command.ConfigureAwait(false));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (log)
            {
                LogRedisCacheException(ex);
            }

            return (false, default);
        }
    }

    /// <summary>Logs each failure of a slot that has an answer. A slot with none fails as a whole, so the pipeline counts it and sends it again when no command of it ran.</summary>
    /// <param name="commands">Commands that have all ended, none of them cancelled.</param>
    private void ReportFailures(Task[] commands)
    {
        Exception? failure = null;
        var failed = 0;
        foreach (var command in commands)
        {
            if (command.Exception is not { InnerException: { } ex })
            {
                continue;
            }

            failed++;

            // The one that may have run decides for the slot.
            if (failure is null || RedisUtils.NeverRan(failure))
            {
                failure = ex;
            }
        }

        if (failure is null)
        {
            return;
        }

        if (failed == commands.Length)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
        }

        foreach (var command in commands)
        {
            if (command.Exception is { InnerException: { } ex })
            {
                LogRedisCacheException(ex);
            }
        }
    }

    // One stamp for the batch: its generator is one, and the stamp check is made once. None where nothing is framed, and no clock read for the age of a generator when no stamp is written.
    private long BatchStamp<TFormat>(TFormat format, FillFence fence)
        where TFormat : struct, IValueFormat
    {
        if (NeverFramed<TFormat>() || !format.Frame.Stamps)
        {
            return 0;
        }

        return StampFor(format.Frame, fence.Age(this));
    }

    private ValueTask<FillResult<T>[]> TryFillManyInternalAsync<T, TFormat>(KeyValuePair<CacheKey, T?>[] entries, DateTimeOffset deadline, TFormat format, FillFence fence, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        NeverFramed<TFormat>()
            ? FillManyInternalAsync(entries, new PlainWriteDeadline(deadline), format, fence, token)
            : FillManyInternalAsync(entries, new AnchoredWriteDeadline(deadline, format.Frame.Anchor), format, fence, token);

    private async ValueTask<FillResult<T>[]> FillManyInternalAsync<T, TFormat, TDeadline>(KeyValuePair<CacheKey, T?>[] entries, TDeadline deadline, TFormat format, FillFence fence, CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        token.ThrowIfCancellationRequested();
        var results = new FillResult<T>[entries.Length];
        var redisKeys = Array.ConvertAll(entries, e => ToRedisKey(e.Key, token));
        if (!IsConnected || entries.Length == 0)
        {
            return results;
        }

        var operation = StartOperation<T>(nameof(TryFillAsync));
        var serialized = new RedisValue[entries.Length];
        var payloads = new SerializedPayload[entries.Length];
        var storable = new bool[entries.Length];
        var stored = 0;
        var ok = false;
        NoteWritten(redisKeys);
        try
        {
            // One stamp for the batch: its generator is one, and the stamp check is made once.
            var stamp = BatchStamp(format, fence);
            for (var i = 0; i < entries.Length; i++)
            {
                var isNull = IsDefault(entries[i].Value);
                if (!CanStore(entries[i].Key, redisKeys[i], isNull, typeof(T)))
                {
                    continue;
                }

                storable[i] = true;
                stored++;
                (serialized[i], payloads[i]) = isNull ? (RedisValue.EmptyString, default(SerializedPayload)) : SerializeValue(entries[i].Value, format);
                _auditKeySize?.Invoke(Logged(entries[i].Key, redisKeys[i], typeof(T)), serialized[i]);
                if (!NeverFramed<TFormat>())
                {
                    serialized[i] = FramedUntilWith(serialized[i], deadline.At, format.Frame, stamp, payloads[i].HeadRoom).Stored;
                }
            }

            await EnsureConnectedAsync(_atMostOnceWrite, token).ConfigureAwait(false);
            var groups = SlotGroups(redisKeys, _logger);
            var slots = await PerSlotAsync(
                groups,
                (Self: this, Keys: redisKeys, Serialized: serialized, Storable: storable, Deadline: deadline, Fence: fence, Scripted: FillsByScript(stored, format), Token: token),
                static (s, group) => s.Self._atMostOnceWrite.ExecuteAsync(
                    static (x, token) => FillSlotOnceAsync(x.Self, x.Keys, x.Serialized, x.Storable, x.Group, x.Deadline, x.Fence, x.Scripted, token),
                    (s.Self, s.Keys, s.Serialized, s.Storable, Group: group, s.Deadline, s.Fence, s.Scripted),
                    null,
                    s.Token),
                null,
                LogRedisCacheException).ConfigureAwait(false);

            var again = ReadFillSlotResults(entries, redisKeys, storable, groups, slots, deadline.At, format, results, ref ok);
            if (again is not null)
            {
                ok &= await ExistingManyAgainAsync(entries, redisKeys, serialized, again, deadline, format, fence, results, token).ConfigureAwait(false);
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
            Array.Clear(results);
            ok = false;
        }
        finally
        {
            foreach (var payload in payloads)
            {
                payload.Dispose();
            }

            NoteWritten(redisKeys);
            operation.Track(ok, entries.Length);
        }

        return results;
    }

    /// <summary>Anchors the winners at the primary. An expired or vanished winner allows one more fill attempt.</summary>
    private async ValueTask<bool> ExistingManyAgainAsync<T, TFormat, TDeadline>(
        KeyValuePair<CacheKey, T?>[] entries,
        RedisKey[] redisKeys,
        RedisValue[] serialized,
        List<int> again,
        TDeadline deadline,
        TFormat format,
        FillFence fence,
        FillResult<T>[] results,
        CancellationToken token)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        var positions = again.ToArray();
        var (values, lives) = await ReadManyAtomicAsync(Pick(redisKeys, positions), token, onMaster: true).ConfigureAwait(false);
        List<(int Index, RedisValue? Expired)>? retries = null;
        for (var k = 0; k < positions.Length; k++)
        {
            var i = positions[k];
            results[i] = ReadAnchoredFillWinner<T, TFormat>(redisKeys[i], values[k], lives[k], format, out var retry, out var expired);
            if (retry)
            {
                (retries ??= []).Add((i, expired));
            }
        }

        if (retries is not null)
        {
            await Task.WhenAll(retries.Select(RetryAsync)).ConfigureAwait(false);
        }

        return Array.TrueForAll(positions, i => results[i].Outcome is not (FillOutcome.Failed or FillOutcome.Unreadable));

        async Task RetryAsync((int Index, RedisValue? Expired) retry)
        {
            var (i, expired) = retry;
            var fill = RetryAnchoredFillAsync<T, TFormat, TDeadline>(entries[i].Key, redisKeys[i], serialized[i], deadline, format, fence, expired, token);
            results[i] = (await SettleAsync(fill.AsTask()).ConfigureAwait(false)).Value;
        }
    }

    private List<int>? ReadFillSlotResults<T, TFormat>(
        KeyValuePair<CacheKey, T?>[] entries,
        RedisKey[] redisKeys,
        bool[] storable,
        int[][] groups,
        FillRaw?[]?[] slots,
        DateTimeOffset deadline,
        TFormat format,
        FillResult<T>[] results,
        ref bool ok)
        where TFormat : struct, IValueFormat
    {
        ok = true;
        List<int>? again = null;
        for (var g = 0; g < groups.Length; g++)
        {
            for (var j = 0; j < groups[g].Length; j++)
            {
                var i = groups[g][j];
                if (!storable[i])
                {
                    continue;
                }

                FrameRead frame = default;
                results[i] = slots[g]?[j] switch
                {
                    { IsLapsed: true } => LapsedFill<T>(entries[i].Key, redisKeys[i]),
                    { IsRemoved: true } => RemovedFill<T>(entries[i].Key, redisKeys[i]),
                    { Added: true } => new FillResult<T>(FillOutcome.Added, default, deadline),
                    { } stored => ExistingEntry<T, TFormat>(redisKeys[i], stored, format, out frame),
                    _ => default,
                };
                if (frame.ReadAgain)
                {
                    (again ??= []).Add(i);
                    continue;
                }

                ok &= results[i].Outcome is not (FillOutcome.Failed or FillOutcome.Unreadable);
            }
        }

        return again;
    }

    private FillResult<T> RemovedFill<T>(CacheKey cacheKey, RedisKey redisKey)
    {
        LogFillSkipped(Logged(cacheKey, redisKey, typeof(T)), "the key was removed while its generator ran");
        return new FillResult<T>(FillOutcome.Removed, default);
    }

    private FillResult<T> LapsedFill<T>(CacheKey cacheKey, RedisKey redisKey)
    {
        LogFillSkipped(Logged(cacheKey, redisKey, typeof(T)), ExpirationPassed);
        return default;
    }
}
