using System.Buffers;

namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    [SuppressMessage("Major Code Smell", "S3267:Loops should be simplified with LINQ expressions", Justification = "A closure per call on the batch hit path.")]
    internal static bool HasRepeatedState<TState>(KeyValuePair<CacheKey, TState>[] entries)
        where TState : notnull
    {
        if (entries.Length <= 16)
        {
            for (var i = 1; i < entries.Length; i++)
            {
                for (var j = 0; j < i; j++)
                {
                    if (EqualityComparer<TState>.Default.Equals(entries[i].Value, entries[j].Value))
                    {
                        return true;
                    }
                }
            }

            return false;
        }

        return HasRepeatedStatePooled(entries);
    }

    // A closure-form batch passes its generator as the argument with DirectBatch.Invoke, and gets it back unwrapped.
    private static Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> BindBatch<T, TState, TArg>(TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator)
        where TState : notnull =>
        argument is Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> direct && ReferenceEquals(generator, DirectBatch<T, TState>.Invoke)
            ? direct
            : StatefulCacheExtensions.BindBatch(argument, generator);

    /// <summary>Stops every join counting as a waiter, so a shared run no caller still wants is cancelled, and observes the failure of one nobody awaits.</summary>
    private static void WithdrawAll<T>(List<BatchJoin<T>> joined)
    {
        foreach (var join in joined)
        {
            join.Join.Withdraw();
            join.Run.Forget();
        }
    }

    private static void EndOwned(List<BatchRun> owned, Exception failure)
    {
        foreach (var run in owned)
        {
            run.Run.Fail(failure);
        }
    }

    /// <summary>A joined run's entry; a batch call does not opt in to fail-safe, so a value it served is replaced by what the run would have answered without it.</summary>
    private static async Task<ICacheEntry<T?>> AsEntryAsync<T>(Task<object?> run, CancellationToken token)
    {
        var shared = await run.ConfigureAwait(false);
        return (ICacheEntry<T?>)(shared is IStaleEntry stale ? await stale.GeneratedAsync(token).ConfigureAwait(false) : shared)!;
    }

    /// <summary>Restricts the generator's output to what we asked for; the first value wins per state.</summary>
    private static Dictionary<TState, T?> SelectRequestedProduced<T, TState>(
        KeyValuePair<TState, T?>[]? produced,
        TState[] requestStates)
        where TState : notnull
    {
        var producedByState = new Dictionary<TState, T?>(requestStates.Length);
        var requested = new HashSet<TState>(requestStates);
        foreach (var pair in (produced ?? []).Where(pair => requested.Contains(pair.Key)))
        {
            _ = producedByState.TryAdd(pair.Key, pair.Value);
        }
        return producedByState;
    }

    private static KeyValuePair<TState, T?>[] Project<T, TState>(TState[] states, int[] keyIndexOfState, T?[] values)
        where TState : notnull
    {
        var results = new KeyValuePair<TState, T?>[states.Length];
        for (var i = 0; i < states.Length; i++)
        {
            results[i] = new KeyValuePair<TState, T?>(states[i], values[keyIndexOfState[i]]);
        }
        return results;
    }

    /// <summary>The probe slots the inner tier did not answer with a value.</summary>
    private static List<int> StillMissing<T>(KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe)
    {
        var stillMissing = new List<int>();
        for (var i = 0; i < probe.Length; i++)
        {
            if (!probe[i].Value.Found)
            {
                stillMissing.Add(i);
            }
        }
        return stillMissing;
    }

    /// <summary>The write set in two: the entries to write to the inner tier, and those whose miss it could not confirm (<see cref="IUnconfirmedMiss"/>), which are kept locally only.</summary>
    [SuppressMessage("Major Code Smell", "S3267:Loops should be simplified with LINQ expressions", Justification = "A closure per call on the batch miss path.")]
    private static (CacheEntryValue<T>[] Fill, CacheEntryValue<T>[] Keep) SplitUnconfirmed<T>(
        List<CacheEntryValue<T>> toStore,
        CacheEntryOptions[] missOptions,
        KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe,
        List<int> stillMissing)
    {
        HashSet<string>? unconfirmed = null;
        foreach (var index in stillMissing)
        {
            if (probe[index].Value is IUnconfirmedMiss)
            {
                (unconfirmed ??= [with(StringComparer.Ordinal)]).Add(missOptions[index].CacheKey.Name);
            }
        }

        if (unconfirmed is null)
        {
            return ([.. toStore], []);
        }

        var fill = new List<CacheEntryValue<T>>(toStore.Count);
        var keep = new List<CacheEntryValue<T>>(unconfirmed.Count);
        foreach (var entry in toStore)
        {
            (unconfirmed.Contains(entry.CacheEntry.CacheKey.Name) ? keep : fill).Add(entry);
        }

        return (fill.ToArray(), keep.ToArray());
    }

    private static bool HasRepeatedStatePooled<TState>(KeyValuePair<CacheKey, TState>[] entries)
        where TState : notnull
    {
        var pool = ArrayPool<(int Entry, uint Hash)>.Shared;
        var slots = pool.Rent((int)Math.Min(2L * entries.Length, Array.MaxLength));
        try
        {
            slots.AsSpan().Clear();
            var comparer = EqualityComparer<TState>.Default;
            for (var i = 0; i < entries.Length; i++)
            {
                var state = entries[i].Value;
                var hash = state is null ? 0u : unchecked((uint)comparer.GetHashCode(state));
                var slot = (int)((hash ^ (hash >> 16)) % (uint)slots.Length);
                while (slots[slot] is var prior && prior.Entry != 0)
                {
                    if (prior.Hash == hash && comparer.Equals(entries[prior.Entry - 1].Value, state))
                    {
                        return true;
                    }

                    if (++slot == slots.Length)
                    {
                        slot = 0;
                    }
                }

                // Zero marks an empty slot. The state stays in entries, so the pool holds no references to it.
                slots[slot] = (i + 1, hash);
            }

            return false;
        }
        finally
        {
            pool.Return(slots);
        }
    }

    private ValueTask<KeyValuePair<TState, T?>[]> GetOrAddBatchInternalAsync<T, TState, TArg>(
        KeyValuePair<CacheKey, TState>[] entries,
        TArg argument,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        DateTimeOffset? expiration,
        TimeSpan effectiveDuration,
        TimeSpan? rehydrateJitter,
        CachePolicy policy,
        CancellationToken token)
        where TState : notnull =>
        GetOrAddBatchCoreAsync<T, TState, TArg, PlainInnerWriter>(entries, argument, generator, expiration, effectiveDuration, rehydrateJitter, policy, default, token);

    /// <summary>The batch get-or-add; <paramref name="store"/> is how the generated values reach the inner tier: today's fill, or the anchored fill.</summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2436:Types and methods should not have too many generic parameters", Justification = "A struct store keeps the fill free of virtual calls and boxing, and the argument type keeps the caller's state unboxed.")]
    private async ValueTask<KeyValuePair<TState, T?>[]> GetOrAddBatchCoreAsync<T, TState, TArg, TInner>(
        KeyValuePair<CacheKey, TState>[] entries,
        TArg argument,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        DateTimeOffset? expiration,
        TimeSpan effectiveDuration,
        TimeSpan? rehydrateJitter,
        CachePolicy policy,
        TInner store,
        CancellationToken token)
        where TState : notnull
        where TInner : struct, IInnerWriter
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ArgumentNullException.ThrowIfNull(entries);

        if (TryGetAllLocal<T, TState>(entries, policy, token, out var local))
        {
            return local;
        }

        var (states, keyIndexOfState, callerKeys, options, firstStateOfKey) = DistinctEntries<T, TState>(entries, expiration, token);
        if (states.Length == 0)
        {
            return [];
        }

        var seen = _localMemorySetter.Writes;
        var probe = await GetCacheEntriesInnerAsync<T>(options, policy, token).ConfigureAwait(false);

        var (values, missIndices, missOptions, missStates, missProbe) = SplitBatch(probe, states, callerKeys, options, firstStateOfKey, argument, generator, policy, effectiveDuration, rehydrateJitter);
        if (missIndices.Count == 0)
        {
            return Project(states, keyIndexOfState, values);
        }

        var bound = BindBatch(argument, generator);
        var resolved = SharesRuns(policy.Lock)
            ? await RunBatchSharedAsync(missOptions, missStates, missProbe, bound, policy, seen, store, default, token).ConfigureAwait(false)
            : await RunBatchGuardedAsync(missOptions, missStates, missProbe, bound, policy, store, token).ConfigureAwait(false);

        for (var i = 0; i < missIndices.Count; i++)
        {
            values[missIndices[i]] = resolved[i].Value.Value;
        }

        return Project(states, keyIndexOfState, values);
    }

    /// <summary>One batch generator for the keys given, under the distributed lock over them when one is enabled: the lock is taken, the keys read again in both tiers, and the generator run for those still missing.</summary>
    private async ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> RunBatchGuardedAsync<T, TState, TInner>(
        CacheEntryOptions[] options,
        TState[] states,
        KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe,
        Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        CachePolicy policy,
        TInner store,
        CancellationToken token)
        where TState : notnull
        where TInner : struct, IInnerWriter
    {
        if (!DistributedLockOn(policy.Lock))
        {
            return await RunBatchGeneratorAndStoreAsync(options, states, probe, generator, policy, store, token).ConfigureAwait(false);
        }

        await using var lease = await AcquireDistributedLockAsync(CompositeCacheKey.For(Array.ConvertAll(options, o => o.CacheKey)), policy.Lock, token).ConfigureAwait(false);
        var latest = await GetCacheEntriesInnerAsync<T>(options, policy, token).ConfigureAwait(false);
        return await RunBatchGeneratorAndStoreAsync(options, states, latest, generator, policy, store, token).ConfigureAwait(false);
    }

    /// <summary>Joins the keys whose generator run is in flight, a single-key run or another batch, and runs one batch generator for the rest, which others in turn can join.</summary>
    private async ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> RunBatchSharedAsync<T, TState, TInner>(
        CacheEntryOptions[] missOptions,
        TState[] missStates,
        KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe,
        Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        CachePolicy policy,
        long seen,
        TInner store,
        CancelledLoadRetry retry,
        CancellationToken token)
        where TState : notnull
        where TInner : struct, IInnerWriter
    {
        var result = (KeyValuePair<CacheKey, ICacheEntry<T?>>[])probe.Clone();
        var owned = new List<BatchRun>();
        var joined = new List<BatchJoin<T>>();
        try
        {
            ReserveBatchKeys(missOptions, probe, owned, joined, token);
            if (owned.Count > 0)
            {
                await RunOwnedAsync(owned, missOptions, missStates, probe, generator, policy, seen, result, store, token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            EndOwned(owned, new InFlightAbandonedException());
            WithdrawAll(joined);
            throw;
        }
        catch (Exception ex)
        {
            EndOwned(owned, ex);
            WithdrawAll(joined);
            throw;
        }

        var (again, cancelled) = await AwaitJoinedAsync(joined, missOptions, result, retry, token).ConfigureAwait(false);
        if (again.Count > 0)
        {
            // One try for the call, however many of its keys were cancelled in this round.
            await RetryJoinedAsync(again, missOptions, missStates, generator, policy, result, store, cancelled ? retry.Next() : retry, token).ConfigureAwait(false);
        }

        return result;
    }

    /// <summary>Waits for the runs this call joined; the indexes whose run was given up, or ended cancelled and <paramref name="retry"/> allows another, come back for another try, with whether a cancelled one is among them.</summary>
    private async ValueTask<(List<int> Again, bool Cancelled)> AwaitJoinedAsync<T>(List<BatchJoin<T>> joined, CacheEntryOptions[] missOptions, KeyValuePair<CacheKey, ICacheEntry<T?>>[] result, CancelledLoadRetry retry, CancellationToken token)
    {
        var again = new List<int>();
        var cancelled = false;
        try
        {
            foreach (var (index, _, run) in joined)
            {
                try
                {
                    result[index] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(missOptions[index].CacheKey, await run.ConfigureAwait(false));
                }
                catch (InFlightAbandonedException)
                {
                    again.Add(index);
                }
                catch (Exception ex) when (!Disposed && retry.Allows(ex, token))
                {
                    again.Add(index);
                    cancelled = true;
                }
            }
        }
        catch (Exception)
        {
            WithdrawAll(joined);
            throw;
        }

        return (again, cancelled);
    }

    private void ReserveBatchKeys<T>(CacheEntryOptions[] missOptions, KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe, List<BatchRun> owned, List<BatchJoin<T>> joined, CancellationToken token)
    {
        // Under one gate, so two batches over the same keys cannot each take some of them: the first takes every free key, the next joins them all. Nothing in it waits.
        lock (_batchReserveGate)
        {
            for (var i = 0; i < missOptions.Length; i++)
            {
                if (!probe[i].Value.Found)
                {
                    ReserveOrJoin(i, new InFlightKey(missOptions[i].CacheKey.Name, typeof(T), null, null), owned, joined, token);
                }
            }
        }
    }

    /// <summary>Runs one batch generator for the keys this call took, and ends each reservation with its entry.</summary>
    private async ValueTask RunOwnedAsync<T, TState, TInner>(
        List<BatchRun> owned,
        CacheEntryOptions[] missOptions,
        TState[] missStates,
        KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe,
        Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        CachePolicy policy,
        long seen,
        KeyValuePair<CacheKey, ICacheEntry<T?>>[] result,
        TInner store,
        CancellationToken token)
        where TState : notnull
        where TInner : struct, IInnerWriter
    {
        // A write in this process since the caller probed may have left values in the local tier, which a run writes before it leaves the table.
        var rewritten = _localMemorySetter.Writes != seen;

        // Every key is ours, none joined, so the arrays already are the owned set and need no copy.
        var all = owned.Count == missOptions.Length;
        var ownedOptions = all ? missOptions : [.. owned.Select(o => missOptions[o.Index])];
        var ownedStates = all ? missStates : [.. owned.Select(o => missStates[o.Index])];
        var current = all && !rewritten
            ? probe
            : [.. owned.Select(o => rewritten && TryGetLocalEntry<T>(missOptions[o.Index], out var local) ? new KeyValuePair<CacheKey, ICacheEntry<T?>>(missOptions[o.Index].CacheKey, local) : probe[o.Index])];
        var produced = await RunBatchGuardedAsync(ownedOptions, ownedStates, current, generator, policy, store, token).ConfigureAwait(false);
        for (var i = 0; i < owned.Count; i++)
        {
            result[owned[i].Index] = produced[i];
            owned[i].Run.Complete(produced[i].Value);
        }
    }

    private async ValueTask RetryJoinedAsync<T, TState, TInner>(
        List<int> again,
        CacheEntryOptions[] missOptions,
        TState[] missStates,
        Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        CachePolicy policy,
        KeyValuePair<CacheKey, ICacheEntry<T?>>[] result,
        TInner store,
        CancelledLoadRetry retry,
        CancellationToken token)
        where TState : notnull
        where TInner : struct, IInnerWriter
    {
        var retryOptions = again.Select(i => missOptions[i]).ToArray();
        var freshSeen = _localMemorySetter.Writes;
        var fresh = await GetCacheEntriesInnerAsync<T>(retryOptions, policy, token).ConfigureAwait(false);
        var resolved = await RunBatchSharedAsync(retryOptions, [.. again.Select(i => missStates[i])], fresh, generator, policy, freshSeen, store, retry, token).ConfigureAwait(false);
        for (var i = 0; i < again.Count; i++)
        {
            result[again[i]] = resolved[i];
        }
    }

    private void ReserveOrJoin<T>(int index, InFlightKey key, List<BatchRun> owned, List<BatchJoin<T>> joined, CancellationToken token)
    {
        while (true)
        {
            token.ThrowIfCancellationRequested();
            if (_generations.TryReserve(key, out var reservation))
            {
                owned.Add(new BatchRun(index, reservation));
                return;
            }

            if (_generations.TryJoin(key, token, out var shared))
            {
                joined.Add(new BatchJoin<T>(index, shared, AsEntryAsync<T>(shared.Result, token)));
                return;
            }

            // The run ended between the two, so the key is free again.
        }
    }

    private async ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> RunBatchGeneratorAndStoreAsync<T, TState, TInner>(
        CacheEntryOptions[] missOptions,
        TState[] missStates,
        KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe,
        Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        CachePolicy policy,
        TInner store,
        CancellationToken token)
        where TState : notnull
        where TInner : struct, IInnerWriter
    {
        var stillMissing = StillMissing(probe);
        if (stillMissing.Count == 0)
        {
            return probe;
        }

        var (requestStates, mappedKeys) = MapStillMissing<T, TState>(missOptions, missStates, stillMissing);

        // Names the batch in the timeout event only, so it is hashed only when a timeout is set.
        var telemetryKey = policy.FactoryTimeout is { } timeout && timeout > TimeSpan.Zero ? CompositeCacheKey.For(mappedKeys) : default;

        var watched = BeginBatchFill(missOptions, stillMissing);
        try
        {
            var produced = await InvokeFactoryAsync(telemetryKey, ct => generator(requestStates, ct), policy.FactoryTimeout, token).ConfigureAwait(false);
            var producedByState = SelectRequestedProduced(produced, requestStates);

            var toStore = SelectEntriesToStore<T, TState>(missOptions, missStates, stillMissing, producedByState);
            Dictionary<string, ICacheEntry<T?>>? adopted = null;
            if (toStore.Count > 0)
            {
                var innerCacheDisconnected = GetInnerCacheDisconnected();
                if (!_sharedInner)
                {
                    KeepBatch(toStore, watched, innerCacheDisconnected, policy);
                }
                else if (innerCacheDisconnected)
                {
                    await InternalSetAsync<T>([.. toStore], innerCacheDisconnected, policy, keepRefused: true, token).ConfigureAwait(false);
                }
                else
                {
                    // A key whose read the inner tier could not confirm is kept locally only, as while it is disconnected; the others are written.
                    var (fill, keep) = SplitUnconfirmed(toStore, missOptions, probe, stillMissing);
                    keep = KeepIntact(keep, watched);
                    if (keep.Length > 0)
                    {
                        await InternalSetAsync<T>(keep, innerCacheDisconnected: true, policy, keepRefused: true, token).ConfigureAwait(false);
                    }

                    if (fill.Length > 0)
                    {
                        adopted = await store.FillBatchAsync(this, fill, watched, policy, token).ConfigureAwait(false);
                    }
                }
            }

            return BuildBatchEntries<T, TState>(missOptions, missStates, probe, producedByState, adopted);
        }
        finally
        {
            EndBatchFill(watched);
        }
    }

    /// <summary>The generator's request and the keys it covers, one per still-missing slot; logs the misses.</summary>
    private (TState[] RequestStates, CacheKey[] MappedKeys) MapStillMissing<T, TState>(
        CacheEntryOptions[] missOptions,
        TState[] missStates,
        List<int> stillMissing)
    {
        var requestStates = new TState[stillMissing.Count];
        var mappedKeys = new CacheKey[stillMissing.Count];
        // Log-only, so it is not built for a disabled level.
        var missedOptions = _logger.IsEnabled(LogLevel.Debug) ? new CacheEntryOptions[stillMissing.Count] : null;
        for (var i = 0; i < stillMissing.Count; i++)
        {
            requestStates[i] = missStates[stillMissing[i]];
            mappedKeys[i] = missOptions[stillMissing[i]].CacheKey;
            missedOptions?[i] = missOptions[stillMissing[i]];
        }

        if (missedOptions is not null)
        {
            LogBatchCacheMissed(Logged(missedOptions, typeof(T)), stillMissing.Count);
        }
        return (requestStates, mappedKeys);
    }

    /// <summary>The entries to keep locally, less those whose key was written or removed while the generator ran: they may be older than what that left.</summary>
    private CacheEntryValue<T>[] KeepIntact<T>(CacheEntryValue<T>[] keep, Dictionary<string, long> watched)
    {
        if (keep.Length == 0)
        {
            return keep;
        }

        var intact = new List<CacheEntryValue<T>>(keep.Length);
        foreach (var entry in keep)
        {
            var name = entry.CacheEntry.CacheKey.Name;
            if (_background.FillIntact(name, BatchToken(watched, name)))
            {
                intact.Add(entry);
            }
            else
            {
                _background.FillSuperseded();
            }
        }

        return intact.Count == keep.Length ? keep : [.. intact];
    }

    /// <summary>Keeps the generated entries in a cache without a shared tier and takes out of <paramref name="entries"/> those whose key changed while the generator ran; false when one that should be kept was not.</summary>
    private bool KeepBatch<T>(List<CacheEntryValue<T>> entries, Dictionary<string, long> watched, bool disconnected, CachePolicy policy)
    {
        var all = true;
        entries.RemoveAll(entry =>
        {
            var kept = Layered<T>().KeepGenerated(entry.CacheEntry, entry.Value, disconnected, policy, BatchToken(watched, entry.CacheEntry.CacheKey.Name));
            all &= kept != false;
            return kept is null;
        });
        return all;
    }

    /// <summary>The write set: the answered still-missing slots, minus the nulls this cache does not store.</summary>
    private List<CacheEntryValue<T>> SelectEntriesToStore<T, TState>(
        CacheEntryOptions[] missOptions,
        TState[] missStates,
        List<int> stillMissing,
        Dictionary<TState, T?> producedByState)
        where TState : notnull
    {
        var toStore = new List<CacheEntryValue<T>>(producedByState.Count);
        foreach (var index in stillMissing)
        {
            // A key the generator answered with nothing this cache stores: that answer is newer than its fail-safe value.
            if (!producedByState.TryGetValue(missStates[index], out var value) || (value is null && !_multiLayerCacheOptions.CacheNullValues))
            {
                DropKeptUnlessLive(missOptions[index].CacheKey.Name);
                continue;
            }
            toStore.Add(new CacheEntryValue<T>(missOptions[index], value));
        }
        return toStore;
    }

    /// <summary>One entry per miss-set slot: the post-lock hit if there was one, otherwise the generated value.</summary>
    private KeyValuePair<CacheKey, ICacheEntry<T?>>[] BuildBatchEntries<T, TState>(
        CacheEntryOptions[] missOptions,
        TState[] missStates,
        KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe,
        Dictionary<TState, T?> producedByState,
        Dictionary<string, ICacheEntry<T?>>? adopted = null)
        where TState : notnull
    {
        var results = new KeyValuePair<CacheKey, ICacheEntry<T?>>[missOptions.Length];
        for (var i = 0; i < missOptions.Length; i++)
        {
            if (probe[i].Value.Found)
            {
                results[i] = probe[i];
                continue;
            }

            // A peer stored the key first: its value is the answer, not the one this call generated.
            if (adopted is not null && adopted.TryGetValue(missOptions[i].CacheKey.Name, out var stored))
            {
                results[i] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(missOptions[i].CacheKey, stored);
                continue;
            }

            var wasProduced = producedByState.TryGetValue(missStates[i], out var value);
            results[i] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(
                missOptions[i].CacheKey,
                _cacheEntryFactory.Create<T?>(value, wasProduced ? missOptions[i].Expiration : DateTimeOffset.MinValue));
        }
        return results;
    }

    /// <summary>A batch whose keys are all local hits, answered as the full path would without building its options, lists and lookups; a miss, a rehydrating policy or a repeated state takes the full path.</summary>
    private bool TryGetAllLocal<T, TState>(KeyValuePair<CacheKey, TState>[] entries, CachePolicy policy, CancellationToken token, [NotNullWhen(true)] out KeyValuePair<TState, T?>[]? results)
        where TState : notnull
    {
        results = null;
        if (entries.Length == 0 || token.IsCancellationRequested || (policy.RehydrateEnabled == true && policy.Rehydrate is not null))
        {
            return false;
        }

        // The first key probed before the array is allocated, so a cold batch discards nothing.
        if (ProbeLocal<T>(entries[0].Key, token, out var first) != LocalProbe.Hit || !first!.Found)
        {
            return false;
        }

        var found = new KeyValuePair<TState, T?>[entries.Length];
        found[0] = new KeyValuePair<TState, T?>(entries[0].Value, first.Value);
        for (var i = 1; i < entries.Length; i++)
        {
            if (ProbeLocal<T>(entries[i].Key, token, out var entry) != LocalProbe.Hit || !entry!.Found)
            {
                return false;
            }

            found[i] = new KeyValuePair<TState, T?>(entries[i].Value, entry.Value);
        }

        if (HasRepeatedState(entries))
        {
            return false;
        }

        results = found;
        return true;
    }

    /// <summary>The hits of a batch probe, with the rehydration they may start, and the misses to generate, in key order; shared by the batch and its anchored twin.</summary>
    private (T?[] Values, List<int> MissIndices, CacheEntryOptions[] MissOptions, TState[] MissStates, KeyValuePair<CacheKey, ICacheEntry<T?>>[] MissProbe) SplitBatch<T, TState, TArg>(
        KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe,
        TState[] states,
        CacheKey[] callerKeys,
        CacheEntryOptions[] options,
        int[] firstStateOfKey,
        TArg argument,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        CachePolicy policy,
        TimeSpan effectiveDuration,
        TimeSpan? rehydrateJitter)
        where TState : notnull
    {
        var values = new T?[options.Length];
        var missIndices = new List<int>();
        var hits = new List<(CacheKey CallerKey, TState State, CacheEntryOptions Options, DateTimeOffset Expiration, T? Value)>();
        for (var i = 0; i < probe.Length; i++)
        {
            var entry = probe[i].Value;
            if (entry.Found)
            {
                values[i] = entry.Value;
                hits.Add((callerKeys[i], states[firstStateOfKey[i]], options[i], entry.Expiration, entry.Value));
                continue;
            }
            missIndices.Add(i);
        }

        if (hits.Count > 0 && policy.RehydrateEnabled == true && policy.Rehydrate is not null)
        {
            TryRehydrateBatch(hits, BindBatch(argument, generator), policy, effectiveDuration, rehydrateJitter);
        }

        var missOptions = new CacheEntryOptions[missIndices.Count];
        var missStates = new TState[missIndices.Count];
        var missProbe = new KeyValuePair<CacheKey, ICacheEntry<T?>>[missIndices.Count];
        for (var i = 0; i < missIndices.Count; i++)
        {
            var index = missIndices[i];
            missOptions[i] = options[index];
            missStates[i] = states[firstStateOfKey[index]];
            missProbe[i] = probe[index];
        }

        return (values, missIndices, missOptions, missStates, missProbe);
    }

    /// <summary>Splits entries into state space and mapped-key space, both in first-occurrence order.</summary>
    private (TState[] States, int[] KeyIndexOfState, CacheKey[] CallerKeys, CacheEntryOptions[] Options, int[] FirstStateOfKey) DistinctEntries<T, TState>(
        KeyValuePair<CacheKey, TState>[] entries,
        DateTimeOffset? expiration,
        CancellationToken token)
        where TState : notnull
    {
        var states = new List<TState>(entries.Length);
        var keyIndexOfState = new List<int>(entries.Length);
        var callerKeys = new List<CacheKey>(entries.Length);
        var options = new List<CacheEntryOptions>(entries.Length);
        var firstStateOfKey = new List<int>(entries.Length);
        var seenStates = new HashSet<TState>(entries.Length);
        var keySlot = new Dictionary<CacheKey, int>(entries.Length);

        foreach (var entry in entries)
        {
            if (!seenStates.Add(entry.Value))
            {
                continue;
            }
            var entryOptions = _entryBuilder.BuildEntryOptions<T>(entry.Key, expiration, token);
            if (!keySlot.TryGetValue(entryOptions.CacheKey, out var slot))
            {
                slot = options.Count;
                options.Add(entryOptions);
                callerKeys.Add(entry.Key);
                keySlot[entryOptions.CacheKey] = slot;
                firstStateOfKey.Add(states.Count);
            }
            states.Add(entry.Value);
            keyIndexOfState.Add(slot);
        }

        return (states.ToArray(), keyIndexOfState.ToArray(), callerKeys.ToArray(), options.ToArray(), firstStateOfKey.ToArray());
    }
}
