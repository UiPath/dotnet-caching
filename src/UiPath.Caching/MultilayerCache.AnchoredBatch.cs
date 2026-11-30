namespace UiPath.Caching;

/// <summary>The batch get-or-add of a layered cache whose shared tier takes the anchor: twins of the miss path of the batch that carry the anchor of the batch's one deadline, and hand it to the tier at the fill. The twins are the paths of today with the anchor beside the policy.</summary>
internal sealed partial class MultilayerCache
{
    /// <summary>Makes the fresh deadline of a batch rehydrate and writes its groups to the inner tier.</summary>
    private interface IRehydrateWrite
    {
        (DateTimeOffset Expiration, WriteAnchor Anchor) Fresh(MultilayerCache cache, TimeSpan duration, TimeSpan? jitter);

        ValueTask<(bool Written, bool Kept)> SetAsync<T>(MultilayerCache cache, CacheEntryValue<T>[] entries, WriteAnchor anchor, bool innerCacheDisconnected, CachePolicy policy, CancellationToken token);
    }

    /// <summary>How a batch miss stores its generated values in the inner tier.</summary>
    private interface IBatchStore
    {
        ValueTask<Dictionary<string, ICacheEntry<T?>>?> FillAsync<T>(MultilayerCache cache, CacheEntryValue<T>[] entries, Dictionary<string, long> watched, CachePolicy policy, CancellationToken token);
    }

    private ValueTask<KeyValuePair<TState, T?>[]> GetOrAddBatchInternalAnchoredAsync<T, TState, TArg>(
        KeyValuePair<CacheKey, TState>[] entries,
        TArg argument,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        DateTimeOffset expiration,
        WriteAnchor anchor,
        TimeSpan effectiveDuration,
        TimeSpan? rehydrateJitter,
        CachePolicy policy,
        CancellationToken token)
        where TState : notnull =>
        GetOrAddBatchCoreAsync<T, TState, TArg, AnchoredBatchStore>(entries, argument, generator, expiration, effectiveDuration, rehydrateJitter, policy, new AnchoredBatchStore(anchor), token);

    private async ValueTask<Dictionary<string, ICacheEntry<T?>>?> FillBatchAnchoredAsync<T>(CacheEntryValue<T>[] entries, Dictionary<string, long> watched, WriteAnchor anchor, CachePolicy policy, CancellationToken token)
    {
        if (entries.Length == 0)
        {
            return null;
        }

        try
        {
            return await _background.FillAsync(
                entries.Select(static e => e.CacheEntry.CacheKey.Name),
                (Cache: this, Entries: entries, Watched: watched, Anchor: anchor, Policy: policy, Token: token),
                static (s, _) => s.Cache.TryFillEachAnchoredAsync(s.Entries, s.Watched, s.Anchor, s.Policy, s.Token),
                static (s, results, keeper) => s.Cache.KeepFilledBatch(s.Entries, s.Watched, s.Policy, results, keeper),
                token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception ex)
        {
            LogBatchSetError(ex, entries);
            return null;
        }
    }

    private async ValueTask<FillResult<T>[]> TryFillEachAnchoredAsync<T>(CacheEntryValue<T>[] entries, Dictionary<string, long> watched, WriteAnchor anchor, CachePolicy policy, CancellationToken token)
    {
        if (_innerCache is not IFillManyTier || _innerCache is not IAnchoredTier many)
        {
            var fills = new Task<FillResult<T>>[entries.Length];
            for (var i = 0; i < entries.Length; i++)
            {
                fills[i] = TryFillOrReplaceAnchoredAsync(entries[i].CacheEntry, anchor, entries[i].Value, policy, BatchToken(watched, entries[i].CacheEntry.CacheKey.Name)).AsTask();
            }

            return await Task.WhenAll(fills).ConfigureAwait(false);
        }

        var results = new FillResult<T>[entries.Length];
        var open = new List<int>(entries.Length);
        for (var i = 0; i < entries.Length; i++)
        {
            var name = entries[i].CacheEntry.CacheKey.Name;
            // In the key's turn, just before the command, as for a single fill.
            if (LateStillCurrent(entries[i].CacheEntry) && _background.FillIntact(name, BatchToken(watched, name)))
            {
                open.Add(i);
            }
        }

        if (open.Count == 0)
        {
            return results;
        }

        try
        {
            var pairs = open.Select(i => new KeyValuePair<CacheKey, T?>(entries[i].CacheEntry.CacheKey, entries[i].Value)).ToArray();
            // One deadline for the batch, as a batch write has: every entry is built from the same resolved expiration.
            var filled = await many.TryFillManyAsync<T>(pairs, entries[open[0]].CacheEntry.Expiration, anchor, policy, OldestGenerator(entries, watched, open), token).ConfigureAwait(false);
            for (var k = 0; k < open.Count; k++)
            {
                var entry = entries[open[k]];
                results[open[k]] = filled[k].Outcome == FillOutcome.Unreadable
                    ? await HealUnreadableAnchoredAsync(entry.CacheEntry, anchor, entry.Value, policy, BatchToken(watched, entry.CacheEntry.CacheKey.Name)).ConfigureAwait(false)
                    : filled[k];
            }
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogBatchSetError(ex, entries);
        }

        return results;
    }

    /// <summary>Groups the produced pairs by target expiration, the fresh one made by the caller of this method; a null value keeps its original deadline.</summary>
    private Dictionary<DateTimeOffset, List<(CacheEntryValue<T> Entry, CacheKey CallerKey)>> GroupRehydratedAt<T, TState>(
        KeyValuePair<TState, T?>[]? produced,
        TState[] rehydrateStates,
        Dictionary<TState, RehydrateTarget> byState,
        DateTimeOffset freshExpiration)
        where TState : notnull
    {
        var requested = new HashSet<TState>(rehydrateStates);
        var seen = new HashSet<TState>(rehydrateStates.Length);
        var groups = new Dictionary<DateTimeOffset, List<(CacheEntryValue<T> Entry, CacheKey CallerKey)>>();
        foreach (var pair in produced ?? [])
        {
            if (!requested.Contains(pair.Key) || !seen.Add(pair.Key))
            {
                continue;
            }
            if (pair.Value is null && !_multiLayerCacheOptions.CacheNullValues)
            {
                continue;
            }
            var (options, originalExpiration, callerKey) = byState[pair.Key];
            var target = pair.Value is null ? originalExpiration : freshExpiration;
            options.Expiration = target;
            if (!groups.TryGetValue(target, out var group))
            {
                group = [];
                groups[target] = group;
            }
            group.Add((new CacheEntryValue<T>(options, pair.Value), callerKey));
        }
        return groups;
    }

    /// <summary>Today's rehydrate write: the fresh deadline on the cache's clock, no anchor.</summary>
    private readonly struct PlainRehydrate : IRehydrateWrite
    {
        public (DateTimeOffset Expiration, WriteAnchor Anchor) Fresh(MultilayerCache cache, TimeSpan duration, TimeSpan? jitter) =>
            (cache._clock.ToDateTimeOffset(ApplyJitter(duration, jitter)), default);

        public ValueTask<(bool Written, bool Kept)> SetAsync<T>(MultilayerCache cache, CacheEntryValue<T>[] entries, WriteAnchor anchor, bool innerCacheDisconnected, CachePolicy policy, CancellationToken token) =>
            cache.SetInnerAsync<T>(entries, innerCacheDisconnected, policy, keepRefused: false, token);
    }

    /// <summary>The rehydrate write of a tier that takes the anchor: the fresh deadline takes its anchor where it is made, after the generator.</summary>
    private readonly struct AnchoredRehydrate : IRehydrateWrite
    {
        public (DateTimeOffset Expiration, WriteAnchor Anchor) Fresh(MultilayerCache cache, TimeSpan duration, TimeSpan? jitter) =>
            cache.JitteredAnchored(duration, jitter);

        public ValueTask<(bool Written, bool Kept)> SetAsync<T>(MultilayerCache cache, CacheEntryValue<T>[] entries, WriteAnchor anchor, bool innerCacheDisconnected, CachePolicy policy, CancellationToken token) =>
            cache.SetInnerCoreAsync(entries, innerCacheDisconnected, policy, keepRefused: false, new AnchoredInnerCall(anchor), token);
    }

    /// <summary>Today's fill of a batch miss.</summary>
    private readonly struct PlainBatchStore : IBatchStore
    {
        public ValueTask<Dictionary<string, ICacheEntry<T?>>?> FillAsync<T>(MultilayerCache cache, CacheEntryValue<T>[] entries, Dictionary<string, long> watched, CachePolicy policy, CancellationToken token) =>
            cache.FillBatchAsync(entries, watched, policy, token);
    }

    /// <summary>The fill of a batch miss that hands the anchor of the batch's one deadline to the tier.</summary>
    private readonly struct AnchoredBatchStore(WriteAnchor anchor) : IBatchStore
    {
        public ValueTask<Dictionary<string, ICacheEntry<T?>>?> FillAsync<T>(MultilayerCache cache, CacheEntryValue<T>[] entries, Dictionary<string, long> watched, CachePolicy policy, CancellationToken token) =>
            cache.FillBatchAnchoredAsync(entries, watched, anchor, policy, token);
    }
}
