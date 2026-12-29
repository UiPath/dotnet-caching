namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    private static long BatchToken(Dictionary<string, long> watched, string name) =>
        watched.TryGetValue(name, out var token) ? token : BackgroundWrites.Untracked;

    /// <summary>Listens for peers' writes of the key and watches it for changes until <see cref="EndFill(string, in GenerationScope)"/>.</summary>
    private GenerationScope BeginFill(CacheEntryOptions options, GenerationScope scope, bool localOnly, bool independentTiming = false)
    {
        if (localOnly || !_sharedInner)
        {
            return scope with { Fill = BeginOnlyTierFill(options.CacheKey.Name, options.TopicKey) };
        }

        // After a read the inner tier could not confirm, nothing is written to it, but the value kept locally must still yield to a write or removal made meanwhile.
        MarkInnerRead(options.CacheKey.Name, options.TopicKey);
        var fill = _background.BeginFill(options.CacheKey.Name, _fencedInner, independentTiming, options.TopicKey);
        return scope with { Fill = scope.InnerUnconfirmed ? FillTokens.MarkUnconfirmed(fill) : fill };
    }

    private void EndFill(string name, in GenerationScope scope) => EndFill(name, scope.Fill);

    private void EndFill(string name, long fill)
    {
        if (FillTokens.WatchOf(fill) != BackgroundWrites.Untracked)
        {
            _background.EndFill(name, fill);
        }
    }

    /// <summary>Writes the generated value only if the key is absent, and answers with the stored value when it was not.</summary>
    private async ValueTask<Filled<T>> FillInnerAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, ICacheEntry<T?> entry, long fill)
    {
        try
        {
            return await _background.FillAsync(
                options.CacheKey.Name,
                new FillArgs<T>(this, options, value, policy, entry, fill),
                static (s, _) => s.Cache.TryFillOrReplaceAsync(s.Options, s.Value, s.Policy, s.Fill),
                static (s, filled, keeper) => s.Cache.KeepFilled(s, filled, keeper),
                options.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (options.Token.IsCancellationRequested)
        {
            return default;
        }
        catch (Exception ex)
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return default;
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<FillResult<T>> TryFillOrReplaceAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, long fill = BackgroundWrites.Untracked)
    {
        var sent = false;
        FillResult<T> filled = default;
        try
        {
            // A late fail-safe value checks in the key's turn that nothing removed or replaced the key since its generator started.
            if (!LateStillCurrent(options))
            {
                return default;
            }

            // Just before the command: a write or removal since the generator started leaves the key to it, and the keep that follows counts the refusal.
            if (!_background.FillIntact(options.CacheKey.Name, fill))
            {
                return default;
            }

            sent = true;
            filled = await TryInnerFillAsync(options, value, policy, fill).ConfigureAwait(false);
            if (filled.Outcome == FillOutcome.Unreadable)
            {
                filled = await HealUnreadableAsync(options, value, policy, fill).ConfigureAwait(false);
            }

            return filled;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && options.Token.IsCancellationRequested))
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return default;
        }
        finally
        {
            if (sent)
            {
                FillStored(options, filled, fill);
            }
        }
    }

    /// <summary>A stored value no serializer reads is replaced only while it is the bytes read, so a peer's write or removal since stands; a tier that cannot compare leaves it.</summary>
    private async ValueTask<FillResult<T>> HealUnreadableAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, long fill, WriteAnchor? anchor = null)
    {
        if (_innerCache is not IStampedTier tier)
        {
            return default;
        }

        var (snapshot, stamp) = await tier.ReadStampedAsync<T>(options.CacheKey, policy, options.Token).ConfigureAwait(false);
        switch (snapshot.Outcome)
        {
            case SnapshotOutcome.Found:
                return new FillResult<T>(FillOutcome.Existed, snapshot.Entry!.Value, snapshot.Entry.Expiration);
            case SnapshotOutcome.Unreadable or SnapshotOutcome.Absent when _background.FillIntact(options.CacheKey.Name, fill):
                var written = await WriteInnerStampedAsync(options, value, policy, stamp, anchor).ConfigureAwait(false);
                if (written == StampedWrite.Won)
                {
                    return new FillResult<T>(FillOutcome.Added, default);
                }

                // Changed again since the read: the key is the winner's, or gone.
                return written == StampedWrite.Lost ? await AfterLostHealAsync(options, value, policy, fill, anchor).ConfigureAwait(false) : default;
            default:
                return default;
        }
    }

    private async ValueTask<FillResult<T>> AfterLostHealAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, long fill, WriteAnchor? anchor)
    {
        // A removal that arrived while the compare was in flight leaves the key to it.
        if (!_background.FillIntact(options.CacheKey.Name, fill))
        {
            return default;
        }

        var filled = await TryInnerFillAsync(options, value, policy, fill, anchor).ConfigureAwait(false);
        return filled.Outcome == FillOutcome.Unreadable ? default : filled;
    }

    /// <summary>The inner fill, told how long the key's generator has run when the inner tier leaves tombstones.</summary>
    private ValueTask<FillResult<T>> TryInnerFillAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, long fill, WriteAnchor? anchor = null)
    {
        var elapsed = _fencedInner ? _background.FillElapsed(options.CacheKey.Name, fill) ?? LateGeneratorElapsed() : null;
        if (options.Metadata is EntryValidators validators && _innerCache is IValidatorWriteTier validated)
        {
            return validated.TryFillAsync<T>(options.CacheKey, value, options.Expiration, anchor.GetValueOrDefault(), validators, elapsed, policy, options.Token);
        }

        if (anchor is { } held)
        {
            return elapsed is { } anchoredAge
                ? ((IAnchoredTier)_innerCache).TryFillAfterAsync<T>(options.CacheKey, value, options.Expiration, held, anchoredAge, policy, options.Token)
                : ((IAnchoredTier)_innerCache).TryFillAsync<T>(options.CacheKey, value, options.Expiration, held, policy, options.Token);
        }

        return elapsed is { } age
            ? ((IFillTier)_innerCache).TryFillAfterAsync<T>(options.CacheKey, value, options.Expiration, age, policy, options.Token)
            : _innerCache.TryFillAsync<T>(options.CacheKey, value, options.Expiration, policy, options.Token);
    }

    private Filled<T> KeepFilled<T>(FillArgs<T> s, FillResult<T> filled, BackgroundWrites.Keeper keeper)
    {
        switch (filled.Outcome)
        {
            case FillOutcome.Added:
                KeepIfIntact(keeper, s, s.Options, s.Value, s.Entry, ConnectedLifetime(s.Policy));
                return new(null, true);
            case FillOutcome.Existed:
                var deadline = filled.Expiration ?? s.Options.Expiration;
                var adopted = _cacheEntryFactory.Create<T?>(filled.Existing, deadline);
                if (filled.Expiration is not null && deadline > _clock.GetUtcNow() && !_innerTier.MayHaveMetWindowedFrame)
                {
                    KeepIfIntact(keeper, s, s.Options with { Expiration = deadline, Metadata = null }, filled.Existing, adopted, ReadLifetime(s.Policy));
                }

                return new(adopted, false);
            case FillOutcome.Removed:
                // Removed while the generator ran: the value is returned, and no node keeps it.
                _background.FillSuperseded();
                return new Filled<T>(null, false) { Removed = true };
            default:
                // As a refused write is kept: for the disconnected cap, unless the caller left.
                if (!s.Options.Token.IsCancellationRequested)
                {
                    KeepIfIntact(keeper, s, s.Options, s.Value, s.Entry, DisconnectedLifetime(s.Policy));
                }

                return default;
        }
    }

    private void KeepIfIntact<T>(BackgroundWrites.Keeper keeper, FillArgs<T> s, CacheEntryOptions options, T? value, ICacheEntry<T?>? entry, TimeSpan? max) =>
        keeper.Local(
            options.CacheKey.Name,
            (Cache: this, Options: options, Value: value, Entry: entry, Max: max, s.Policy, s.Fill, Keeper: keeper),
            static x =>
            {
                if (x.Keeper.Unheard || !x.Cache._background.FillIntact(x.Options.CacheKey.Name, x.Fill))
                {
                    x.Cache._background.FillSuperseded();
                    return false;
                }

                if (x.Keeper.Overlapped(x.Options.CacheKey.Name))
                {
                    x.Cache._background.FillSuperseded();
                    return x.Cache.DropOverheard(x.Options.CacheKey.Name);
                }

                return x.Cache.MemorySet(x.Options, x.Value, x.Max, x.Entry, x.Policy, read: true);
            });

    /// <summary>The watch tokens of the keys a batch generates, by key.</summary>
    private Dictionary<string, long> BeginBatchFill(CacheEntryOptions[] missOptions, List<int> stillMissing)
    {
        var watched = new Dictionary<string, long>(stillMissing.Count, StringComparer.Ordinal);
        if (_sharedInner)
        {
            MarkInnerRead(missOptions[stillMissing[0]].CacheKey.Name, missOptions[stillMissing[0]].TopicKey);
        }

        foreach (var index in stillMissing)
        {
            var (name, topic) = (missOptions[index].CacheKey.Name, missOptions[index].TopicKey);
            watched[name] = _sharedInner ? _background.BeginFill(name, _fencedInner, topic: topic) : BeginOnlyTierFill(name, topic);
        }

        return watched;
    }

    /// <summary>As <see cref="BeginBatchFill"/>, for the keys a batch refreshes in the background; empty with a shared tier, whose refresh compares with what it read.</summary>
    private Dictionary<string, long> BeginRehydrateFill<TState>(TState[] states, Dictionary<TState, RehydrateTarget> byState)
        where TState : notnull
    {
        var watched = new Dictionary<string, long>(StringComparer.Ordinal);
        if (_sharedInner)
        {
            return watched;
        }

        foreach (var state in states)
        {
            var options = byState[state].Options;
            watched[options.CacheKey.Name] = BeginOnlyTierFill(options.CacheKey.Name, options.TopicKey);
        }

        return watched;
    }

    private void EndBatchFill(Dictionary<string, long> watched)
    {
        foreach (var name in watched.Keys)
        {
            _background.EndFill(name);
        }
    }

    /// <summary>Writes each key only if it is absent, the keys independently; answers the stored entries of those that were not.</summary>
    private async ValueTask<Dictionary<string, ICacheEntry<T?>>?> FillBatchAsync<T>(CacheEntryValue<T>[] entries, Dictionary<string, long> watched, CachePolicy policy, CancellationToken token)
    {
        if (entries.Length == 0)
        {
            return null;
        }

        try
        {
            return await _background.FillAsync(
                entries.Select(static e => e.CacheEntry.CacheKey.Name),
                (Cache: this, Entries: entries, Watched: watched, Policy: policy, Token: token),
                static (s, _) => s.Cache.TryFillEachAsync(s.Entries, s.Watched, s.Policy, s.Token),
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

    /// <summary>The keys of a batch in one call when the inner tier takes one, each on its own otherwise; a key that changed since its generator started is left out.</summary>
    private async ValueTask<FillResult<T>[]> TryFillEachAsync<T>(CacheEntryValue<T>[] entries, Dictionary<string, long> watched, CachePolicy policy, CancellationToken token)
    {
        if (_innerCache is not IFillTier many)
        {
            var fills = new Task<FillResult<T>>[entries.Length];
            for (var i = 0; i < entries.Length; i++)
            {
                fills[i] = TryFillOrReplaceAsync(entries[i].CacheEntry, entries[i].Value, policy, BatchToken(watched, entries[i].CacheEntry.CacheKey.Name)).AsTask();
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
            var filled = await many.TryFillManyAsync<T>(pairs, entries[open[0]].CacheEntry.Expiration, policy, token, OldestGenerator(entries, watched, open)).ConfigureAwait(false);
            for (var k = 0; k < open.Count; k++)
            {
                var entry = entries[open[k]];
                results[open[k]] = filled[k].Outcome == FillOutcome.Unreadable
                    ? await HealUnreadableAsync(entry.CacheEntry, entry.Value, policy, BatchToken(watched, entry.CacheEntry.CacheKey.Name)).ConfigureAwait(false)
                    : filled[k];
            }
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogBatchSetError(ex, entries);
        }
        finally
        {
            foreach (var i in open)
            {
                FillStored(entries[i].CacheEntry, results[i], BatchToken(watched, entries[i].CacheEntry.CacheKey.Name));
            }
        }

        return results;
    }

    /// <summary>The longest any key's generator has run, which none is longer than; null with no tombstone to compare with.</summary>
    private TimeSpan? OldestGenerator<T>(CacheEntryValue<T>[] entries, Dictionary<string, long> watched, List<int> open)
    {
        if (!_fencedInner)
        {
            return null;
        }

        TimeSpan? oldest = null;
        foreach (var i in open)
        {
            var name = entries[i].CacheEntry.CacheKey.Name;
            if (_background.FillElapsed(name, BatchToken(watched, name)) is { } elapsed && (oldest is null || elapsed > oldest))
            {
                oldest = elapsed;
            }
        }

        return oldest;
    }

    private Dictionary<string, ICacheEntry<T?>>? KeepFilledBatch<T>(CacheEntryValue<T>[] entries, Dictionary<string, long> watched, CachePolicy policy, FillResult<T>[] results, BackgroundWrites.Keeper keeper)
    {
        Dictionary<string, ICacheEntry<T?>>? adopted = null;
        for (var i = 0; i < entries.Length; i++)
        {
            var options = entries[i].CacheEntry;
            var kept = KeepFilled(new FillArgs<T>(this, options, entries[i].Value, policy, null, BatchToken(watched, options.CacheKey.Name)), results[i], keeper);
            if (kept.Adopted is not null)
            {
                (adopted ??= [with(StringComparer.Ordinal)])[options.CacheKey.Name] = kept.Adopted;
            }
        }

        return adopted;
    }

    private ValueTask<bool> FillDetachedAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, ICacheEntry<T?> entry, long fill, CancellationToken token) =>
        FillDetachedCoreAsync(options, value, policy, entry, fill, default(PlainInnerWriter), token);

    /// <summary>The detached fill of a background write; <typeparamref name="TWriter"/> is today's fill or the one that hands the anchor.</summary>
    private async ValueTask<bool> FillDetachedCoreAsync<T, TWriter>(CacheEntryOptions options, T? value, CachePolicy policy, ICacheEntry<T?> entry, long fill, TWriter call, CancellationToken token)
        where TWriter : struct, IInnerWriter
    {
        try
        {
            // The key may have changed while the write waited in the queue, or before the value was kept ahead of it: that change told the kept copy nothing.
            if (!_background.FillIntact(options.CacheKey.Name, fill))
            {
                _background.FillSuperseded();
                DropLocal(options.CacheKey.Name, entry);
                return false;
            }

            var filled = await call.FillOrReplaceAsync(this, options, value, policy, fill).ConfigureAwait(false);
            switch (filled.Outcome)
            {
                case FillOutcome.Added:
                    return true;
                case FillOutcome.Existed:
                    SwapForStored(options, policy, entry, filled);
                    return true;
                case FillOutcome.Removed:
                    // The generator ran across a removal: the value this node kept ahead of the write goes too.
                    _background.FillSuperseded();
                    DropLocal(options.CacheKey.Name, entry);
                    return false;
                default:
                    return false;
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return false;
        }
        finally
        {
            EndFill(options.CacheKey.Name, fill);
        }
    }

    /// <summary>Puts the stored value in place of the generated one this node kept ahead of the write, unless a change of the key since has taken its place.</summary>
    private void SwapForStored<T>(CacheEntryOptions options, CachePolicy policy, ICacheEntry<T?> kept, FillResult<T> filled)
    {
        var name = options.CacheKey.Name;
        // Once the tier may have met a windowed frame, the stored value's deadline may be one no bound comes with: the generated value only goes.
        if (filled.Expiration is not { } deadline || deadline <= _clock.GetUtcNow() || _innerTier.MayHaveMetWindowedFrame)
        {
            DropLocal(name, kept);
            return;
        }

        var stored = _cacheEntryFactory.Create<T?>(filled.Existing, deadline);
        LinkBuilt(kept, stored);
        ApplyLocal(name, (Cache: this, Options: options with { Expiration = deadline }, Value: filled.Existing, Policy: policy, Kept: kept, Stored: stored), static s =>
            s.Cache.IsLocalEntry(s.Options.CacheKey.Name, s.Kept)
            && s.Cache.Promoted(s.Options.CacheKey.Name, s.Kept, s.Stored, s.Cache.MemorySet(s.Options, s.Value, s.Cache.ReadLifetime(s.Policy), s.Stored, s.Policy, read: true)));
    }

    private readonly record struct FillArgs<T>(MultilayerCache Cache, CacheEntryOptions Options, T? Value, CachePolicy Policy, ICacheEntry<T?>? Entry, long Fill);

    private readonly record struct Filled<T>(ICacheEntry<T?>? Adopted, bool Won)
    {
        public bool Removed { get; init; }
    }
}
