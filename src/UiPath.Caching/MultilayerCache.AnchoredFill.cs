namespace UiPath.Caching;

/// <summary>The fills and the compare-and-set of a layered cache whose shared tier takes the anchor: twins of <c>TryFillCoreAsync</c> and <c>SetIfChangedCoreAsync</c> that hand the anchor to the tier.</summary>
internal sealed partial class MultilayerCache
{
    /// <summary>How a layered fill or compare-and-set asks the inner tier.</summary>
    private interface IInnerWriter
    {
        ValueTask<FillResult<T>> FillOrReplaceAsync<T>(MultilayerCache cache, CacheEntryOptions options, T? value, CachePolicy policy, long fill);

        ValueTask<FillResult<T>> TryFillAsync<T>(ICache inner, CacheEntryOptions options, T? value, CachePolicy policy, CancellationToken token);

        ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(ICache inner, CacheEntryOptions options, T? value, IEqualityComparer<T> comparer, CachePolicy policy, CancellationToken token);

        ValueTask<bool> SetAsync<T>(ICache inner, CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token);

        ValueTask<bool> SetAsync<T>(ICache inner, KeyValuePair<CacheKey, T?>[] pairs, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token);

        ValueTask<bool> TryAddAsync<T>(ICache inner, CacheEntryOptions options, T? value, CachePolicy policy);

        ValueTask<Dictionary<string, ICacheEntry<T?>>?> FillBatchAsync<T>(MultilayerCache cache, CacheEntryValue<T>[] entries, Dictionary<string, long> watched, CachePolicy policy, CancellationToken token);
    }

    // The anchor the tier is handed is the one the call took at its origin; the builder hands it back unchanged.
    private ValueTask<FillResult<T>> TryFillCoreAnchoredAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor handed, CachePolicy policy, CancellationToken token) =>
        TryFillCoreAsync<T, AnchoredInnerWriter>(cacheKey, value, expiration, policy, new AnchoredInnerWriter(handed), token);

    private ValueTask<ChangeResult<T>> SetIfChangedCoreAnchoredAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset expiration, WriteAnchor handed, CachePolicy policy, CancellationToken token) =>
        SetIfChangedCoreAsync<T, AnchoredInnerWriter>(cacheKey, value, comparer, expiration, policy, new AnchoredInnerWriter(handed), token);

    /// <summary>As <see cref="FillInnerAsync{T}"/>, with the anchor of the deadline handed to the tier.</summary>
    private async ValueTask<Filled<T>> FillInnerAnchoredAsync<T>(CacheEntryOptions options, WriteAnchor anchor, T? value, CachePolicy policy, ICacheEntry<T?> entry, long fill)
    {
        try
        {
            return await _background.FillAsync(
                options.CacheKey.Name,
                (Args: new FillArgs<T>(this, options, value, policy, entry, fill), Anchor: anchor),
                static (s, _) => s.Args.Cache.TryFillOrReplaceAnchoredAsync(s.Args.Options, s.Anchor, s.Args.Value, s.Args.Policy, s.Args.Fill),
                static (s, filled, keeper) => s.Args.Cache.KeepFilled(s.Args, filled, keeper),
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
    private async ValueTask<FillResult<T>> TryFillOrReplaceAnchoredAsync<T>(CacheEntryOptions options, WriteAnchor anchor, T? value, CachePolicy policy, long fill = BackgroundWrites.Untracked)
    {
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

            var filled = await TryInnerFillAsync(options, value, policy, fill, anchor).ConfigureAwait(false);
            if (filled.Outcome != FillOutcome.Unreadable)
            {
                return filled;
            }

            return await HealUnreadableAnchoredAsync(options, anchor, value, policy, fill).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && options.Token.IsCancellationRequested))
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return default;
        }
    }

    private async ValueTask<FillResult<T>> HealUnreadableAnchoredAsync<T>(CacheEntryOptions options, WriteAnchor anchor, T? value, CachePolicy policy, long fill)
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
                return written == StampedWrite.Lost ? await AfterLostHealAnchoredAsync(options, anchor, value, policy, fill).ConfigureAwait(false) : default;
            default:
                return default;
        }
    }

    private async ValueTask<FillResult<T>> AfterLostHealAnchoredAsync<T>(CacheEntryOptions options, WriteAnchor anchor, T? value, CachePolicy policy, long fill)
    {
        // A removal that arrived while the compare was in flight leaves the key to it.
        if (!_background.FillIntact(options.CacheKey.Name, fill))
        {
            return default;
        }

        var filled = await TryInnerFillAsync(options, value, policy, fill, anchor).ConfigureAwait(false);
        return filled.Outcome == FillOutcome.Unreadable ? default : filled;
    }

    /// <summary>As <see cref="FillInBackground{T}"/>, with the anchor handed to the tier.</summary>
    private bool FillInBackgroundAnchored<T>(CacheEntryOptions options, WriteAnchor anchor, T? value, CachePolicy policy, ICacheEntry<T?> entry, long fill)
    {
        var name = options.CacheKey.Name;
        var watched = fill != BackgroundWrites.Untracked;
        if (watched)
        {
            _background.RetainFill(name);
        }

        var queued = _background.RunWithoutEvent(
            name,
            (Cache: this, Options: options, Anchor: anchor, Value: value, Policy: policy, Entry: entry, Fill: fill),
            static s => s.Cache.MemorySet(s.Options, s.Value, s.Cache.DisconnectedLifetime(s.Policy), s.Entry, s.Policy),
            static (s, token) => s.Cache.DetachedWriteAsync(s, static (s, token) => s.Cache.FillDetachedCoreAsync(s.Options, s.Value, s.Policy, s.Entry, s.Fill, new AnchoredInnerWriter(s.Anchor), token), static s => s.Cache.PromoteDetached(s.Options, s.Value, s.Policy, s.Entry), publish: null, token),
            static s => s.Cache.EndFill(s.Options.CacheKey.Name, s.Fill)) is not null;
        if (!queued && watched)
        {
            EndFill(name, fill);
        }

        return queued;
    }

    /// <summary>Today's inner writes.</summary>
    private readonly struct PlainInnerWriter : IInnerWriter
    {
        public ValueTask<FillResult<T>> FillOrReplaceAsync<T>(MultilayerCache cache, CacheEntryOptions options, T? value, CachePolicy policy, long fill) =>
            cache.TryFillOrReplaceAsync(options, value, policy, fill);

        public ValueTask<FillResult<T>> TryFillAsync<T>(ICache inner, CacheEntryOptions options, T? value, CachePolicy policy, CancellationToken token) =>
            inner.TryFillAsync<T>(options.CacheKey, value, options.Expiration, policy, token);

        public ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(ICache inner, CacheEntryOptions options, T? value, IEqualityComparer<T> comparer, CachePolicy policy, CancellationToken token) =>
            inner.SetIfChangedAsync<T>(options.CacheKey, value, comparer, options.Expiration, policy, token);

        public ValueTask<bool> SetAsync<T>(ICache inner, CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token) =>
            inner.SetAsync<T?>(cacheKey, value, expiration, policy, token);

        public ValueTask<bool> SetAsync<T>(ICache inner, KeyValuePair<CacheKey, T?>[] pairs, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token) =>
            inner.SetAsync<T?>(pairs, expiration, policy, token);

        public ValueTask<bool> TryAddAsync<T>(ICache inner, CacheEntryOptions options, T? value, CachePolicy policy) =>
            inner.TryAddAsync<T?>(options.CacheKey, value, options.Expiration, policy, options.Token);

        public ValueTask<Dictionary<string, ICacheEntry<T?>>?> FillBatchAsync<T>(MultilayerCache cache, CacheEntryValue<T>[] entries, Dictionary<string, long> watched, CachePolicy policy, CancellationToken token) =>
            cache.FillBatchAsync(entries, watched, policy, token);
    }

    /// <summary>The inner fill and compare-and-set that hand the anchor of the deadline to the tier.</summary>
    private readonly struct AnchoredInnerWriter(WriteAnchor anchor) : IInnerWriter
    {
        public ValueTask<FillResult<T>> FillOrReplaceAsync<T>(MultilayerCache cache, CacheEntryOptions options, T? value, CachePolicy policy, long fill) =>
            cache.TryFillOrReplaceAnchoredAsync(options, anchor, value, policy, fill);

        public ValueTask<FillResult<T>> TryFillAsync<T>(ICache inner, CacheEntryOptions options, T? value, CachePolicy policy, CancellationToken token) =>
            ((IAnchoredTier)inner).TryFillAsync<T>(options.CacheKey, value, options.Expiration, anchor, policy, token);

        public ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(ICache inner, CacheEntryOptions options, T? value, IEqualityComparer<T> comparer, CachePolicy policy, CancellationToken token) =>
            ((IAnchoredTier)inner).SetIfChangedAsync<T>(options.CacheKey, value, comparer, options.Expiration, anchor, policy, token);

        public ValueTask<bool> SetAsync<T>(ICache inner, CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token) =>
            ((IAnchoredTier)inner).SetAsync<T?>(cacheKey, value, expiration, anchor, policy, token);

        public ValueTask<bool> SetAsync<T>(ICache inner, KeyValuePair<CacheKey, T?>[] pairs, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token) =>
            ((IAnchoredTier)inner).SetAsync<T?>(pairs, expiration, anchor, policy, token);

        public ValueTask<bool> TryAddAsync<T>(ICache inner, CacheEntryOptions options, T? value, CachePolicy policy) =>
            ((IAnchoredTier)inner).TryAddAsync<T?>(options.CacheKey, value, options.Expiration, anchor, policy, options.Token);

        public ValueTask<Dictionary<string, ICacheEntry<T?>>?> FillBatchAsync<T>(MultilayerCache cache, CacheEntryValue<T>[] entries, Dictionary<string, long> watched, CachePolicy policy, CancellationToken token) =>
            cache.FillBatchAnchoredAsync(entries, watched, anchor, policy, token);
    }
}
