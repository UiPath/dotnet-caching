namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    private ValueTask<bool> SetInnerValueAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, WriteAnchor? anchor = null)
    {
        if (options.Metadata is EntryValidators validators && _innerCache is IValidatorWriteTier validated)
        {
            return validated.SetAsync<T?>(options.CacheKey, value, options.Expiration, anchor.GetValueOrDefault(), validators, policy, options.Token);
        }

        return anchor is { } held
            ? ((IAnchoredTier)_innerCache).SetAsync<T?>(options.CacheKey, value, options.Expiration, held, policy, options.Token)
            : _innerCache.SetAsync<T?>(options.CacheKey, value, options.Expiration, policy, options.Token);
    }

    private ValueTask<StampedWrite> WriteInnerStampedAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, object? stamp, WriteAnchor? anchor = null)
    {
        if (options.Metadata is EntryValidators validators && _innerCache is IValidatorWriteTier validated)
        {
            return validated.WriteIfStampAsync<T?>(options.CacheKey, value, options.Expiration, anchor.GetValueOrDefault(), validators, policy, stamp, options.Token);
        }

        return anchor is { } held
            ? ((IAnchoredTier)_innerCache).WriteIfStampAsync<T?>(options.CacheKey, value, options.Expiration, held, policy, stamp, options.Token)
            : ((IStampedTier)_innerCache).WriteIfStampAsync<T?>(options.CacheKey, value, options.Expiration, policy, stamp, options.Token);
    }

    private LayeredEntry<CacheShape<T>, T?, CacheEntryOptions, bool> Layered<T>() => new(this, new CacheShape<T>(this));

    private void AdoptInnerRead(ref CacheEntryOptions options, ICacheEntry fetched)
    {
        options.Expiration = fetched.Expiration;
        // Check eligibility before reading bounds that may use another clock.
        options.Metadata = fetched.Metadata is { } metadata && Keeps(fetched)
            ? EntryValidators.Adopted(metadata, AdoptionLifetime(fetched))
            : null;
    }

    private TimeSpan AdoptionLifetime(ICacheEntry fetched)
    {
        if (fetched is ObservedEntry observed)
        {
            return -observed.Observed.Age(_clock, _clock.GetTimestamp());
        }

        return fetched.Expiration == DateTimeOffset.MaxValue ? TimeSpan.MaxValue : fetched.Expiration - _clock.GetUtcNow();
    }

    private bool KeepInnerRead<T>(CacheEntryOptions options, long mark, ICacheEntry<T?> fetched, CachePolicy policy)
    {
        AdoptInnerRead(ref options, fetched);
        return Layered<T>().KeepFetched(options, mark, fetched, policy);
    }

    private readonly struct CacheShape<T>(MultilayerCache cache) : ILayeredShape<T?, CacheEntryOptions, bool>
    {
        public Type EntryType => typeof(T);

        public string Kind => "cache";

        public bool InnerIsNull => !cache._sharedInner;

        public bool CanAdopt => cache._innerCache is IMigrationCache;

        public bool CanStamp => StampedTier is not null;

        public IStampedTier? StampedTier => cache._innerCache as IStampedTier;

        public bool IsEmpty(T? value) => value is null;

        public T? Present(T? value) => value;

        public CacheEntryOptions BuildOptions(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token) =>
            cache._entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, token);

        public CacheEntryOptions BuildJittered(CacheKey cacheKey, TimeSpan duration, TimeSpan? jitter, CancellationToken token) =>
            cache._entryBuilder.BuildEntryOptions<T>(cacheKey, cache._clock.ToDateTimeOffset(ApplyJitter(duration, jitter)), token);

        public CacheEntryOptions BuildOwn(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token) => BuildOptions(cacheKey, expiration, token);

        public ValueTask? RehydrateAnchored(CacheKey originalCacheKey, DateTimeOffset entryExpiration, Func<CancellationToken, Task<T?>> generator, CachePolicy policy, TimeSpan duration, TimeSpan? jitter, RehydrateRun run, RehydrateOverride? shaped, CancellationToken ct)
        {
            if (!cache.TakesAnchor)
            {
                return null;
            }

            return AsOptional(cache.AnchoredLayered<T>().RunRehydrateAsync(originalCacheKey, entryExpiration, generator, policy, duration, jitter, run, shaped, ct));

            static ValueTask? AsOptional(ValueTask pending) => pending;
        }

        public ValueTask<ICacheEntry<T?>> ReadInnerAsync(CacheEntryOptions options, CachePolicy policy) =>
            cache._innerCache.GetCacheEntryAsync<T>(options.CacheKey, ForInnerRead(policy), options.Token);

        // The stale copy read never returns an expired value as found, so it takes the caller's policy as it is: no copy without the option per call.
        public ValueTask<ICacheEntry<T?>> ReadInnerOrStaleAsync(CacheEntryOptions options, CachePolicy policy) =>
            cache._innerCache is IStaleCopyTier tier
                ? tier.GetCacheEntryOrStaleAsync<T>(options.CacheKey, policy, options.Token)
                : ReadInnerAsync(options, policy);

        public ValueTask<ICacheEntry<T?>> ReadForAdoptionAsync(CacheEntryOptions options, CachePolicy policy, StampBox stamp) =>
            cache._innerCache is IStampedTier tier
                ? ReadStampedForAdoptionAsync(tier, options, policy, stamp)
                : AdoptionEntryAsync(((IMigrationCache)cache._innerCache).ReadSnapshotAsync<T>(options.CacheKey, policy, options.Token));

        public ValueTask<StampedWrite> StoreStampedAsync(CacheEntryOptions options, T? value, CachePolicy policy, StampBox stamp) => StoreStampedAsync<CacheEntryOptions>(options, value, policy, stamp);

        public async ValueTask<StampedWrite> StoreStampedAsync<TOptions>(TOptions options, T? value, CachePolicy policy, StampBox stamp)
            where TOptions : struct, ILayeredEntryOptions<TOptions>
        {
            try
            {
                stamp.TryGet(out var seen);
                return await cache._background.WriteAsync(
                    options.CacheKey.Name,
                    (Cache: cache, Shape: this, Options: options, Value: value, Policy: policy, Seen: seen),
                    null,
                    static async (s, _) =>
                    {
                        var stored = s.Cache.StoredFill(s.Options.CacheKey.Name);
                        var written = await s.Cache.WriteInnerStampedAsync(TOptions.EntryOf(s.Options), s.Value, s.Policy, s.Seen, TOptions.AnchorOf(s.Options)).ConfigureAwait(false);
                        s.Cache.FillReplaced(s.Options.CacheKey.Name, stored, written == StampedWrite.Won);
                        return written;
                    },
                    static (s, written, keeper) =>
                    {
                        if (written == StampedWrite.Won)
                        {
                            s.Cache.KeepAfterInnerWrite(true, false, s.Policy, (s.Shape, s.Options, s.Value, Keeper: keeper, s.Policy), static (x, max) => x.Shape.KeepWritten(x.Keeper, TOptions.EntryOf(x.Options), x.Value, max, null, 0, x.Policy), s.Options.Token);
                        }

                        return written;
                    },
                    options.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (options.Token.IsCancellationRequested)
            {
                return StampedWrite.Failed;
            }
            catch (Exception ex)
            {
                cache.LogInnerCacheSetError(ex, cache.Logged(TOptions.EntryOf(options), typeof(T)));
                return StampedWrite.Failed;
            }
        }


        public void Adopt(ref CacheEntryOptions options, ICacheEntry<T?> fetched) => cache.AdoptInnerRead(ref options, fetched);

        public void LogFoundInner(CacheEntryOptions options) => cache.LogFoundInnerCacheCopy(cache.Logged(options, typeof(T)));

        public bool KeepLocal(CacheEntryOptions options, T? value, TimeSpan? maxExpiration, CachePolicy policy) => cache.MemorySet(options, value, maxExpiration, null, policy, read: true);

        public bool KeepObserved(CacheEntryOptions options, T? value, ObservedBounds observed, TimeSpan? maxExpiration, CachePolicy policy) =>
            cache.MemorySet(options, value, maxExpiration, CacheEntryFactory.CreateObserved(value, options.Expiration, observed, options.Metadata as EntryValidators), policy, read: true);

        public bool KeepWhileDisconnected(CacheEntryOptions options, T? value, TimeSpan? maxExpiration, ICacheEntry<T?>? entry, CachePolicy policy) =>
            cache.MemorySet(options, value, maxExpiration, entry, read: true, failSafe: policy);

        public bool KeepWritten(BackgroundWrites.Keeper keeper, CacheEntryOptions options, T? value, TimeSpan? maxExpiration, ICacheEntry<T?>? entry, long version, CachePolicy policy) =>
            keeper.Local(options.CacheKey.Name, (Cache: cache, Options: options, Value: value, Max: maxExpiration, Entry: entry, Policy: policy, Keeper: keeper), static s => s.Cache.KeepUnlessOverheard(s.Keeper, s.Options, s.Value, s.Max, s.Policy, s.Entry));

        public bool Written(bool write) => write;

        public VersionedWrite Counted(bool write) => default;

        public long Version(bool write) => 0;

        public ValueTask<bool> WriteInnerAsync(CacheEntryOptions options, T? value, CachePolicy policy, bool keepRefused, BackgroundWrites.Keeper keeper) => WriteInnerAsync<CacheEntryOptions>(options, value, policy, keepRefused);

        [AsyncMethodBuilder(typeof(Pooled<>))]
        public async ValueTask<bool> WriteInnerAsync<TOptions>(TOptions options, T? value, CachePolicy policy, bool keepRefused)
            where TOptions : struct, ILayeredEntryOptions<TOptions>
        {
            try
            {
                // A late fail-safe value checks in the key's turn that nothing removed or replaced the key since its generator started.
                if (!cache.LateStillCurrent(TOptions.EntryOf(options)))
                {
                    return false;
                }

                return await cache.ReplaceStoredAsync(options.CacheKey.Name, (Cache: cache, Options: options, Value: value, Policy: policy), static s => s.Cache.SetInnerValueAsync(TOptions.EntryOf(s.Options), s.Value, s.Policy, TOptions.AnchorOf(s.Options))).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!keepRefused && options.Token.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception ex) when (keepRefused && !(ex is OperationCanceledException && options.Token.IsCancellationRequested))
            {
                cache.LogInnerCacheSetError(ex, cache.Logged(TOptions.EntryOf(options), typeof(T)));
                return false;
            }
        }

        public ValueTask<bool> AnnounceSetAsync(CacheEntryOptions options, VersionedWrite counted, EventCause cause) => cache._eventPublisher.CacheSetAsync(options, typeof(T), cause);

        private static async ValueTask<ICacheEntry<T?>> ReadStampedForAdoptionAsync(IStampedTier tier, CacheEntryOptions options, CachePolicy policy, StampBox stamp)
        {
            var (snapshot, seen) = await tier.ReadStampedAsync<T>(options.CacheKey, policy, options.Token).ConfigureAwait(false);
            if (snapshot.Outcome != SnapshotOutcome.Failed)
            {
                stamp.Record(seen);
            }

            return await AdoptionEntryAsync(new ValueTask<SnapshotRead<T>>(snapshot)).ConfigureAwait(false);
        }
    }
}
