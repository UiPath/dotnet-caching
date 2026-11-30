namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    /// <summary>The layered entry flow of a write that carries its anchor beside its options: the same flow as <see cref="Layered{T}"/>, over a shape whose inner writes hand the anchor to the tier.</summary>
    private LayeredEntry<AnchoredShape<T>, T?, AnchoredOptions, bool> AnchoredLayered<T>() => new(this, new AnchoredShape<T>(this));

    private readonly struct AnchoredShape<T>(MultilayerCache cache) : ILayeredShape<T?, AnchoredOptions, bool>
    {
        public Type EntryType => typeof(T);

        public string Kind => "cache";

        public bool InnerIsNull => !cache._sharedInner;

        public bool CanAdopt => Plain.CanAdopt;

        public bool CanStamp => Plain.CanStamp;

        public IStampedTier? StampedTier => Plain.StampedTier;

        /// <summary>The shape of the path without an anchor, for what the two share.</summary>
        public CacheShape<T> Plain => new(cache);

        public bool IsEmpty(T? value) => value is null;

        public T? Present(T? value) => value;

        public AnchoredOptions BuildOptions(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token) =>
            new(Plain.BuildOptions(cacheKey, expiration, token), default);

        public AnchoredOptions BuildJittered(CacheKey cacheKey, TimeSpan duration, TimeSpan? jitter, CancellationToken token)
        {
            var (expiration, anchor) = cache.JitteredAnchored(duration, jitter);
            return new(Plain.BuildOptions(cacheKey, expiration, token), anchor);
        }

        public AnchoredOptions BuildOwn(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token)
        {
            _ = WriteAnchor.Validate(cache._clock, expiration, out var anchor);
            return new(Plain.BuildOptions(cacheKey, expiration, token), anchor);
        }

        public ValueTask? RehydrateAnchored(CacheKey originalCacheKey, DateTimeOffset entryExpiration, Func<CancellationToken, Task<T?>> generator, CachePolicy policy, TimeSpan duration, TimeSpan? jitter, RehydrateRun run, RehydrateOverride? shaped, CancellationToken ct) => null;

        public ValueTask<ICacheEntry<T?>> ReadInnerAsync(AnchoredOptions options, CachePolicy policy) => Plain.ReadInnerAsync(options.Options, policy);

        public ValueTask<ICacheEntry<T?>> ReadInnerOrStaleAsync(AnchoredOptions options, CachePolicy policy) => Plain.ReadInnerOrStaleAsync(options.Options, policy);

        public ValueTask<ICacheEntry<T?>> ReadForAdoptionAsync(AnchoredOptions options, CachePolicy policy, StampBox stamp) => Plain.ReadForAdoptionAsync(options.Options, policy, stamp);

        public async ValueTask<StampedWrite> StoreStampedAsync(AnchoredOptions options, T? value, CachePolicy policy, StampBox stamp)
        {
            try
            {
                stamp.TryGet(out var seen);
                return await cache._background.WriteAsync(
                    options.CacheKey.Name,
                    (Cache: cache, Shape: Plain, Options: options, Value: value, Policy: policy, Seen: seen),
                    null,
                    static (s, _) => ((IAnchoredTier)s.Cache._innerCache).WriteIfStampAsync<T?>(s.Options.CacheKey, s.Value, s.Options.Expiration, s.Options.Anchor, s.Policy, s.Seen, s.Options.Token),
                    static (s, written, keeper) =>
                    {
                        if (written == StampedWrite.Won)
                        {
                            s.Cache.KeepAfterInnerWrite(true, false, s.Policy, (s.Shape, s.Options, s.Value, Keeper: keeper, s.Policy), static (x, max) => x.Shape.KeepWritten(x.Keeper, x.Options.Options, x.Value, max, null, 0, x.Policy), s.Options.Token);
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
                cache.LogInnerCacheSetError(ex, cache.Logged(options.Options, typeof(T)));
                return StampedWrite.Failed;
            }
        }

        public void Adopt(ref AnchoredOptions options, ICacheEntry<T?> fetched) => options = options.WithExpiration(fetched.Expiration);

        public void LogFoundInner(AnchoredOptions options) => Plain.LogFoundInner(options.Options);

        public bool KeepLocal(AnchoredOptions options, T? value, TimeSpan? maxExpiration, CachePolicy policy) => Plain.KeepLocal(options.Options, value, maxExpiration, policy);

        public bool KeepObserved(AnchoredOptions options, T? value, ObservedLife observed, TimeSpan? maxExpiration, CachePolicy policy) =>
            Plain.KeepObserved(options.Options, value, observed, maxExpiration, policy);

        public bool KeepWhileDisconnected(AnchoredOptions options, T? value, TimeSpan? maxExpiration, ICacheEntry<T?>? entry, CachePolicy policy) =>
            Plain.KeepWhileDisconnected(options.Options, value, maxExpiration, entry, policy);

        public bool KeepWritten(BackgroundWrites.Keeper keeper, AnchoredOptions options, T? value, TimeSpan? maxExpiration, ICacheEntry<T?>? entry, long version, CachePolicy policy) =>
            Plain.KeepWritten(keeper, options.Options, value, maxExpiration, entry, version, policy);

        public bool Written(bool write) => write;

        public VersionedWrite Counted(bool write) => default;

        public long Version(bool write) => 0;

        [AsyncMethodBuilder(typeof(Pooled<>))]
        public async ValueTask<bool> WriteInnerAsync(AnchoredOptions options, T? value, CachePolicy policy, bool keepRefused, BackgroundWrites.Keeper keeper)
        {
            try
            {
                // A late fail-safe value checks in the key's turn that nothing removed or replaced the key since its generator started.
                if (!cache.LateStillCurrent(options.Options))
                {
                    return false;
                }

                return await ((IAnchoredTier)cache._innerCache).SetAsync<T?>(options.CacheKey, value, options.Expiration, options.Anchor, policy, options.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!keepRefused && options.Token.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception ex) when (keepRefused && !(ex is OperationCanceledException && options.Token.IsCancellationRequested))
            {
                cache.LogInnerCacheSetError(ex, cache.Logged(options.Options, typeof(T)));
                return false;
            }
        }

        public ValueTask<bool> AnnounceSetAsync(AnchoredOptions options, VersionedWrite counted) => Plain.AnnounceSetAsync(options.Options, counted);
    }
}
