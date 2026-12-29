namespace UiPath.Caching;

internal sealed partial class MultilayerHashCache
{
    private LayeredEntry<HashShape<T>, IDictionary<string, T?>, InternalHashCacheEntryOptions, InnerWrite> Layered<T>() => new(this, new HashShape<T>(this));

    private readonly struct HashShape<T>(MultilayerHashCache cache) : ILayeredShape<IDictionary<string, T?>, InternalHashCacheEntryOptions, InnerWrite>
    {
        public Type EntryType => typeof(T);

        public string Kind => "hash";

        public bool InnerIsNull => !cache._sharedInner;

        public bool CanAdopt => cache._innerCache is ISharedHashTier;

        public bool CanStamp => false;

        public IStampedTier? StampedTier => null;

        public bool IsEmpty(IDictionary<string, T?>? value) => IsNullOrEmpty(value);

        public IDictionary<string, T?> Present(IDictionary<string, T?>? value) => value ?? Empty<T>();

        public InternalHashCacheEntryOptions BuildOptions(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token) =>
            cache._entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, HashCacheSetOption.KeyReplace, token);

        public InternalHashCacheEntryOptions BuildJittered(CacheKey cacheKey, TimeSpan duration, TimeSpan? jitter, CancellationToken token) =>
            BuildOptions(cacheKey, cache._clock.ToDateTimeOffset(ApplyJitter(duration, jitter)), token);

        public InternalHashCacheEntryOptions BuildOwn(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token) => BuildOptions(cacheKey, expiration, token);

        public ValueTask? RehydrateAnchored(CacheKey originalCacheKey, DateTimeOffset entryExpiration, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy policy, TimeSpan duration, TimeSpan? jitter, RehydrateRun run, RehydrateOverride? shaped, CancellationToken ct) => null;

        public ValueTask<ICacheEntry<IDictionary<string, T?>>> ReadInnerAsync(InternalHashCacheEntryOptions options, CachePolicy policy) =>
            cache._innerCache.GetCacheEntryAsync<T>(options.CacheKey, policy, options.Token);

        /// <summary>A hash tier hands back no expired copy.</summary>
        public ValueTask<ICacheEntry<IDictionary<string, T?>>> ReadInnerOrStaleAsync(InternalHashCacheEntryOptions options, CachePolicy policy) => ReadInnerAsync(options, policy);

        public ValueTask<StampedWrite> StoreStampedAsync(InternalHashCacheEntryOptions options, IDictionary<string, T?> value, CachePolicy policy, StampBox stamp) =>
            throw new NotSupportedException("A hash is rehydrated by a write over it, not a compare-and-set.");

        public ValueTask<ICacheEntry<IDictionary<string, T?>>> ReadForAdoptionAsync(InternalHashCacheEntryOptions options, CachePolicy policy, StampBox stamp) =>
            ((ISharedHashTier)cache._innerCache).ReadForAdoptionAsync<T>(options.CacheKey, policy, options.Token);

        public void Adopt(ref InternalHashCacheEntryOptions options, ICacheEntry<IDictionary<string, T?>> fetched)
        {
            options.Expiration = fetched.Expiration;
            options.Metadata = fetched.Metadata;
            options.Version = cache._versioned is null ? 0 : HashVersions.NumberOf(fetched);
        }

        public void LogFoundInner(InternalHashCacheEntryOptions options) => cache.LogFoundInnerCopy(cache.Logged(options, typeof(T)));

        public bool KeepLocal(InternalHashCacheEntryOptions options, IDictionary<string, T?> value, TimeSpan? maxExpiration, CachePolicy policy) => cache.MemorySet(options, value, maxExpiration, policy: policy, read: true);

        /// <summary>Never reached: the hash cache keeps no observed entry.</summary>
        public bool KeepObserved(InternalHashCacheEntryOptions options, IDictionary<string, T?> value, ObservedBounds observed, TimeSpan? maxExpiration, CachePolicy policy) => false;

        public bool KeepWhileDisconnected(InternalHashCacheEntryOptions options, IDictionary<string, T?> value, TimeSpan? maxExpiration, ICacheEntry<IDictionary<string, T?>>? entry, CachePolicy policy) =>
            cache.MemorySet(options, value, maxExpiration, keepWhenAbsent: true, read: true);

        public bool KeepWritten(BackgroundWrites.Keeper keeper, InternalHashCacheEntryOptions options, IDictionary<string, T?> value, TimeSpan? maxExpiration, ICacheEntry<IDictionary<string, T?>>? entry, long version, CachePolicy policy)
        {
            options.Version = version;
            return keeper.Local(options.CacheKey.Name, (Cache: cache, Options: options, Value: value, Max: maxExpiration, Policy: policy, Keeper: keeper), static s => s.Cache.KeepUnlessOverheard(s.Keeper, s.Options, s.Value, s.Max, s.Policy), static s => s.Cache.DropSuperseded(s.Options.CacheKey.Name, s.Keeper), options.Version);
        }

        public bool Written(InnerWrite write) => write.Written;

        public VersionedWrite Counted(InnerWrite write) => write.Counted;

        public long Version(InnerWrite write) => write.Version;

        [AsyncMethodBuilder(typeof(Pooled<>))]
        public async ValueTask<InnerWrite> WriteInnerAsync(InternalHashCacheEntryOptions options, IDictionary<string, T?> value, CachePolicy policy, bool keepRefused, BackgroundWrites.Keeper keeper)
        {
            VersionedWrite counted = default;
            var version = options.Version;
            var stored = options.Partial ? 0 : cache.StoredFill(options.CacheKey.Name);
            bool ret;
            try
            {
                if (cache._versioned is { } versioned)
                {
                    counted = await versioned.SetVersionedAsync<T?>(options.CacheKey, value, new HashCacheEntryOptions(options.Expiration, null, options.Metadata, options.SetOption), policy, cache._peerLimits, options.Token).ConfigureAwait(false);
                    ret = counted.Written;
                    version = counted.Written ? counted.Version : 0;
                }
                else
                {
                    ret = await cache._innerCache.SetAsync<T?>(options.CacheKey, value, new HashCacheEntryOptions(options.Expiration, null, options.Metadata, options.SetOption), policy, options.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (!keepRefused && options.Token.IsCancellationRequested)
            {
                ret = false;
            }
            catch (Exception ex) when (keepRefused && !(ex is OperationCanceledException && options.Token.IsCancellationRequested))
            {
                cache.LogInnerCacheSetError(ex, cache.Logged(options, typeof(T)));
                ret = false;
            }
            finally
            {
                cache.Returned(keeper, options.CacheKey.Name, counted.Written ? counted.Version : 0);
            }

            cache.FillReplaced(options.CacheKey.Name, stored, ret);
            return new(ret, counted, version);
        }

        public ValueTask<bool> AnnounceSetAsync(InternalHashCacheEntryOptions options, VersionedWrite counted, EventCause cause)
        {
            if (cause == EventCause.None && options.Expiration <= cache._clock.GetUtcNow())
            {
                // The write ended as a delete: a peer that keeps its copy on a set would serve the old hash until it has read Redis.
                return cache._eventPublisher.CacheRemovedAsync(options, typeof(T));
            }

            return counted.Fields is { } fields && counted.Version > 0
                ? cache._eventPublisher.CacheSetAsync(options, typeof(T), counted.Version, fields, cause)
                : cache._eventPublisher.CacheSetAsync(options, typeof(T), cause);
        }
    }
}
