using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

internal sealed partial class MultilayerCache : MultilayerCacheBase, ICache, ISpanKeyCache, IResultCache, IMigrationCache, IConditionalRefreshCache, IFrameTier, IPrefixClearCache, IPositionalReadTier
{
    private readonly ICache _innerCache;

    private readonly bool _fencedInner;

    /// <summary>The shared tier when it takes the anchor of a write; whether it does is asked per call through <see cref="TakesAnchor"/>.</summary>
    private readonly IAnchoredTier? _anchoredInner;

    private readonly bool _sharedInner;

    /// <summary>Whether a background write's promotion moves the deadline of the entry it stored first, rather than storing the entry again.</summary>
    private readonly bool _promotesInPlace;

    private readonly bool _sharesObservedClock;

    private readonly InFlight<InFlightKey, object?> _generations = new();

    private readonly Lock _batchReserveGate = new();

    private readonly CacheEntryBuilder _entryBuilder;

    private readonly LocalMemorySetter _localMemorySetter;

    // Set when an Existed or Unchanged answer came from an observed entry in the local tier, before the answer leaves; never cleared.
    private volatile bool _answeredObserved;

    public MultilayerCache(
        string cacheName,
        ICache innerCache,
        IMemoryCacheFactory memoryCacheFactory,
        IChangeTokenFactory changeTokenFactory,
        ITopicFactory topicFactory,
        ICacheEventFactory cacheEventFactory,
        ICachingTelemetryProvider telemetryProvider,
        IMultilayerCacheOptions multiLayerCacheOptions,
        IMemoryCacheOptions memoryCacheOptions,
        CacheOptions cacheOptions,
        IDistributedLock distributedLock,
        ICachePolicyFactory policyFactory,
        TimeProvider clock,
        ILogger logger,
        IKeyMaskingPolicy? keyMaskingPolicy = null)
        : base(cacheName, innerCache, memoryCacheFactory, topicFactory, cacheEventFactory, telemetryProvider, multiLayerCacheOptions, memoryCacheOptions, cacheOptions, distributedLock, policyFactory, clock, logger, keyMaskingPolicy)
    {
        _innerCache = innerCache;
        _sharesObservedClock = ReferenceEquals((innerCache as IFrameTier)?.ObservedClock, clock);
        _fencedInner = innerCache is IFencedFillTier { IsFenced: true };
        _anchoredInner = innerCache as IAnchoredTier;
        var cacheKeyStrategy = _multiLayerCacheOptions.CacheKeyStrategy ?? new DefaultCacheKeyStrategy();
        var topicKeyStrategy = _multiLayerCacheOptions.TopicKeyStrategy ?? new DefaultTopicKeyStrategy(cacheOptions.Separator);
        _entryBuilder = new CacheEntryBuilder(cacheKeyStrategy, topicKeyStrategy, _clock);
        _localMemorySetter = new LocalMemorySetter(cacheName, changeTokenFactory, _topicProvider, _memoryCache, logger, _clock, _multiLayerCacheOptions, memoryCacheOptions, telemetryProvider, _masker, !_clearLocalOnReconnect)
        {
            Invalidations = _innerTier.Shared,
            RepeatInvalidation = _repeats is { } repeats ? repeats.Schedule : null,
            PeerRefresh = _peerRefresher is { } refresher ? refresher.TryEnqueue : null,
            PeerRefreshChanged = _peerRefresher is { } changed ? changed.TokenChanged : null,
            // A keep that lands while a peer's event is dispatched is heard by the entry's token, not by the store.
            TokenChanged = DropStoredAgain,
            Linked = LinkBuilt,
            Turns = _innerTier.IsShared ? null : _background,
            OnlyTier = !_innerTier.IsShared,
            DropsOnRefreshEvent = _innerTier.IsShared,
            OwnMemoryCache = memoryCacheFactory is IExtendsInPlace,
            RecordsLocalDeadline = !_innerTier.IsShared,
            HoldsMemoryEntry = _extendsLocalEntries,
        };
        _sharedInner = _innerTier.IsShared;
        // Over a tier that is not shared, a token's change rebuilds the entry with the cap its first store gave it, which a move in place would leave at the disconnected one.
        _promotesInPlace = _sharedInner && memoryCacheFactory is IExtendsInPlace;
        StartReplay(Math.Max(0, (multiLayerCacheOptions as InMemoryRedisCacheOptions)?.DisconnectedWriteReplayLimit ?? 0));
    }

    /// <summary>Its own latch, or the live answer of its inner tier.</summary>
    public bool MetWindowedFrame => _answeredObserved || _innerTier.MayHaveMetWindowedFrame;

    /// <summary>The answer of its inner tier, fixed when the cache was built.</summary>
    public bool KeepsBounds => _innerTier.KeepsBounds;

    // A pass-through can hand up bounds from its inner tier, so the clock is known only when both tiers share it.
    TimeProvider? IFrameTier.ObservedClock => _sharesObservedClock ? _clock : null;

    /// <summary>The tier told of received invalidations: the inner cache when it tracks them; tests check the wiring.</summary>
    internal ISharedTier? Invalidations => _localMemorySetter.Invalidations;

    /// <summary>Runs, inner reads and generators fail-safe stopped waiting for, still going; tests check they drain once callers are done.</summary>
    internal int RunsInFlight => _innerReads.Count + _staleInnerReads.Count + _generations.Count + _background.InFlight + (_peerRefresher?.Pending ?? 0) + LateGenerations;

    /// <summary>Observed bounds require a shared clock, and plain entries require a tier that keeps bounds.</summary>
    private protected override bool Keeps(object fetched) => fetched is ObservedEntry ? _sharesObservedClock : _innerTier.KeepsBounds;

    private protected override long LocalSize(ICacheEntry entry) => _localMemorySetter.SizeOf(entry);
}
