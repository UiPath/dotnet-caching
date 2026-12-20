using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

public sealed partial class InMemoryRedisCacheProvider : ICacheProvider, IStartupChecks, IProviderKeyStrategy
{
    private readonly InMemoryRedisCacheOptions _options;
    private readonly CacheOptions _cacheOptions;
    private readonly IMemoryCacheFactory _memoryCacheFactory;
    private readonly IChangeTokenFactory _changeTokenFactory;
    private readonly ITopicFactory _topicFactory;
    private readonly ICacheEventFactory _cacheEventFactory;

    private readonly ICachingTelemetryProvider _cachingTelemetryProvider;
    private readonly ILoggerFactory _loggerFactory;
    private readonly Lazy<ICacheFactory> _cacheFactory;
    private readonly IDistributedLock _distributedLock;
    private readonly ICachePolicyFactory _policyFactory;
    private readonly TimeProvider _clock;
    private readonly IKeyMaskingPolicy? _keyMaskingPolicy;
    private readonly Lazy<MultilayerCache> _cache;
    private readonly Lazy<MultilayerHashCache> _hashCache;
    private readonly ITopicFactory _topicFactoryAccessor;
    private readonly Lock _checkGate = new();
    private int _checked;

    public InMemoryRedisCacheProvider(
        IOptions<InMemoryRedisCacheOptions> optionsAccessor,
        IOptions<CacheOptions> cacheOptionsAccessor,
        IMemoryCacheFactory memoryCacheFactory,
        Func<ICacheFactory> cacheFactoryAccessor,
        IChangeTokenFactory changeTokenFactory,
        ITopicFactory topicFactory,
        ICacheEventFactory cacheEventFactory,
        ICachingTelemetryProvider cachingTelemetryProvider,
        ILoggerFactory loggerFactory,
        IDistributedLock distributedLock,
        ICachePolicyFactory policyFactory,
        TimeProvider clock,
        IKeyMaskingPolicy? keyMaskingPolicy = null)
        : this(KnownCacheProviderNames.InMemoryRedis, available: true, deferChecks: false, optionsAccessor, cacheOptionsAccessor, memoryCacheFactory, cacheFactoryAccessor, changeTokenFactory, topicFactory, cacheEventFactory, cachingTelemetryProvider, loggerFactory, distributedLock, policyFactory, clock, keyMaskingPolicy)
    {
    }

    internal InMemoryRedisCacheProvider(
        string name,
        bool available,
        bool deferChecks,
        IOptions<InMemoryRedisCacheOptions> optionsAccessor,
        IOptions<CacheOptions> cacheOptionsAccessor,
        IMemoryCacheFactory memoryCacheFactory,
        Func<ICacheFactory> cacheFactoryAccessor,
        IChangeTokenFactory changeTokenFactory,
        ITopicFactory topicFactory,
        ICacheEventFactory cacheEventFactory,
        ICachingTelemetryProvider cachingTelemetryProvider,
        ILoggerFactory loggerFactory,
        IDistributedLock distributedLock,
        ICachePolicyFactory policyFactory,
        TimeProvider clock,
        IKeyMaskingPolicy? keyMaskingPolicy = null)
    {
        Name = name;
        _keyMaskingPolicy = keyMaskingPolicy;
        _clock = clock;
        _options = optionsAccessor.Value;
        _cacheOptions = cacheOptionsAccessor.Value;
        _memoryCacheFactory = memoryCacheFactory;
        _cacheFactory = new Lazy<ICacheFactory>(cacheFactoryAccessor);
        if (_options.BroadcastEnable)
        {
            _changeTokenFactory = changeTokenFactory;
            _topicFactory = topicFactory;
            _cacheEventFactory = cacheEventFactory;
        }
        else
        {
            _changeTokenFactory = NullChangeTokenFactory.Instance;
            _topicFactory = NullTopicFactory.Instance;
            _cacheEventFactory = NullCacheEventFactory.Instance;
        }
        _cachingTelemetryProvider = cachingTelemetryProvider;
        _loggerFactory = loggerFactory;
        _distributedLock = distributedLock;
        _policyFactory = policyFactory;
        _cache = new Lazy<MultilayerCache>(() => BuildCache());
        _hashCache = new Lazy<MultilayerHashCache>(() => BuildHashCache());
        Enabled = _options.Enabled && available;
        _topicFactoryAccessor = topicFactory;
        if (!deferChecks)
        {
            RunChecks();
        }
    }

    public string Name { get; }

    public bool Enabled { get; }

    ICacheKeyStrategy? IProviderKeyStrategy.ProviderKeyStrategy => _options.CacheKeyStrategy;

    internal CacheOptions CacheOptionsInUse => _cacheOptions;

    /// <summary>Whether the policy factory's default turns rehydration on, which takes Redis locks named outside the cache's own keyspace.</summary>
    internal bool RehydratesByDefault => _policyFactory.Default is { RehydrateEnabled: true, Rehydrate: not null };

    /// <summary>Whether the provider's caches take a distributed lock unless a call says otherwise: its own option decides when it is set, and the policy factory's default otherwise. The lock key it takes is named by the lock key strategy, which leaves out the key namespace, so it is not a key of the cache's own keyspace.</summary>
    internal bool LocksByDefault => _options.DistributedLockEnabled ?? _policyFactory.Default?.Lock?.DistributedLockEnabled == true;

    /// <summary>The factory the provider builds the Redis tier of its caches from.</summary>
    internal ICacheFactory FactoryInUse => _cacheFactory.Value;

    /// <summary>Whether this provider's caches publish and consume invalidations over Redis Streams: it is enabled with broadcast on, by the topic its own options name, resolved by the topic factory as the cache resolves it: a topic no provider is registered for falls back to the default transport, and a flavor's named Topic can point at another transport than its name says, so the resolved provider decides and neither the flavor's name nor the configured topic does.</summary>
    internal bool BroadcastsOverStreams =>
        Enabled && _options.BroadcastEnable && _cacheOptions.BroadcastEnabled
        && string.Equals(_topicFactoryAccessor.Get(_options.Topic).Name, KnownTopicNames.RedisStreams, StringComparison.OrdinalIgnoreCase);
    public ICache CreateCache()
    {
        RunChecks();
        return _cache.Value;
    }

    public IHashCache CreateHashCache()
    {
        RunChecks();
        return _hashCache.Value;
    }

    void IStartupChecks.RunStartupChecks() =>
        RunChecks();

    public void Dispose()
    {
        if (_cache.IsValueCreated)
        {
            _cache.Value.Dispose();
        }

        if (_hashCache.IsValueCreated)
        {
            _hashCache.Value.Dispose();
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The {Provider} local tier has no lifetime cap: neither {Provider} LocalMaxExpiration nor the default policy's LocalExpiration is set. If a peer's invalidation is lost, a local copy can outlive what the application expects; set either one to bound it. A named policy's own LocalExpiration bounds only the caches that use it.")]
    private static partial void LogUncappedLocalTier(ILogger logger, string provider);

    private bool IsCap(TimeSpan? lifetime) =>
        lifetime.HasValue && _clock.ToDateTimeOffset(lifetime) != DateTimeOffset.MaxValue;

    private void RunChecks()
    {
        if (Volatile.Read(ref _checked) == 1 || !Enabled)
        {
            return;
        }

        // Marked done only after every check passes, so a check that throws throws again on the next call.
        lock (_checkGate)
        {
            if (_checked == 1)
            {
                return;
            }

            var logger = _loggerFactory.CreateLogger(Name);
            if (!IsCap(_options.LocalMaxExpiration) && !IsCap(_policyFactory.Default?.LocalExpiration))
            {
                LogUncappedLocalTier(logger, Name);
            }

            // A topic backed by the null provider receives no peer events.
            CachePolicyFactoryValidator.ValidateDistributedFailSafeBroadcast(_policyFactory, () => _options.BroadcastEnable && _cacheOptions.BroadcastEnabled && _topicFactoryAccessor.Get(_options.Topic) is not NullTopicProvider);
            FailSafeLifetimeWarning.Log(logger, Name, _policyFactory, _options.SizeLimit);
            Volatile.Write(ref _checked, 1);
        }
    }

    private MultilayerCache BuildCache() =>
        new(
            Name,
            _cacheFactory.Value.CreateCache(KnownCacheProviderNames.Redis),
            _memoryCacheFactory,
            _changeTokenFactory,
            _topicFactory,
            _cacheEventFactory,
            _cachingTelemetryProvider,
            _options,
            _options,
            _cacheOptions,
            distributedLock: _distributedLock,
            policyFactory: _policyFactory,
            clock: _clock,
            logger: _loggerFactory.CreateLogger($"{Name}.Cache"),
            keyMaskingPolicy: _keyMaskingPolicy);

    private MultilayerHashCache BuildHashCache() =>
        new(
            Name,
            _cacheFactory.Value.CreateHashCache(KnownCacheProviderNames.Redis),
            _memoryCacheFactory,
            _changeTokenFactory,
            _topicFactory,
            _cacheEventFactory,
            _cachingTelemetryProvider,
            _options,
            _options,
            _cacheOptions,
            distributedLock: _distributedLock,
            policyFactory: _policyFactory,
            clock: _clock,
            logger: _loggerFactory.CreateLogger($"{Name}.HashCache"),
            keyMaskingPolicy: _keyMaskingPolicy);
}
