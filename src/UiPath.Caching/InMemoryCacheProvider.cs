using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

public sealed class InMemoryCacheProvider : ICacheProvider, IStartupChecks
{
    private readonly InMemoryCacheOptions _options;
    private readonly CacheOptions _cacheOptions;
    private readonly IMemoryCacheFactory _memoryCacheFactory;
    private readonly IChangeTokenFactory _changeTokenFactory;
    private readonly ITopicFactory _topicFactory;
    private readonly ICacheEventFactory _cacheEventFactory;
    private readonly ICachingTelemetryProvider _cachingTelemetryProvider;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ICachePolicyFactory _policyFactory;
    private readonly TimeProvider _clock;
    private readonly IKeyMaskingPolicy? _keyMaskingPolicy;
    private readonly bool _available;

    private readonly Lazy<MultilayerCache> _cache;
    private readonly Lazy<MultilayerHashCache> _hashCache;
    private int _checked;

    public InMemoryCacheProvider(
        IOptions<InMemoryCacheOptions> optionsAccessor,
        IOptions<CacheOptions> cacheOptionsAccessor,
        IMemoryCacheFactory memoryCacheFactory,
        ICacheEventFactory cacheEventFactory,
        IChangeTokenFactory changeTokenFactory,
        ITopicFactory topicFactory,
        ICachingTelemetryProvider cachingTelemetryProvider,
        ILoggerFactory loggerFactory,
        ICachePolicyFactory policyFactory,
        TimeProvider clock,
        IKeyMaskingPolicy? keyMaskingPolicy = null)
        : this(KnownCacheProviderNames.InMemory, available: true, deferChecks: false, optionsAccessor, cacheOptionsAccessor, memoryCacheFactory, cacheEventFactory, changeTokenFactory, topicFactory, cachingTelemetryProvider, loggerFactory, policyFactory, clock, keyMaskingPolicy)
    {
    }

    internal InMemoryCacheProvider(
        string name,
        bool available,
        bool deferChecks,
        IOptions<InMemoryCacheOptions> optionsAccessor,
        IOptions<CacheOptions> cacheOptionsAccessor,
        IMemoryCacheFactory memoryCacheFactory,
        ICacheEventFactory cacheEventFactory,
        IChangeTokenFactory changeTokenFactory,
        ITopicFactory topicFactory,
        ICachingTelemetryProvider cachingTelemetryProvider,
        ILoggerFactory loggerFactory,
        ICachePolicyFactory policyFactory,
        TimeProvider clock,
        IKeyMaskingPolicy? keyMaskingPolicy = null)
    {
        Name = name;
        _available = available;
        _keyMaskingPolicy = keyMaskingPolicy;
        _clock = clock;
        _options = optionsAccessor.Value;
        _cacheOptions = cacheOptionsAccessor.Value;
        _memoryCacheFactory = memoryCacheFactory;
        _changeTokenFactory = NullChangeTokenFactory.Instance;
        _topicFactory = NullTopicFactory.Instance;
        _cacheEventFactory = NullCacheEventFactory.Instance;
        if (_options.BroadcastEnable)
        {
            if (changeTokenFactory != null)
            {
                _changeTokenFactory = changeTokenFactory;
            }

            if (topicFactory != null)
            {
                _topicFactory = topicFactory;
            }

            if (cacheEventFactory != null)
            {
                _cacheEventFactory = cacheEventFactory;
            }
        }

        _cachingTelemetryProvider = cachingTelemetryProvider;
        _loggerFactory = loggerFactory;
        _policyFactory = policyFactory;
        _cache = new Lazy<MultilayerCache>(BuildCache);
        _hashCache = new Lazy<MultilayerHashCache>(BuildHashCache);
        if (!deferChecks)
        {
            RunChecks();
        }
    }

    public string Name { get; }

    public bool Enabled => _options.Enabled && _available;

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

    private void RunChecks()
    {
        if (Interlocked.Exchange(ref _checked, 1) == 1 || !Enabled)
        {
            return;
        }

        FailSafeLifetimeWarning.Log(_loggerFactory.CreateLogger(Name), Name, _policyFactory, _options.SizeLimit);
    }

    private MultilayerCache BuildCache() =>
        new(
            Name,
            NullCache.Instance,
            _memoryCacheFactory,
            _changeTokenFactory,
            _topicFactory,
            _cacheEventFactory,
            _cachingTelemetryProvider,
            _options,
            _options,
            _cacheOptions,
            distributedLock: NullDistributedLock.Instance,
            policyFactory: _policyFactory,
            clock: _clock,
            logger: _loggerFactory.CreateLogger($"{Name}.Cache"),
            keyMaskingPolicy: _keyMaskingPolicy);

    private MultilayerHashCache BuildHashCache() =>
        new(
            Name,
            NullHashCache.Instance,
            _memoryCacheFactory,
            _changeTokenFactory,
            _topicFactory,
            _cacheEventFactory,
            _cachingTelemetryProvider,
            _options,
            _options,
            _cacheOptions,
            distributedLock: NullDistributedLock.Instance,
            policyFactory: _policyFactory,
            clock: _clock,
            logger: _loggerFactory.CreateLogger($"{Name}.HashCache"),
            keyMaskingPolicy: _keyMaskingPolicy);
}
