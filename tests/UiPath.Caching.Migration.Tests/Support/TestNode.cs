using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>One simulated node: its own router core and local tier over backends shared with the other nodes.</summary>
internal sealed class TestNode : IAsyncDisposable
{
    private readonly bool _ownsCore;
    private readonly ManualTimeProvider _clock;
    private bool _stopped;
    private bool _disposed;

    private TestNode(string cacheName, Uri source, RouterCore core, RoutedCache<Item> cache, FakeBackend sourceBackend, FakeBackend libraryBackend, bool ownsCore, ManualTimeProvider clock)
    {
        _ownsCore = ownsCore;
        _clock = clock;
        Router = new Router(core, [(cacheName, typeof(Item), cache)]);
        CacheName = cacheName;
        Source = source;
        Core = core;
        Cache = cache;
        SourceBackend = sourceBackend;
        LibraryBackend = libraryBackend;
    }

    /// <summary>The key format of a versioned node: <c>v:{version}:{key}</c>.</summary>
    public static SegmentVersionFormat Versions { get; } = new("v:", ":");

    /// <summary>How often a node's bypass flag is polled unless the test sets it.</summary>
    public static TimeSpan FlagInterval { get; } = TimeSpan.FromSeconds(2);

    public string CacheName { get; }

    public Router Router { get; }

    public Uri Source { get; }

    public RouterCore Core { get; }

    public SignalingTimeProvider Time => (SignalingTimeProvider)Core.Clock;

    public RoutedCache<Item> Cache { get; }

    public FakeBackend SourceBackend { get; }

    public FakeBackend LibraryBackend { get; }

    /// <summary>The group predicate and cutover of this node, as a test sets them; null for a node on a shared core.</summary>
    public PolledGroups<bool>? LibrarySetting { get; private init; }

    public PolledGroups<bool>? CutoverSetting { get; private init; }

    public static TestNode Create(
        FakeBus bus,
        ManualTimeProvider clock,
        Dictionary<string, Item> store,
        string cacheName,
        Func<string, bool>? useLibrary = null,
        TimeSpan? localCap = null,
        TimeSpan? pendingWindow = null,
        string? node = null,
        string group = "g",
        TimeSpan? defaultExpiry = null,
        RouterCore? sharedCore = null,
        IPathClient<Item>? library = null,
        Func<CancellationToken, ValueTask<bool>>? bypass = null,
        TimeSpan? bypassInterval = null,
        TimeSpan? sourceTimeout = null,
        Func<LibraryParts>? lazyLibrary = null,
        Func<CancellationToken, Task<LibraryParts>>? lazyLibraryAsync = null,
        TimeSpan? startBound = null,
        TimeSpan? cleanupBound = null,
        Func<string>? version = null,
        bool cacheNulls = false,
        IChannelBridge? bridge = null,
        string? bridgeOrigin = null,
        Func<string, bool>? cutoverWhen = null,
        ICutoverStore? cutoverStore = null,
        string? scope = null,
        ILogger? logger = null,
        SignalingTimeProvider? time = null,
        string? previousVersion = null,
        Func<string, IPathClient<Item>>? versionClient = null,
        IVersionSweep? sweep = null,
        ISourceCache<Item>? sourceAdapter = null,
        TimeSpan? clearScanTimeout = null,
        int bridgeMaxPending = BridgeHost.DefaultMaxPending,
        CachePolicy? sourcePolicy = null,
        TopicKey? directTopic = null,
        bool withoutSource = false,
        bool sourceClearAttested = false,
        Func<RouterCore, RoutedCache<Item>>? buildCache = null,
        TimeSpan? cutoverPollInterval = null,
        MoveRoutes? moves = null)
    {
        var source = new Uri($"urn:test-{node ?? Guid.NewGuid().ToString("N")}");
        var sourceBackend = new FakeBackend(store, clock);
        var libraryBackend = new FakeBackend(store, clock);
        var coreClock = time ?? new SignalingTimeProvider(clock);
        var librarySetting = sharedCore is null ? TestSettings.Of(useLibrary ?? (_ => true), coreClock, groups: group) : null;
        var cutoverSetting = cutoverWhen is not null && sharedCore is null ? TestSettings.Of(cutoverWhen, coreClock, groups: group) : null;
        var core = sharedCore ?? new RouterCore(coreClock, librarySetting!, logger ?? NullLogger.Instance)
        {
            BypassFlag = bypass is null ? null : new PolledFlag(bypass, bypassInterval ?? FlagInterval, coreClock),
            SourceTimeout = sourceTimeout ?? TimeSpan.FromSeconds(30),
            StartBound = startBound ?? TimeSpan.FromSeconds(5),
            CleanupBound = cleanupBound ?? TimeSpan.FromSeconds(10),
        };
        if (bridge is not null && sharedCore is null)
        {
            core.Bridge = new BridgeHost(bridge, bridgeOrigin ?? source.ToString(), core, NullLogger.Instance) { MaxPending = bridgeMaxPending };
        }

        if (cutoverSetting is not null)
        {
            core.AddPolled(cutoverSetting);
            core.Cutovers = new CutoverCoordinator(core, cutoverSetting, cutoverStore, scope, TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance) { OwnField = "n1" + RouterAdvertisement.FieldSuffix, PollInterval = cutoverPollInterval ?? TimeSpan.FromSeconds(1), Moves = moves };
        }

        var registration = new RouterCacheRegistration<Item>
        {
            Name = cacheName,
            Group = group,
            Source = withoutSource ? null : sourceAdapter ?? sourceBackend,
            WithoutSource = withoutSource,
            RedisKey = version is null ? key => key : key => Versions.Format(key, SegmentVersionFormat.Of(version())),
            LocalCap = localCap ?? TimeSpan.FromMinutes(1),
            ClearScanTimeout = clearScanTimeout,
            PendingWindow = pendingWindow ?? TimeSpan.FromSeconds(30),
            DefaultExpiry = defaultExpiry,
            Version = version,
            StandardKeyFormat = version is null ? null : Versions,
            PreviousVersion = previousVersion,
            CacheNulls = cacheNulls,
            SourcePolicy = sourcePolicy,
        };
        var events = new CacheEventFactory(Options.Create(new CacheOptions { SourceUri = source }));
        RoutedCache<Item> cache;
        if (lazyLibrary is null && lazyLibraryAsync is null)
        {
            cache = new RoutedCache<Item>(core, registration, library ?? libraryBackend, bus.For(source), events, source, version?.Invoke(), versionClient, sweep, directTopic, sourceClearAttested);
            var started = new TestNode(cacheName, source, core, cache, sourceBackend, libraryBackend, sharedCore is null, clock) { LibrarySetting = librarySetting, CutoverSetting = cutoverSetting };
            started.Router.AttachBridge();
            if (bypass is not null && sharedCore is null)
            {
                core.Start();
            }

            return started;
        }

        core.UseLibrary(lazyLibraryAsync ?? (_ => Task.FromResult(lazyLibrary!())));
        cache = buildCache?.Invoke(core) ?? new RoutedCache<Item>(core, registration, version?.Invoke(), sourceClearAttested: sourceClearAttested);
        var lazy = new TestNode(cacheName, source, core, cache, sourceBackend, libraryBackend, sharedCore is null, clock) { LibrarySetting = librarySetting, CutoverSetting = cutoverSetting };
        lazy.Router.Start();
        return lazy;
    }

    /// <summary>Reads the settings again, as a poll would.</summary>
    public void PollSettings()
    {
        if (LibrarySetting is not null)
        {
            TestSettings.Refresh(LibrarySetting);
        }

        if (CutoverSetting is not null)
        {
            TestSettings.Refresh(CutoverSetting);
        }
    }

    /// <summary>Reads the settings again and applies the cutover setting.</summary>
    public bool EvaluateCutovers()
    {
        PollSettings();
        return Core.Cutovers!.EvaluateCutovers();
    }

    public bool IsLocal(string key) => Core.Tier.TryGet(new LocalKey(CacheName, key), EpochOf(Cache), out _);

    /// <summary>The router's own stop, with the clock moved on while it waits.</summary>
    public async Task StopAsync()
    {
        var stop = StartStop();
        if (!Core.OperationsDrained.IsCompleted || Cache.PendingKeyCount > 0)
        {
            _clock.Advance(TimeSpan.FromSeconds(5));
        }

        await stop.WaitAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>The router's dispose, as a provider runs it, with the clock left alone.</summary>
    public Task StartDispose()
    {
        _stopped = true;
        return Router.DisposeAsync().AsTask();
    }

    /// <summary>Starts the router's stop and leaves the clock alone.</summary>
    public Task StartStop(CancellationToken cancellationToken = default)
    {
        _stopped = true;
        return Router.StopAsync(cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_ownsCore && !_stopped)
        {
            Core.BeginStop();
            Core.CancelBackground();
            await Core.DrainAsync().WaitAsync(TestContext.Current.CancellationToken);
        }

        if (!_stopped)
        {
            Cache.Dispose();
            if (_ownsCore)
            {
                Core.DisposeResources();
            }
        }
    }

    private static CacheEpoch EpochOf(RoutedCache<Item> cache) => cache.Epoch;
}
