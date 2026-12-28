using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Primitives;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>Real multilayer caches, one per node, over one shared stand-in for Redis, with a bus that carries their events as JSON, as the wire does.</summary>
internal sealed class CachePeers(TimeProvider? defaultClock = null) : IDisposable
{
    private static readonly FieldInfo BackgroundField = typeof(MultilayerCacheBase).GetField("_background", BindingFlags.Instance | BindingFlags.NonPublic)!;

    private readonly List<Node> _nodes = [];
    private readonly CacheEventFormatter _formatter = new();

    internal interface IScanningCache : ICache, IPrefixScanTier;

    public SharedStore Store { get; } = new();

    /// <summary>Whether the nodes' inner tier leaves remove tombstones, so a fill is told how long its generator ran.</summary>
    public bool Fenced { get; set; }

    /// <summary>When off, events wait in <see cref="Node.Published"/> for <see cref="Deliver(Node, ICacheEvent)"/>.</summary>
    public bool AutoDeliver { get; set; } = true;

    /// <summary>Takes each event as its node publishes it, before any delivery.</summary>
    public Action<Node, ICacheEvent>? Carry { get; set; }

    /// <summary>Whether each node's inner tier hands back expired copies with a miss, read when the node is built.</summary>
    public bool StaleCopies { get; set; }

    /// <summary>Whether each node's local tier is the library's own memory cache, which lists its keys, with none of the hooks here; read when the node is built.</summary>
    public bool ListableLocal { get; set; }

    /// <summary>Whether each node has no broadcast, so it hears nothing and is told of nothing; read when the node is built.</summary>
    public bool NoBroadcast { get; set; }

    /// <summary>Whether each node's local tier cannot move a deadline in place, so a promotion stores its entry again; read when the node is built.</summary>
    public bool StoresAgain { get; set; }

    /// <summary>Whether each node's inner tier lists the store's keys by their start, read when the node is built.</summary>
    public bool Scans { get; set; }

    /// <summary>Whether each node's inner tier stamps its writes and takes a replay, read when the node is built.</summary>
    public bool Replays { get; set; }

    /// <summary>The horizon of each node's inner tier, read when the node is built.</summary>
    public TimeSpan ReplayHorizon { get; set; } = TimeSpan.FromSeconds(50);

    /// <summary>Makes the horizon of each node added after this throw when read, as a tier does that must connect to say.</summary>
    public bool ReplayHorizonThrows { get; set; }

    /// <summary>The clock each node's inner tier reports as its observed clock and measures the bounds of expired copies on; plain copies when null.</summary>
    public TimeProvider? StaleClock { get; set; }

    /// <summary>Whether each node has a null <see cref="CacheOptions.SourceUri"/>, read when the node is built.</summary>
    public bool NoSourceUri { get; set; }

    public Node Add(string name, InMemoryRedisCacheOptions? options = null, RecordingTelemetryProvider? telemetry = null, TimeProvider? clock = null, TimeProvider? localClock = null, ICachePolicyFactory? policies = null, Func<IChangeTokenFactory, IChangeTokenFactory>? tokens = null, bool shared = true, ILogger? logger = null)
    {
        clock ??= defaultClock ?? new ManualTimeProvider(localClock?.GetUtcNow() ?? DateTimeOffset.UnixEpoch);
        var node = new Node(this, name, options ?? new InMemoryRedisCacheOptions(), telemetry, clock, localClock ?? defaultClock ?? clock, policies, tokens, shared, logger);
        _nodes.Add(node);
        return node;
    }

    public void Deliver(Node to, ICacheEvent @event) =>
        to.Subject.OnNext(_formatter.Decode(_formatter.Encode(@event))!);

    /// <summary>Hands the event to one observer only, as a dispatch that took its observers before a later one subscribed does.</summary>
    public void Deliver(IObserver<ICacheEvent> to, ICacheEvent @event) =>
        to.OnNext(_formatter.Decode(_formatter.Encode(@event))!);

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }
    }

    /// <summary>Waits until <paramref name="telemetry"/> holds <paramref name="outcomes"/> kept, discarded or dropped keys in all, flushing as it waits: the refresher ends a key's run just before it counts the key.</summary>
    internal static async Task Reported(MultilayerCacheBase cache, RecordingTelemetryProvider telemetry, int outcomes)
    {
        cache.FlushPeerRefreshMetrics();
        await telemetry.Changes.WaitUntil(() => Outcomes(telemetry) >= outcomes);
    }

    internal static BackgroundWrites BackgroundOf(MultilayerCacheBase cache) => (BackgroundWrites)BackgroundField.GetValue(cache)!;

    internal static Task BackgroundSettled(MultilayerCacheBase cache) =>
        ((BackgroundWrites)BackgroundField.GetValue(cache)!).WhenIdleAsync().WaitAsync(TestContext.Current.CancellationToken);

    /// <summary>Whether a background write of <paramref name="key"/> is in flight, as a peer refresh's keep checks it: false once the write promoted its entry and left its turn.</summary>
    internal static bool WriteInFlight(MultilayerCacheBase cache, string key) =>
        ((BackgroundWrites)BackgroundField.GetValue(cache)!).WriteInFlight(key);

    internal static async Task Until(Func<bool> condition)
    {
        var changed = OperationSignals.Shared.WhenAsync(condition);
        if (!changed.IsCompleted)
        {
            RunTables.ObserveCompletions();
        }
        await changed.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        condition().Should().BeTrue();
    }

    private static double Outcomes(RecordingTelemetryProvider telemetry) =>
        telemetry.Metrics.Where(m => m.Name is "uipath.caching.peer_refresh.kept" or "uipath.caching.peer_refresh.discarded" or "uipath.caching.peer_refresh.dropped").Sum(m => m.Value);

    private ValueTask<bool> Publish(Node from, ICacheEvent @event)
    {
        lock (from.Published)
        {
            from.Published.Add(@event);
        }

        Carry?.Invoke(from, @event);
        from.OnPublish?.Invoke();
        if (from.PublishRefused)
        {
            return new ValueTask<bool>(false);
        }

        if (AutoDeliver)
        {
            foreach (var node in _nodes)
            {
                Deliver(node, @event);
            }
        }

        return from.PublishGate is { } gate ? new(gate) : new(true);
    }

    /// <summary>A write or removal the inner tier was asked to send again.</summary>
    internal sealed record ReplayCall(string Key, bool Removal, object? Value, DateTimeOffset Expiration, long Stamp, ushort Random);

    internal sealed class SharedStore
    {
        /// <summary>What a key holds when no serializer reads its bytes.</summary>
        public static object Unreadable { get; } = new();

        public AsyncTestSignal Changes { get; } = new();

        public ConcurrentDictionary<string, object?> Values { get; } = new(StringComparer.Ordinal);

        /// <summary>The lifetime a read reports for a key, from the read; an hour for a key not listed.</summary>
        public ConcurrentDictionary<string, TimeSpan> Remaining { get; } = new(StringComparer.Ordinal);

        /// <summary>The expired copy a miss of the key hands back, with its logical expiration and the end of its window.</summary>
        public ConcurrentDictionary<string, (object? Value, DateTimeOffset Logical, DateTimeOffset Until)> Stale { get; } = new(StringComparer.Ordinal);

        /// <summary>A write nobody is told of.</summary>
        public void WriteQuietly(string key, object? value) => Values[key] = value;

        /// <summary>A removal nobody is told of.</summary>
        public void RemoveQuietly(string key) => Values.TryRemove(key, out _);
    }

    internal sealed class Node : IDisposable
    {
        private readonly List<(int Count, TaskCompletionSource Done)> _evictionWaiters = [];
        private readonly RecordingTelemetryProvider _telemetry;
        private int _evicted;

        public Node(CachePeers peers, string name, InMemoryRedisCacheOptions options, RecordingTelemetryProvider? telemetry, TimeProvider clock, TimeProvider localClock, ICachePolicyFactory? policies = null, Func<IChangeTokenFactory, IChangeTokenFactory>? customTokens = null, bool shared = true, ILogger? logger = null)
        {
            Name = name;
            _telemetry = telemetry ?? new RecordingTelemetryProvider();
            var cacheOptions = new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = true, SourceUri = peers.NoSourceUri ? null : new Uri($"urn:node:{name}") };
            var inner = peers.Scans ? DispatchProxy.Create<IScanningCache, NodeInner>() : DispatchProxy.Create<ICache, NodeInner>();
            Inner = (NodeInner)(object)inner;
            Inner.Store = peers.Store;
            Inner.Clock = clock;
            Inner.Fenced = peers.Fenced;
            Inner.GivesStaleCopies = peers.StaleCopies;
            Inner.Replays = peers.Replays;
            Inner.Horizon = peers.ReplayHorizon;
            Inner.HorizonThrows = peers.ReplayHorizonThrows;
            Inner.ObservedClock = peers.StaleClock;

            var events = new CacheEventFactory(Options.Create(cacheOptions));
            IChangeTokenFactory tokens = new ChangeTokenFactory<byte[]>(Options.Create(cacheOptions), new SystemJsonByteSerializerProxy(), NullLoggerFactory.Instance, Substitute.For<ICachingTelemetryProvider>());
            tokens = customTokens?.Invoke(tokens) ?? tokens;
            Topic = new NodeTopic(this, peers);
            var provider = Substitute.For<ITopicProvider>();
            provider.Enabled.Returns(true);
            provider.Create(Arg.Any<TopicKey>()).Returns(Topic);
            var topics = Substitute.For<ITopicFactory>();
            topics.Get(Arg.Any<string?>()).Returns(peers.NoBroadcast ? NullTopicProvider.Instance : provider);
            Cache = RunTables.Track(new MultilayerCache(
                shared ? KnownCacheProviderNames.InMemoryRedis : KnownCacheProviderNames.InMemory,
                shared ? inner : NullCache.Instance,
                LocalFactory(peers, localClock),
                tokens,
                topics,
                events,
                _telemetry,
                options,
                options,
                cacheOptions,
                NullDistributedLock.Instance,
                policies ?? NullCachePolicyFactory.Instance,
                clock,
                logger ?? NullLogger.Instance));
        }

        public string Name { get; }

        public MultilayerCache Cache { get; }

        public NodeInner Inner { get; }

        public KeyedSubject<ICacheEvent> Subject { get; } = new(NullLogger.Instance);

        public List<ICacheEvent> Published { get; } = [];

        /// <summary>When set, the node's topic reports every event as not published.</summary>
        public bool PublishRefused { get; set; }

        /// <summary>Runs inside every event the node publishes, before it is delivered.</summary>
        public Action? OnPublish { get; set; }

        /// <summary>When set, a publish awaits this reply after delivering its event.</summary>
        public Task<bool>? PublishGate { get; set; }

        /// <summary>Every observer that subscribed to the node's topic, in order: the change tokens of its local entries.</summary>
        public List<IObserver<ICacheEvent>> Subscribers { get; } = [];

        /// <summary>Every observer that ended its subscription, in order.</summary>
        public List<IObserver<ICacheEvent>> Unsubscribed { get; } = [];

        /// <summary>Runs once, on the subscribing thread, before the next observer is subscribed to the node's topic.</summary>
        public Action? BeforeSubscribe { get; set; }

        /// <summary>Whether any entry took a change token of its own: none does while one observer hears the topic for all of them.</summary>
        public bool TookTokens
        {
            get
            {
                lock (Subscribers)
                {
                    return Subscribers.Exists(observer => observer is ICacheChangeToken);
                }
            }
        }

        /// <summary>The node's local tier.</summary>
        public IMemoryCache Local { get; private set; } = null!;

        /// <summary>When set, removing a key from the local tier throws.</summary>
        public bool RemoveThrows { get; set; }

        /// <summary>Runs once, before the next key leaves the local tier by a removal.</summary>
        public Action? BeforeRemove { get; set; }

        /// <summary>Runs on the writing thread before an entry of the local tier commits, with its key, after the cache wired its token.</summary>
        public Action<string>? BeforeCommit { get; set; }

        /// <summary>When set, every eviction callback of the local tier waits for it, so a test decides when a leaving is heard.</summary>
        public ManualResetEventSlim? EvictionGate { get; set; }

        /// <summary>Runs on the writing thread right after an entry of the local tier commits, with its key, before the cache keeps its fail-safe value.</summary>
        public Action<string>? AfterCommit { get; set; }

        /// <summary>Runs once, as the next fail-safe value is committed to the local tier.</summary>
        public Action? BeforeKept { get; set; }

        private NodeTopic Topic { get; }

        /// <summary>Completes once the local tier has run the eviction callbacks of <paramref name="count"/> entries: it runs them on the pool, after the entry is replaced or removed.</summary>
        public Task Evicted(int count)
        {
            lock (_evictionWaiters)
            {
                if (_evicted >= count)
                {
                    return Task.CompletedTask;
                }

                var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _evictionWaiters.Add((count, done));
                return done.Task;
            }
        }

        public async Task Settled()
        {
            await BackgroundSettled(Cache);
            await RunTables.RefreshesSettledAsync(Cache);
            Cache.FlushPeerRefreshMetrics();
        }

        /// <summary>Settles once the refresher has reported <paramref name="outcomes"/> keys since the node started.</summary>
        public async Task Settled(int outcomes)
        {
            await Settled();
            await Reported(Cache, _telemetry!, outcomes);
        }

        public void Dispose()
        {
            Cache.Dispose();
            Subject.Dispose();
        }

        private IMemoryCacheFactory LocalFactory(CachePeers peers, TimeProvider clock)
        {
            if (peers.ListableLocal)
            {
                return peers.StoresAgain ? new PlainStoringMemoryCacheFactory(this, clock) : new PlainMemoryCacheFactory(this, clock);
            }

            return peers.StoresAgain ? new StoringMemoryCacheFactory(this, clock) : new KeptMemoryCacheFactory(this, clock);
        }

        private void OnEvicted()
        {
            lock (_evictionWaiters)
            {
                _evicted++;
                _evictionWaiters.RemoveAll(waiter => waiter.Count <= _evicted && waiter.Done.TrySetResult());
            }
        }

        // Its entries hand a moved deadline to the memory cache's own, so a promotion moves it in place as with the library's factory.
        private sealed class KeptMemoryCacheFactory(Node node, TimeProvider clock) : IMemoryCacheFactory, IExtendsInPlace
        {
            private readonly MemoryCacheFactory _inner = new(clock, NullLoggerFactory.Instance);

            public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => node.Local = new HookedMemoryCache(node, _inner.Get(memoryOptions));
        }

        private sealed class StoringMemoryCacheFactory(Node node, TimeProvider clock) : IMemoryCacheFactory
        {
            private readonly MemoryCacheFactory _inner = new(clock, NullLoggerFactory.Instance);

            public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => node.Local = new HookedMemoryCache(node, _inner.Get(memoryOptions));
        }

        // As the library's own factory, whose caches move a deadline in place.
        private sealed class PlainMemoryCacheFactory(Node node, TimeProvider clock) : IMemoryCacheFactory, IExtendsInPlace
        {
            private readonly MemoryCacheFactory _inner = new(clock, NullLoggerFactory.Instance);

            public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => node.Local = _inner.Get(memoryOptions);
        }

        private sealed class PlainStoringMemoryCacheFactory(Node node, TimeProvider clock) : IMemoryCacheFactory
        {
            private readonly MemoryCacheFactory _inner = new(clock, NullLoggerFactory.Instance);

            public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => node.Local = _inner.Get(memoryOptions);
        }

        private sealed class HookedMemoryCache(Node node, IMemoryCache inner) : IMemoryCache
        {
            public Microsoft.Extensions.Caching.Memory.ICacheEntry CreateEntry(object key) => new HookedEntry(node, inner.CreateEntry(key));

            public void Remove(object key)
            {
                if (node.RemoveThrows)
                {
                    throw new InvalidOperationException("remove failed");
                }

                if (node.BeforeRemove is { } before)
                {
                    node.BeforeRemove = null;
                    before();
                }

                inner.Remove(key);
            }

            public bool TryGetValue(object key, out object? value) => inner.TryGetValue(key, out value);

            public void Dispose() => inner.Dispose();
        }

        private sealed class HookedEntry(Node node, Microsoft.Extensions.Caching.Memory.ICacheEntry inner) : Microsoft.Extensions.Caching.Memory.ICacheEntry
        {
            public object Key => inner.Key;

            public object? Value
            {
                get => inner.Value;
                set => inner.Value = value;
            }

            public DateTimeOffset? AbsoluteExpiration
            {
                get => inner.AbsoluteExpiration;
                set => inner.AbsoluteExpiration = value;
            }

            public TimeSpan? AbsoluteExpirationRelativeToNow
            {
                get => inner.AbsoluteExpirationRelativeToNow;
                set => inner.AbsoluteExpirationRelativeToNow = value;
            }

            public TimeSpan? SlidingExpiration
            {
                get => inner.SlidingExpiration;
                set => inner.SlidingExpiration = value;
            }

            public IList<IChangeToken> ExpirationTokens => inner.ExpirationTokens;

            public IList<PostEvictionCallbackRegistration> PostEvictionCallbacks => inner.PostEvictionCallbacks;

            public CacheItemPriority Priority
            {
                get => inner.Priority;
                set => inner.Priority = value;
            }

            public long? Size
            {
                get => inner.Size;
                set => inner.Size = value;
            }

            public void Dispose()
            {
                if (inner.Key is string key)
                {
                    node.BeforeCommit?.Invoke(key);
                }
                else if (node.BeforeKept is { } kept)
                {
                    node.BeforeKept = null;
                    kept();
                }

                foreach (var registration in inner.PostEvictionCallbacks)
                {
                    var callback = registration.EvictionCallback;
                    registration.EvictionCallback = (key, value, reason, state) =>
                    {
                        node.EvictionGate?.Wait();
                        callback?.Invoke(key, value, reason, state);
                        node.OnEvicted();
                    };
                }

                inner.Dispose();
                if (inner.Key is string committed)
                {
                    node.AfterCommit?.Invoke(committed);
                }
            }
        }

        // Over the library's own subject, so it tells its observers in the order the built-in topics promise: a node whose local tier is the library's memory cache keeps one observer for all its entries, as it does over those topics.
        private sealed class NodeTopic(Node node, CachePeers peers) : ITopic<ICacheEvent>, IDetachableTopic<ICacheEvent>
        {
            public TopicKey TopicKey { get; } = new("topic");

            public EventHandler? OnDisposed { get; set; }

            public IDisposable Subscribe(IObserver<ICacheEvent> observer)
            {
                Subscribing();
                lock (node.Subscribers)
                {
                    node.Subscribers.Add(observer);
                }

                return new Recorded(node, observer, node.Subject.Subscribe(observer));
            }

            // A token subscribes, so the tests see it join and leave.
            public bool TryAttach(ITopicObserver<ICacheEvent> observer) => false;

            public void Detach(ITopicObserver<ICacheEvent> observer)
            {
            }

            public IDisposable? SubscribeAfterKeys(IObserver<ICacheEvent> observer)
            {
                if (observer is ITopicObserver<ICacheEvent>)
                {
                    return null;
                }

                Subscribing();
                lock (node.Subscribers)
                {
                    node.Subscribers.Add(observer);
                }

                return new Recorded(node, observer, node.Subject.SubscribeAfterKeys(observer));
            }

            public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => peers.Publish(node, @event);

            public void Dispose()
            {
            }

            private void Subscribing()
            {
                if (node.BeforeSubscribe is { } before)
                {
                    node.BeforeSubscribe = null;
                    before();
                }
            }
        }

        private sealed class Recorded(Node node, IObserver<ICacheEvent> observer, IDisposable subscription) : IDisposable
        {
            public void Dispose()
            {
                subscription.Dispose();
                lock (node.Unsubscribed)
                {
                    node.Unsubscribed.Add(observer);
                }
            }
        }
    }

    /// <summary>The inner tier of a node over the shared store: counts its reads, can hold or fail them, and reports a connection state the test sets.</summary>
    internal class NodeInner : DispatchProxy, IConnectionState, ISharedTier, IMigrationCache, IStampedTier, IFillManyTier, IFencedFillTier, IFrameTier, IStaleCopyTier, IReplayTier, IAnchoredTier
    {
        private static readonly MethodInfo ReadOne = typeof(NodeInner).GetMethod(nameof(ReadOneAsync), BindingFlags.Instance | BindingFlags.NonPublic)!;
        private static readonly MethodInfo ReadMany = typeof(NodeInner).GetMethod(nameof(ReadManyAsync), BindingFlags.Instance | BindingFlags.NonPublic)!;
        private static readonly MethodInfo WriteMany = typeof(NodeInner).GetMethod(nameof(WriteAll), BindingFlags.Static | BindingFlags.NonPublic)!;
        private static readonly MethodInfo FillOne = typeof(NodeInner).GetMethod(nameof(FillOneAsync), BindingFlags.Instance | BindingFlags.NonPublic)!;

        private readonly AsyncLocal<bool> _masterDemanded = new();
        private readonly ConcurrentQueue<bool> _readsOnMaster = new();
        private readonly ConcurrentQueue<int> _batchSizes = new();
        private volatile bool _connected = true;
        private int _connectedReads;
        private int _viewReads;
        private Action? _viewed;
        private int _openScopes;
        private Task? _afterNextRead;
        private int _singleReads;
        private int _batchReads;
        private int _fills;
        private int _fillBatches;

        public event EventHandler? OnConnectionFailed;

        public event EventHandler? OnConnectionRestored;

        public event EventHandler? OnReconnected
        {
            add { /* Expected: this fake never raises the event. */ }
            remove { /* Expected: nothing to detach. */ }
        }

        public SharedStore Store { get; set; } = null!;
        public TimeProvider Clock { get; set; } = null!;

        public bool Fenced { get; set; }

        public bool GivesStaleCopies { get; set; }

        /// <summary>Whether the tier stamps its writes and takes a replay; read when the node is built.</summary>
        public bool Replays { get; set; }

        /// <summary>The longest a note may wait; reading it throws while <see cref="HorizonThrows"/> is set, as it does for a tier that must connect to say.</summary>
        public TimeSpan Horizon
        {
            get => HorizonThrows ? throw new InvalidOperationException("The horizon needs the connection.") : field;
            set;
        } = TimeSpan.FromSeconds(50);

        public bool HorizonThrows { get; set; }

        /// <summary>Runs when a set reaches no store because <see cref="WritesFail"/> is set.</summary>
        public Action? OnWriteFailed { get; set; }

        public WriteStampClock? StampClock { get; set; }

        public ReplayView ReplayView { get; set; } = ReplayView.None;

        /// <summary>The stamp of a write made now; zero while the node writes none.</summary>
        public long Stamp { get; set; }

        /// <summary>Takes the stamp of a write from a clock when set, in place of <see cref="Stamp"/>.</summary>
        public Func<long>? StampNow { get; set; }

        /// <summary>How many times the node list was read for a drain.</summary>
        public int ViewReads => Volatile.Read(ref _viewReads);

        /// <summary>Runs inside the read of the node list for a drain.</summary>
        public Func<Task>? OnReadView { get; set; }

        /// <summary>The answer of a replay; written unless set.</summary>
        /// <summary>An exception a replay throws before anything is sent, as a value the serializer refuses does.</summary>
        public Func<ReplayCall, Exception?>? ReplayThrows { get; set; }

        public Func<ReplayCall, ReplayAnswer> Answer { get; set; } = static _ => ReplayAnswer.Written;

        /// <summary>When set, a replay waits for it before it reaches the store, so a test holds the drain and opens it.</summary>
        public Task ReplayGate { get; set; } = Task.CompletedTask;

        /// <summary>Whether this tier takes the anchor of a write, which sends a layered set down its anchored branch; only the single-key set is made.</summary>
        public bool TakesAnchor { get; set; }

        bool IAnchoredTier.TakesAnchor => TakesAnchor;

        /// <summary>Every replay the tier was asked for, in order.</summary>
        public ConcurrentQueue<ReplayCall> Replayed { get; } = [];

        /// <summary>When set, a set reaches no store and answers false, as a write that failed does.</summary>
        public bool WritesFail { get; set; }

        /// <summary>When set, a removal reaches no store and answers false.</summary>
        public bool RemovesFail { get; set; }

        /// <summary>While set, a single-key set waits for it before it reaches the store.</summary>
        public Task? BeforeWrite { get; set; }

        /// <summary>What a scan of the store throws, while set.</summary>
        public Exception? ScanFails { get; set; }

        /// <summary>Run once a scan has listed the store, before its first page is handed over.</summary>
        public Func<Task>? AfterScan { get; set; }

        /// <summary>The prefix of every scan asked for, in order.</summary>
        public ConcurrentQueue<string> Scanned { get; } = [];

        /// <summary>The number of keys of every batch removal, in order.</summary>
        public ConcurrentQueue<int> RemovedBatches { get; } = [];

        /// <summary>What the checked removal of an expired copy throws, while set.</summary>
        public Exception? DropFails { get; set; }

        public TimeProvider? ObservedClock { get; set; }

        /// <summary>The generator age each fill that was told one carried, in order.</summary>
        public ConcurrentQueue<TimeSpan> GeneratorAges { get; } = [];

        /// <summary>Whether a fill of the key finds a tombstone written after its generator started.</summary>
        public Func<CacheKey, bool>? RemovedWhileLoading { get; set; }

        public Func<CacheKey, (long GraceMilliseconds, TimeSpan? Remaining)?>? ReadTombstone { get; set; }

        bool IFencedFillTier.IsFenced => Fenced;

        public TestSignal Changed { get; } = new();

        public AsyncTestSignal Changes { get; } = new();

        public int SingleReads => Volatile.Read(ref _singleReads);

        /// <summary>While <see cref="RecordsPolicies"/> is set, each call that took a policy, in order: the member and the policy instance it was given.</summary>
        public ConcurrentQueue<(string Call, CachePolicy? Policy)> Policies { get; } = new();

        /// <summary>Whether calls are recorded in <see cref="Policies"/>; off by default, so tests that measure allocations measure the cache.</summary>
        public bool RecordsPolicies { get; set; }

        public int BatchReads => Volatile.Read(ref _batchReads);

        /// <summary>The keys a fill command reached, whether it wrote them or found them held.</summary>
        public int Fills => Volatile.Read(ref _fills);

        /// <summary>The batch fill commands, each of which reached one or more keys.</summary>
        public int FillBatches => Volatile.Read(ref _fillBatches);

        public int[] BatchSizes => [.. _batchSizes];

        /// <summary>Per read, in order: whether it ran inside <see cref="ISharedTier.DemandMaster"/>.</summary>
        public bool[] ReadsOnMaster => [.. _readsOnMaster];

        /// <summary>When set, a read waits for it before it reads its flags, as a command sent after the read's first await does.</summary>
        public Task? BeforeFlags { get; set; }

        /// <summary>When set, a read waits for it before it reaches the store.</summary>
        public Task? Hold { get; set; }

        /// <summary>When set, a held read does not observe its cancellation, as a Redis command in flight does not.</summary>
        public bool HoldIgnoresCancellation { get; set; }

        public bool ReadThrows { get; set; }

        /// <summary>The token of the latest single-key read.</summary>
        public CancellationToken LastSingleReadToken { get; private set; }

        /// <summary>When set, the next single-key read waits for it after it has read the store, then answers with what it read.</summary>
#pragma warning disable S2292 // The backing field is exchanged through Interlocked.
        public Task? AfterNextRead
        {
            get => _afterNextRead;
            set => _afterNextRead = value;
        }
#pragma warning restore S2292

        /// <summary>Answers <see cref="ICache.RefreshAsync{T}(CacheKey, DateTimeOffset, CachePolicy, CancellationToken)"/> with the key and expiration it was asked; unset, the call is not supported.</summary>
        public Func<CacheKey, DateTimeOffset, Task<bool>>? OnRefresh { get; set; }

        /// <summary>What <see cref="IMigrationCache.WriteAsync{T}"/> and <see cref="IMigrationCache.DeleteAsync{T}"/> answer, once they have applied a committed one to the store.</summary>
        public StoreOutcome MigrationOutcome { get; set; } = StoreOutcome.Committed;

        /// <summary>What <see cref="IMigrationCache.TryCreateAsync{T}"/> answers whatever the store holds, when set.</summary>
        public AddOutcome? CreateOutcome { get; set; }

        /// <summary>When set, a migration write or delete waits for it before it answers.</summary>
        public Task? MigrationGate { get; set; }

        /// <summary>Asked for each fill, and with true for each removal, before it reaches the store: what it waits for, or null.</summary>
        public Func<bool, Task?>? Sending { get; set; }

        /// <summary>When set, a removal waits for it before it reaches the store.</summary>
        public Task? RemoveHold { get; set; }

        /// <summary>When set, a conditional write runs it before it compares.</summary>
        public Func<Task>? BeforeStampedWrite { get; set; }

        /// <summary>When set, a write reaches the store and then waits for it before it answers.</summary>
        public Task? AfterWrite { get; set; }

        /// <summary>When set, the reply to a compare-and-set for strings.</summary>
        public Task<ChangeResult<string>>? ChangeGate { get; set; }

        /// <summary>When set, a set-if-changed waits for it after it reached the store and before it answers.</summary>
        public Task? AfterChange { get; set; }

        /// <summary>Runs with the key as a read of the store has read it.</summary>
        public Action<string>? DuringRead { get; set; }

        /// <summary>Runs with the key as a fill reaches the store.</summary>
        public Action<string>? DuringFill { get; set; }

        /// <summary>Runs with the key as the removal of an expired copy reaches the store.</summary>
        public Action<string>? DuringDrop { get; set; }

        /// <summary>For each removal of an expired copy, whether the token it was given was already cancelled.</summary>
        public ConcurrentQueue<bool> DropTokensCancelled { get; } = new();

        /// <summary>How many times the connection state was read.</summary>
        public int ConnectedReads => Volatile.Read(ref _connectedReads);

        /// <summary>Stands for a Redis tier: it has met no windowed frame and keeps bounds.</summary>
        public bool MetWindowedFrame => false;

        public bool KeepsBounds => true;

        public bool IsConnected
        {
            get
            {
                Interlocked.Increment(ref _connectedReads);
                return _connected;
            }
            set
            {
                _connected = value;
                (value ? OnConnectionRestored : OnConnectionFailed)?.Invoke(this, EventArgs.Empty);
            }
        }

        /// <summary>How many handlers wait for a view.</summary>
        public int ViewHandlers => _viewed?.GetInvocationList().Length ?? 0;

        /// <summary>Tells the node a view was taken, as the scheduled read of the node list does.</summary>
        public void RaiseView() => _viewed?.Invoke();

        long IReplayTier.NoteStampNow() => StampNow?.Invoke() ?? Stamp;

        Task IReplayTier.ReadViewAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _viewReads);
            return OnReadView?.Invoke() ?? Task.CompletedTask;
        }

        IDisposable IReplayTier.OnView(Action handler)
        {
            _viewed += handler;
            return new ViewHandle(this, handler);
        }

        async ValueTask<ReplayAnswer> IReplayTier.ReplaySetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, long stamp, CancellationToken cancellationToken)
            where T : default
        {
            var call = new ReplayCall(cacheKey.Name, false, value, expiration, stamp, 0);
            if (ReplayThrows?.Invoke(call) is { } failure)
            {
                throw failure;
            }

            await ReplayGate;
            Replayed.Enqueue(call);
            return Answer(call);
        }

        async ValueTask<ReplayAnswer> IReplayTier.ReplayRemoveAsync(CacheKey cacheKey, long stamp, ushort random, CancellationToken cancellationToken)
        {
            var call = new ReplayCall(cacheKey.Name, true, null, default, stamp, random);
            await ReplayGate;
            Replayed.Enqueue(call);
            return Answer(call);
        }

        ValueTask<bool> IAnchoredTier.SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
            where T : default
        {
            if (WritesFail)
            {
                OnWriteFailed?.Invoke();
                return new ValueTask<bool>(false);
            }

            Store.Values[cacheKey.Name] = value;
            Store.Changes.Pulse();
            return AfterWrite is { } after ? new ValueTask<bool>(after.ContinueWith(static _ => true, TaskScheduler.Default)) : new ValueTask<bool>(true);
        }

        ValueTask<bool> IAnchoredTier.SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
            where T : default =>
            throw new NotSupportedException();

        ValueTask<bool> IAnchoredTier.TryAddAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
            where T : default =>
            throw new NotSupportedException();

        ValueTask<FillResult<T>> IAnchoredTier.TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
            where T : default =>
            ((ICache)(object)this).TryFillAsync(cacheKey, value, expiration, policy, token);

        ValueTask<FillResult<T>> IAnchoredTier.TryFillAfterAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, TimeSpan generatorElapsed, CachePolicy? policy, CancellationToken token)
            where T : default =>
            ((IFencedFillTier)this).TryFillAfterAsync(cacheKey, value, expiration, generatorElapsed, policy, token);

        ValueTask<FillResult<T>[]> IAnchoredTier.TryFillManyAsync<T>(KeyValuePair<CacheKey, T?>[] entries, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, TimeSpan? generatorElapsed, CancellationToken token)
            where T : default =>
            throw new NotSupportedException();

        ValueTask<ChangeResult<T>> IAnchoredTier.SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
            where T : default =>
            throw new NotSupportedException();

        ValueTask<StampedWrite> IAnchoredTier.WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, object? stamp, CancellationToken token)
            where T : default =>
            throw new NotSupportedException();

        /// <summary>The read of a caller that can adopt a copy: only it gets the expired copies of <see cref="SharedStore.Stale"/>.</summary>
        async ValueTask<ICacheEntry<T?>> IStaleCopyTier.GetCacheEntryOrStaleAsync<T>(CacheKey cacheKey, CachePolicy policy, CancellationToken token)
            where T : default
        {
            Record(nameof(IStaleCopyTier.GetCacheEntryOrStaleAsync), policy);
            return (await ReadOneStampedAsync<T>(cacheKey, token, stale: true)).Entry;
        }

        /// <summary>The checked removal of an expired copy: only <see cref="SharedStore.Stale"/> holds one, so a live value stays.</summary>
        ValueTask IStaleCopyTier.DropStaleCopyAsync<T>(CacheKey cacheKey, CancellationToken token)
        {
            Record(nameof(IStaleCopyTier.DropStaleCopyAsync), null);
            DropTokensCancelled.Enqueue(token.IsCancellationRequested);
            if (DropFails is { } failure)
            {
                throw failure;
            }

            DuringDrop?.Invoke(cacheKey.Name);
            Store.Stale.TryRemove(cacheKey.Name, out _);
            return default;
        }

        async ValueTask<SnapshotRead<T>> IMigrationCache.ReadSnapshotAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token)
            where T : default
        {
            Record(nameof(IMigrationCache.ReadSnapshotAsync), policy);
            var entry = await ReadOneAsync<T>(cacheKey, token);
            return entry.Found ? new SnapshotRead<T>(SnapshotOutcome.Found, entry) : new SnapshotRead<T>(SnapshotOutcome.Absent, null);
        }

        ValueTask<FillResult<T>> IFencedFillTier.TryFillAfterAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, TimeSpan generatorElapsed, CachePolicy? policy, CancellationToken token)
            where T : default
        {
            Record(nameof(IFencedFillTier.TryFillAfterAsync), policy);
            GeneratorAges.Enqueue(generatorElapsed);
            return RemovedDuringFill(cacheKey, generatorElapsed) ? new(new FillResult<T>(FillOutcome.Removed, default)) : FillOneAsync(cacheKey, value);
        }

        async ValueTask<(SnapshotRead<T> Snapshot, object? Stamp)> IStampedTier.ReadStampedAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token)
        {
            Record(nameof(IStampedTier.ReadStampedAsync), policy);
            var (entry, seen) = await ReadOneStampedAsync<T>(cacheKey, token);
            if (ReferenceEquals(seen, SharedStore.Unreadable))
            {
                // What the read saw is what it stamps, whatever lands while its answer is held.
                return (new SnapshotRead<T>(SnapshotOutcome.Unreadable, null), new Seen(seen));
            }

            return entry.Found && Store.Values.TryGetValue(cacheKey.Name, out var held)
                ? (new SnapshotRead<T>(SnapshotOutcome.Found, entry), new Seen(held))
                : (new SnapshotRead<T>(SnapshotOutcome.Absent, null), null);
        }

        bool IStampedTier.Holds<T>(object? stamp, T? value, CachePolicy? policy)
            where T : default =>
            stamp is Seen seen && Equals(seen.Value, value);

        async ValueTask<StampedWrite> IStampedTier.WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, object? stamp, CancellationToken token)
            where T : default
        {
            Record(nameof(IStampedTier.WriteIfStampAsync), policy);
            if (BeforeStampedWrite is { } before)
            {
                await before();
            }

            var won = stamp is Seen seen
                ? Store.Values.TryUpdate(cacheKey.Name, value, seen.Value)
                : Store.Values.TryAdd(cacheKey.Name, value);
            Store.Changes.Pulse();
            return won ? StampedWrite.Won : StampedWrite.Lost;
        }

        async ValueTask<FillResult<T>[]> IFillManyTier.TryFillManyAsync<T>(KeyValuePair<CacheKey, T?>[] entries, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token, TimeSpan? generatorElapsed)
            where T : default
        {
            Record(nameof(IFillManyTier.TryFillManyAsync), policy);
            Interlocked.Increment(ref _fillBatches);
            if (generatorElapsed is { } age)
            {
                GeneratorAges.Enqueue(age);
            }

            await (Sending?.Invoke(false) ?? Task.CompletedTask);
            var results = new FillResult<T>[entries.Length];
            for (var i = 0; i < entries.Length; i++)
            {
                results[i] = RemovedDuringFill(entries[i].Key, generatorElapsed) ? new FillResult<T>(FillOutcome.Removed, default) : FillOneAsync(entries[i].Key, entries[i].Value).AsTask().Result;
            }

            return results;
        }

        async ValueTask<StoreOutcome> IMigrationCache.WriteAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
            where T : default
        {
            if (MigrationGate is { } gate)
            {
                await gate;
            }

            if (MigrationOutcome == StoreOutcome.Committed)
            {
                Store.Values[cacheKey.Name] = value;
                Store.Changes.Pulse();
                await (AfterWrite ?? Task.CompletedTask);
            }

            return MigrationOutcome;
        }

        ValueTask<AddOutcome> IMigrationCache.TryCreateAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
            where T : default
        {
            var added = CreateOutcome != AddOutcome.NotSent && Store.Values.TryAdd(cacheKey.Name, value);
            return ValueTask.FromResult(CreateOutcome ?? (added ? AddOutcome.Added : AddOutcome.Exists));
        }

        async ValueTask<StoreOutcome> IMigrationCache.DeleteAsync<T>(CacheKey cacheKey, CancellationToken token)
        {
            if (MigrationGate is { } gate)
            {
                await gate;
            }

            if (MigrationOutcome == StoreOutcome.Committed)
            {
                Store.Values.TryRemove(cacheKey.Name, out _);
            }

            return MigrationOutcome;
        }

        void ISharedTier.Invalidated(CacheKey key)
        {
        }

        void ISharedTier.InvalidatedAll()
        {
        }

        IDisposable ISharedTier.DemandMaster()
        {
            _masterDemanded.Value = true;
            Interlocked.Increment(ref _openScopes);
            return new MasterScope(this);
        }

        [System.Diagnostics.CodeAnalysis.SuppressMessage("Reliability", "CA2012:Use ValueTasks correctly", Justification = "DispatchProxy returns the ValueTask boxed to the proxied call, which awaits it once.")]
        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            try
            {
                RecordPolicy(targetMethod!, args);
                switch (targetMethod!.Name)
                {
                    case "get_Name":
                        return "Redis";
                    case "Dispose":
                        return null;
                    case nameof(IPrefixScanTier.ScanNamesAsync):
                        return Scan((string)args![0]!);
                    case nameof(ICache.GetCacheEntryAsync):
                        return ReadOne.MakeGenericMethod(targetMethod.GetGenericArguments()).Invoke(this, [args![0], args[2]]);
                    case nameof(ICache.GetCacheEntriesAsync):
                        return ReadMany.MakeGenericMethod(targetMethod.GetGenericArguments()).Invoke(this, [args![0], args[2]]);
                    case nameof(ICache.SetAsync) when WritesFail:
                        OnWriteFailed?.Invoke();
                        return new ValueTask<bool>(false);
                    case nameof(ICache.RemoveAsync) when RemovesFail:
                        return new ValueTask<bool>(false);
                    case nameof(ICache.SetAsync) when BeforeWrite is { } before && args![0] is CacheKey key:
                        return new ValueTask<bool>(WriteAfterAsync(before, key, args[1]));
                    case nameof(ICache.SetAsync) when args![0] is CacheKey key:
                        Store.Values[key.Name] = args[1];
                        Store.Changes.Pulse();
                        return AfterWrite is { } after ? new ValueTask<bool>(after.ContinueWith(static _ => true, TaskScheduler.Default)) : new ValueTask<bool>(true);
                    case nameof(ICache.SetIfChangedAsync) when targetMethod.ReturnType == typeof(ValueTask<ChangeResult<string>>) && ChangeGate is { } change:
                        return new ValueTask<ChangeResult<string>>(change);
                    case nameof(ICache.SetIfChangedAsync) when targetMethod.ReturnType == typeof(ValueTask<ChangeResult<string>>):
                        return Change(((CacheKey)args![0]!).Name, (string?)args[1]);
                    case nameof(ICache.TryFillAsync) when targetMethod.ReturnType == typeof(ValueTask<FillResult<string>>):
                        // The common shape without reflection, so a test that measures allocations measures the cache.
                        return FillString((CacheKey)args![0]!, (string?)args[1]);
                    case nameof(ICache.TryFillAsync):
                        return FillOne.MakeGenericMethod(targetMethod.GetGenericArguments()).Invoke(this, [args![0], args[1]]);
                    case nameof(ICache.SetAsync):
                        WriteMany.MakeGenericMethod(targetMethod.GetGenericArguments()).Invoke(null, [Store, args[0]]);
                        return AfterWrite is { } written ? new ValueTask<bool>(written.ContinueWith(static _ => true, TaskScheduler.Default)) : new ValueTask<bool>(true);
                    case nameof(ICache.TryAddAsync):
                        return new ValueTask<bool>(AddAsync(((CacheKey)args![0]!).Name, args[1]));
                    case nameof(ICache.RefreshAsync) when OnRefresh is { } refresh && args![1] is DateTimeOffset expiration:
                        return new ValueTask<bool>(refresh((CacheKey)args[0]!, expiration));
                    case nameof(ICache.RemoveAsync) when args![0] is CacheKey key:
                        return RemoveAfter([key]);
                    case nameof(ICache.RemoveAsync):
                        RemovedBatches.Enqueue(((CacheKey[])args[0]!).Length);
                        return RemoveAfter((CacheKey[])args[0]!);
                    default:
                        throw new NotSupportedException(targetMethod.Name);
                }
            }
            finally
            {
                OperationSignals.Shared.Completed();
            }
        }

        private static void WriteAll<T>(SharedStore store, KeyValuePair<CacheKey, T?>[] values)
        {
            foreach (var (key, value) in values)
            {
                store.Values[key.Name] = value;
                store.Changes.Pulse();
            }
        }

        // Lands at once, and answers after AfterChange.
        private ValueTask<ChangeResult<string>> Change(string key, string? value)
        {
            ChangeOutcome outcome;
            while (true)
            {
                if (!Store.Values.TryGetValue(key, out var current))
                {
                    if (Store.Values.TryAdd(key, value))
                    {
                        outcome = ChangeOutcome.Filled;
                        break;
                    }
                }
                else if (Store.Values.TryUpdate(key, value, current))
                {
                    outcome = Equals(current, value) ? ChangeOutcome.Unchanged : ChangeOutcome.Replaced;
                    break;
                }
            }

            var changed = new ChangeResult<string>(outcome, value);
            return AfterChange is { } after ? new(after.ContinueWith(_ => changed, TaskScheduler.Default)) : new(changed);
        }

        private async Task<bool> AddAsync(string key, object? value)
        {
            var added = Store.Values.TryAdd(key, value);
            await (AfterWrite ?? Task.CompletedTask);
            return added;
        }

        private void Record(string call, CachePolicy? policy)
        {
            if (RecordsPolicies)
            {
                Policies.Enqueue((call, policy));
            }
        }

        private void RecordPolicy(MethodInfo method, object?[]? args)
        {
            if (!RecordsPolicies)
            {
                return;
            }

            var index = Array.FindIndex(method.GetParameters(), static p => p.ParameterType == typeof(CachePolicy));
            if (index >= 0)
            {
                Policies.Enqueue((method.Name, (CachePolicy?)args![index]));
            }
        }

        private TestCacheEntry<T?> EntryFor<T>(SharedStore store, CacheKey key)
        {
            if (!store.Values.TryGetValue(key.Name, out var value) || ReferenceEquals(value, SharedStore.Unreadable))
            {
                return new TestCacheEntry<T?> { Expiration = DateTimeOffset.MinValue, Found = false };
            }

            var remaining = store.Remaining.TryGetValue(key.Name, out var left) ? left : TimeSpan.FromHours(1);
            return new TestCacheEntry<T?> { Value = (T?)value, Expiration = Clock.ToDateTimeOffset(remaining), Found = true };
        }

        private ValueTask<FillResult<string>> FillString(CacheKey key, string? value) =>
            Sending?.Invoke(false) is { } wait ? FillStringLaterAsync(wait, key, value) : FillStringNow(key, value);

        private async ValueTask<FillResult<string>> FillStringLaterAsync(Task wait, CacheKey key, string? value)
        {
            await wait;
            return await FillStringNow(key, value);
        }

        private ValueTask<FillResult<string>> FillStringNow(CacheKey key, string? value)
        {
            Interlocked.Increment(ref _fills);
            DuringFill?.Invoke(key.Name);
            if (!Store.Values.TryAdd(key.Name, value))
            {
                if (ReferenceEquals(Store.Values[key.Name], SharedStore.Unreadable))
                {
                    return new(new FillResult<string>(FillOutcome.Unreadable, null));
                }

                var remaining = Store.Remaining.TryGetValue(key.Name, out var left) ? left : TimeSpan.FromHours(1);
                return new(new FillResult<string>(FillOutcome.Existed, (string?)Store.Values[key.Name], Clock.ToDateTimeOffset(remaining)));
            }

            Store.Changes.Pulse();
            return AfterWrite is { } after
                ? new(after.ContinueWith(static _ => new FillResult<string>(FillOutcome.Added, null), TaskScheduler.Default))
                : new(new FillResult<string>(FillOutcome.Added, null));
        }

        private bool RemovedDuringFill(CacheKey key, TimeSpan? elapsed) =>
            RemovedWhileLoading?.Invoke(key) == true
            || (ReadTombstone?.Invoke(key) is { } tombstone
                && TombstoneValue.Judge(tombstone.GraceMilliseconds, tombstone.Remaining, elapsed is { } age ? (long)Math.Ceiling(age.TotalMilliseconds) : null) != TombstoneVerdict.Replace);

        private ValueTask<FillResult<T>> FillOneAsync<T>(CacheKey key, T? value)
        {
            Interlocked.Increment(ref _fills);
            DuringFill?.Invoke(key.Name);
            // A write when the key is absent, as the store's NX is; one that finds it answers with the stored value.
            if (!Store.Values.TryAdd(key.Name, value))
            {
                if (ReferenceEquals(Store.Values[key.Name], SharedStore.Unreadable))
                {
                    return new(new FillResult<T>(FillOutcome.Unreadable, default));
                }

                var remaining = Store.Remaining.TryGetValue(key.Name, out var left) ? left : TimeSpan.FromHours(1);
                return new(new FillResult<T>(FillOutcome.Existed, (T?)Store.Values[key.Name], Clock.ToDateTimeOffset(remaining)));
            }

            Store.Changes.Pulse();
            var added = new FillResult<T>(FillOutcome.Added, default);
            return AfterWrite is { } after ? new(after.ContinueWith(_ => added, TaskScheduler.Default)) : new(added);
        }

        private async Task<bool> WriteAfterAsync(Task before, CacheKey key, object? value)
        {
            await before;
            Store.Values[key.Name] = value;
            Store.Changes.Pulse();
            return true;
        }

        private async IAsyncEnumerable<CacheKey[]> Scan(string namePrefix)
        {
            Scanned.Enqueue(namePrefix);
            await Task.CompletedTask;
            if (ScanFails is { } failure)
            {
                throw failure;
            }

            var pages = Store.Values.Keys.Where(k => k.StartsWith(namePrefix, StringComparison.Ordinal)).Select(CacheKey.Verbatim).Chunk(500).ToList();
            if (AfterScan is { } scanned)
            {
                await scanned();
            }

            foreach (var page in pages)
            {
                yield return page;
            }
        }

        private ValueTask<bool> RemoveAfter(CacheKey[] keys)
        {
            return (Sending?.Invoke(true) ?? RemoveHold) is { } hold ? new ValueTask<bool>(RemoveLaterAsync(hold)) : new ValueTask<bool>(Remove());

            async Task<bool> RemoveLaterAsync(Task held)
            {
                await held;
                return Remove();
            }

            bool Remove()
            {
                var removed = false;
                foreach (var each in keys)
                {
                    removed |= Store.Values.TryRemove(each.Name, out _);
                }

                // Redis answers a removal of an absent key as done.
                return removed || this is IScanningCache;
            }
        }

        private async ValueTask<ICacheEntry<T?>> ReadOneAsync<T>(CacheKey key, CancellationToken token) => (await ReadOneStampedAsync<T>(key, token)).Entry;

        private async ValueTask<(ICacheEntry<T?> Entry, object? Held)> ReadOneStampedAsync<T>(CacheKey key, CancellationToken token, bool stale = false)
        {
            // The hold is chosen before the count a test waits on.
            var (hold, ignoresCancellation) = (Hold, HoldIgnoresCancellation);
            LastSingleReadToken = token;
            Interlocked.Increment(ref _singleReads);
            Changed.Pulse();
            Changes.Pulse();
            OperationSignals.Shared.Completed();
            await BeforeReadAsync(hold, ignoresCancellation, token);
            ICacheEntry<T?> entry = EntryFor<T>(Store, key);
            if (stale && GivesStaleCopies && !entry.Found && Store.Stale.TryGetValue(key.Name, out var copy))
            {
                entry = StaleMissOf(entry, copy);
            }

            Store.Values.TryGetValue(key.Name, out var held);
            DuringRead?.Invoke(key.Name);
            Changed.Pulse();
            if (Interlocked.Exchange(ref _afterNextRead, null) is { } afterRead)
            {
                Changes.Pulse();
                OperationSignals.Shared.Completed();
                await afterRead;
            }

            return (entry, held);
        }

        /// <summary>The miss with the copy, built with bounds on <see cref="ObservedClock"/> when one is set.</summary>
        private StaleMiss<T> StaleMissOf<T>(ICacheEntry<T?> miss, (object? Value, DateTimeOffset Logical, DateTimeOffset Until) copy)
        {
            if (ObservedClock is not { } clock)
            {
                return new StaleMiss<T>(new CacheEntryFactory().Create((T?)copy.Value, copy.Logical), miss, copy.Logical, copy.Until, default);
            }

            var observed = ObservedBounds.From(clock, clock.GetTimestamp(), copy.Logical - clock.GetUtcNow(), copy.Until - copy.Logical);
            return new StaleMiss<T>(CacheEntryFactory.CreateObserved((T?)copy.Value, copy.Logical, observed), miss, copy.Logical, copy.Until, observed);
        }

        private async ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> ReadManyAsync<T>(CacheKey[] keys, CancellationToken token)
        {
            // The hold is chosen before the count a test waits on.
            var (hold, ignoresCancellation) = (Hold, HoldIgnoresCancellation);
            Interlocked.Increment(ref _batchReads);
            Changes.Pulse();
            _batchSizes.Enqueue(keys.Length);
            await BeforeReadAsync(hold, ignoresCancellation, token);
            return [.. keys.Select(k => KeyValuePair.Create<CacheKey, ICacheEntry<T?>>(k, EntryFor<T>(Store, k)))];
        }

        private async Task BeforeReadAsync(Task? hold, bool ignoresCancellation, CancellationToken token)
        {
            if (BeforeFlags is { } before)
            {
                await before.WaitAsync(token);
            }

            _readsOnMaster.Enqueue(_masterDemanded.Value && Volatile.Read(ref _openScopes) != 0);
            if (hold is not null)
            {
                await (ignoresCancellation ? hold : hold.WaitAsync(token));
            }

            if (ReadThrows)
            {
                throw new InvalidOperationException("read failed");
            }
        }

        private sealed record Seen(object? Value);

        private sealed class ViewHandle(NodeInner owner, Action handler) : IDisposable
        {
            public void Dispose() => owner._viewed -= handler;
        }

        private sealed class MasterScope(NodeInner inner) : IDisposable
        {
            private int _disposed;

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                {
                    inner._masterDemanded.Value = false;
                    Interlocked.Decrement(ref inner._openScopes);
                }
            }
        }
    }
}
