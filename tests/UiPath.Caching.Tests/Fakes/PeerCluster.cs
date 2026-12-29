using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Text;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>Real multilayer hash caches, one per node, over one stand-in for Redis that counts a hash's writes, with a bus that carries their events as JSON, as the wire does.</summary>
internal sealed class PeerCluster(TimeProvider? defaultClock = null) : IDisposable
{
    private readonly List<Node> _nodes = [];
    private readonly CacheEventFormatter _formatter = new();

    public Store Redis { get; } = new();

    /// <summary>When off, events wait in <see cref="Node.Published"/> for <see cref="Deliver"/>.</summary>
    public bool AutoDeliver { get; set; } = true;

    /// <summary>Takes each event as its node publishes it, before any delivery.</summary>
    public Action<Node, ICacheEvent>? Carry { get; set; }

    /// <summary>Whether each node has no broadcast, so it hears nothing and is told of nothing; read when the node is built.</summary>
    public bool NoBroadcast { get; set; }

    /// <summary>Whether each node's local tier cannot move a deadline in place, so a promotion stores its entry again; read when the node is built.</summary>
    public bool StoresAgain { get; set; }

    /// <summary>Whether each node's local tier is the library's own memory cache, with none of the hooks here; read when the node is built.</summary>
    public bool ListableLocal { get; set; }

    /// <summary>Makes the tokens of each node's local entries in place of the library's own factory; read when the node is built.</summary>
    public IChangeTokenFactory? Tokens { get; set; }

    /// <summary>Takes what each node logs; read when the node is built.</summary>
    public ILogger Logger { get; set; } = NullLogger.Instance;

    public Node Add(string name, bool peerFieldUpdates = true, int maxFields = 16, int maxBytes = 1024, bool monitorsConnection = false, Telemetry.RecordingTelemetryProvider? telemetry = null, TimeSpan? timeout = null, TimeProvider? clock = null, TimeSpan? repeatInvalidationAfter = null, bool shared = true, ICacheEntryFactory? entries = null, InMemoryRedisCacheOptions? options = null)
    {
        var node = new Node(this, name, peerFieldUpdates, maxFields, maxBytes, monitorsConnection, telemetry, timeout, clock ?? defaultClock ?? new ManualTimeProvider(DateTimeOffset.UnixEpoch), repeatInvalidationAfter, shared, entries, options);
        _nodes.Add(node);
        return node;
    }

    public void Deliver(Node to, ICacheEvent @event) =>
        to.Subject.OnNext(_formatter.Decode(_formatter.Encode(@event))!);

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }
    }

    private ValueTask<bool> Publish(Node from, ICacheEvent @event)
    {
        lock (from.Published)
        {
            from.Published.Add(@event);
        }

        Carry?.Invoke(from, @event);
        if (AutoDeliver)
        {
            foreach (var node in _nodes)
            {
                Deliver(node, @event);
            }
        }

        return new ValueTask<bool>(true);
    }

    internal sealed class Store
    {
        private readonly Lock _gate = new();
        private readonly Dictionary<string, Hash> _hashes = [];

        /// <summary>Whether a read comes with the hash's write count, as Redis returns the version field.</summary>
        public bool ReadsVersions { get; set; } = true;

        public int CountedWrites { get; private set; }

        /// <summary>Off, a counted write that creates the hash counts from one, as a node that draws no epoch does.</summary>
        public bool Epochs { get; set; } = true;

        public Func<long> NextEpoch { get; set; } = HashVersion.NewEpochSeed;

        public IDictionary<string, string?>? Fields()
        {
            lock (_gate)
            {
                return _hashes.Count == 0 ? null : new Dictionary<string, string?>(_hashes.Values.Single().Fields);
            }
        }

        public string Key()
        {
            lock (_gate)
            {
                return _hashes.Keys.Single();
            }
        }

        public long Version()
        {
            lock (_gate)
            {
                return _hashes.Values.Single().Version;
            }
        }

        public DateTimeOffset Expiration()
        {
            lock (_gate)
            {
                return _hashes.Values.Single().Expiration;
            }
        }

        /// <summary>A new deadline nobody is told of.</summary>
        public void SetExpirationQuietly(DateTimeOffset expiration)
        {
            lock (_gate)
            {
                _hashes.Values.Single().Expiration = expiration;
            }
        }

        /// <summary>A write nobody is told of: another node whose event this node does not get.</summary>
        public long WriteQuietly(params (string Field, string Value)[] fields)
        {
            lock (_gate)
            {
                var hash = _hashes.Values.Single();
                foreach (var (field, value) in fields)
                {
                    hash.Fields[field] = value;
                }

                return ++hash.Version;
            }
        }

        /// <summary>A hash one of whose fields no serializer reads, which nobody is told of.</summary>
        public void WriteUnreadableQuietly(string key)
        {
            lock (_gate)
            {
                _hashes[key] = new Hash { Unreadable = true };
            }
        }

        /// <summary>Removes the key only while it holds an unreadable field.</summary>
        public bool RemoveIfUnreadable(string key)
        {
            lock (_gate)
            {
                return _hashes.TryGetValue(key, out var hash) && hash.Unreadable && _hashes.Remove(key);
            }
        }

        public VersionedWrite Write(string key, IDictionary<string, string?> values, HashCacheEntryOptions options, PeerFieldLimits limits, bool counted, bool onlyIfAbsent = false)
        {
            lock (_gate)
            {
                if (onlyIfAbsent && _hashes.ContainsKey(key))
                {
                    return new VersionedWrite(false, 0, null, Existed: true);
                }

                var merge = options.SetOption == HashCacheSetOption.HashReplace;
                var found = _hashes.TryGetValue(key, out var hash) && merge;
                if (hash is null || !merge)
                {
                    hash = _hashes[key] = new Hash();
                }

                found = found && (!counted || hash.Version != 0);
                foreach (var (field, value) in values)
                {
                    hash.Fields[field] = value;
                }

                hash.Unreadable = false;
                hash.Expiration = options.ExpireTime ?? DateTimeOffset.MaxValue;
                if (options.Metadata is not null)
                {
                    hash.Metadata = options.Metadata;
                }

                if (!counted)
                {
                    return new VersionedWrite(true, 0, null, found);
                }

                CountedWrites++;
                if (hash.Version == 0 && Epochs)
                {
                    hash.Version = NextEpoch();
                }

                hash.Version++;
                var carried = values.ToDictionary(f => f.Key, f => (byte[]?)Encoding.UTF8.GetBytes(f.Value ?? string.Empty));
                var bytes = values.Sum(f => Encoding.UTF8.GetByteCount(f.Key) + Encoding.UTF8.GetByteCount(f.Value ?? string.Empty));
                var fits = merge && values.Count > 0 && values.Count <= limits.MaxFields && bytes <= limits.MaxBytes;
                return new VersionedWrite(true, hash.Version, fits ? carried : null, found);
            }
        }

        public VersionedWrite WriteUncounted(string key, IDictionary<string, string?> values, HashCacheEntryOptions options)
        {
            lock (_gate)
            {
                var written = Write(key, values, options, default, counted: false);
                _hashes[key].Version = 0;
                return written;
            }
        }

        public void RemoveFields(string key, string[] fields)
        {
            lock (_gate)
            {
                if (!_hashes.TryGetValue(key, out var hash))
                {
                    return;
                }

                hash.Version = 0;
                foreach (var field in fields)
                {
                    hash.Fields.Remove(field);
                }

                // Redis deletes a hash whose last field goes, and the count with it.
                if (hash.Fields.Count == 0)
                {
                    _hashes.Remove(key);
                }
            }
        }

        public void SetMetadata(IDictionary<string, string?> metadata)
        {
            lock (_gate)
            {
                _hashes.Values.Single().Metadata = metadata;
            }
        }

        public bool Remove(string key)
        {
            lock (_gate)
            {
                return _hashes.Remove(key);
            }
        }

        public ICacheEntry<IDictionary<string, string?>> Read(string key)
        {
            lock (_gate)
            {
                if (!_hashes.TryGetValue(key, out var hash))
                {
                    return new TestCacheEntry<IDictionary<string, string?>>();
                }

                if (hash.Unreadable)
                {
                    return new UnreadableEntry<IDictionary<string, string?>>(new TestCacheEntry<IDictionary<string, string?>>());
                }

                var entry = new TestCacheEntry<IDictionary<string, string?>>
                {
                    Value = new Dictionary<string, string?>(hash.Fields),
                    Expiration = hash.Expiration,
                    Metadata = hash.Metadata,
                };
                if (ReadsVersions && hash.Version > 0)
                {
                    HashVersions.Stamp<string>(entry, hash.Version, null);
                }

                return entry;
            }
        }

        private sealed class Hash
        {
            public Dictionary<string, string?> Fields { get; } = [];

            public long Version { get; set; }

            public bool Unreadable { get; set; }

            public DateTimeOffset Expiration { get; set; } = DateTimeOffset.MaxValue;

            public IDictionary<string, string?>? Metadata { get; set; }
        }
    }

    internal sealed class Node : IDisposable
    {
        private readonly Telemetry.RecordingTelemetryProvider _telemetry;

        public Node(PeerCluster cluster, string name, bool peerFieldUpdates, int maxFields, int maxBytes, bool monitorsConnection, Telemetry.RecordingTelemetryProvider? telemetry, TimeSpan? timeout, TimeProvider clock, TimeSpan? repeatInvalidationAfter = null, bool shared = true, ICacheEntryFactory? entries = null, InMemoryRedisCacheOptions? given = null)
        {
            Name = name;
            _telemetry = telemetry ?? new Telemetry.RecordingTelemetryProvider();
            var options = given ?? new InMemoryRedisCacheOptions { EntryFactory = entries, PeerFieldUpdates = peerFieldUpdates, PeerFieldUpdateMaxFields = maxFields, PeerFieldUpdateMaxBytes = maxBytes, ClearLocalOnReconnect = monitorsConnection ? false : null, RepeatInvalidationAfter = repeatInvalidationAfter };
            if (timeout is { } bound)
            {
                options.Timeout = bound;
            }

            var cacheOptions = new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = monitorsConnection, SourceUri = new Uri($"urn:node:{name}") };
            var inner = DispatchProxy.Create<IHashCache, PeerInner>();
            Inner = (PeerInner)(object)inner;
            Inner.Store = cluster.Redis;
            Inner.Limits = new PeerFieldLimits(maxFields, maxBytes);

            var events = new CacheEventFactory(Options.Create(cacheOptions));
            var tokens = cluster.Tokens ?? new ChangeTokenFactory<byte[]>(Options.Create(cacheOptions), new SystemJsonByteSerializerProxy(), NullLoggerFactory.Instance, Substitute.For<ICachingTelemetryProvider>());
            Topic = new NodeTopic(this, cluster);
            var provider = Substitute.For<ITopicProvider>();
            provider.Enabled.Returns(true);
            provider.Create(Arg.Any<TopicKey>()).Returns(Topic);
            var topics = Substitute.For<ITopicFactory>();
            topics.Get(Arg.Any<string?>()).Returns(cluster.NoBroadcast ? NullTopicProvider.Instance : provider);
            Cache = RunTables.Track(new MultilayerHashCache(
                shared ? KnownCacheProviderNames.InMemoryRedis : KnownCacheProviderNames.InMemory,
                shared ? inner : NullHashCache.Instance,
                LocalFactory(cluster, clock),
                tokens,
                topics,
                events,
                _telemetry,
                options,
                options,
                cacheOptions,
                NullDistributedLock.Instance,
                NullCachePolicyFactory.Instance,
                clock,
                cluster.Logger));
        }

        public string Name { get; }

        public MultilayerHashCache Cache { get; }

        public PeerInner Inner { get; }

        public KeyedSubject<ICacheEvent> Subject { get; } = new(NullLogger.Instance);

        public List<ICacheEvent> Published { get; } = [];

        public List<IObserver<ICacheEvent>> Subscribers { get; } = [];

        public List<IObserver<ICacheEvent>> Unsubscribed { get; } = [];

        /// <summary>Runs once, on the writing thread, as the token of the next local entry subscribes: before that entry commits.</summary>
        public Action? Subscribing { get; set; }

        /// <summary>Runs once, on the subscribing thread, before the next observer is subscribed to the node's topic.</summary>
        public Action? BeforeSubscribe { get; set; }

        /// <summary>Runs once, on the reading thread, after the next lookup in the local tier that finds its key.</summary>
        public Action? AfterLookup { get; set; }

        /// <summary>Runs once, before the next key leaves the local tier by a removal.</summary>
        public Action? BeforeRemove { get; set; }

        public int InnerReads => Inner.Reads;

        /// <summary>The node's local tier.</summary>
        public IMemoryCache Local { get; private set; } = null!;

        private NodeTopic Topic { get; }

        public async Task Settled()
        {
            await CachePeers.BackgroundSettled(Cache);
            await RunTables.RefreshesSettledAsync(Cache);
            Cache.FlushPeerRefreshMetrics();
        }

        public async Task Settled(int outcomes)
        {
            await Settled();
            await CachePeers.Reported(Cache, _telemetry!, outcomes);
        }

        public void Dispose()
        {
            Cache.Dispose();
            Subject.Dispose();
        }

        private IMemoryCacheFactory LocalFactory(PeerCluster cluster, TimeProvider clock)
        {
            if (cluster.ListableLocal)
            {
                return new PlainMemoryCacheFactory(this, clock);
            }

            return cluster.StoresAgain ? new StoringMemoryCacheFactory(this, clock) : new KeptMemoryCacheFactory(this, clock);
        }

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

        private sealed class PlainMemoryCacheFactory(Node node, TimeProvider clock) : IMemoryCacheFactory, IExtendsInPlace
        {
            private readonly MemoryCacheFactory _inner = new(clock, NullLoggerFactory.Instance);

            public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => node.Local = _inner.Get(memoryOptions);
        }

        private sealed class HookedMemoryCache(Node node, IMemoryCache inner) : IMemoryCache
        {
            public Microsoft.Extensions.Caching.Memory.ICacheEntry CreateEntry(object key) => inner.CreateEntry(key);

            public void Remove(object key)
            {
                if (node.BeforeRemove is { } before)
                {
                    node.BeforeRemove = null;
                    before();
                }

                inner.Remove(key);
            }

            public bool TryGetValue(object key, out object? value)
            {
                var found = inner.TryGetValue(key, out value);
                if (found && node.AfterLookup is { } after)
                {
                    node.AfterLookup = null;
                    after();
                }

                return found;
            }

            public void Dispose() => inner.Dispose();
        }

        // Takes one observer for all the entries of a cache, as the built-in topics do.
        private sealed class NodeTopic(Node node, PeerCluster cluster) : ITopic<ICacheEvent>, IDetachableTopic<ICacheEvent>
        {
            public TopicKey TopicKey { get; } = new("topic");

            public EventHandler? OnDisposed { get; set; }

            public IDisposable Subscribe(IObserver<ICacheEvent> observer)
            {
                if (node.BeforeSubscribe is { } before)
                {
                    node.BeforeSubscribe = null;
                    before();
                }

                lock (node.Subscribers)
                {
                    node.Subscribers.Add(observer);
                }

                var subscription = new RecordedSubscription(node, observer, node.Subject.Subscribe(observer));
                if (node.Subscribing is { } subscribing)
                {
                    node.Subscribing = null;
                    subscribing();
                }

                return subscription;
            }

            // A token subscribes, so the tests see it join and leave.
            public bool TryAttach(ITopicObserver<ICacheEvent> observer) => false;

            public void Detach(ITopicObserver<ICacheEvent> observer)
            {
            }

            public IDisposable? SubscribeAfterKeys(IObserver<ICacheEvent> observer)
            {
                lock (node.Subscribers)
                {
                    node.Subscribers.Add(observer);
                }

                return new RecordedSubscription(node, observer, node.Subject.SubscribeAfterKeys(observer));
            }

            public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => cluster.Publish(node, @event);

            public void Dispose()
            {
            }
        }

        private sealed class RecordedSubscription(Node node, IObserver<ICacheEvent> observer, IDisposable subscription) : IDisposable
        {
            private int _disposed;

            public void Dispose()
            {
                subscription.Dispose();
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                {
                    lock (node.Unsubscribed)
                    {
                        node.Unsubscribed.Add(observer);
                    }
                }
            }
        }
    }

    /// <summary>The inner tier of a node: a stand-in for the Redis hash cache, which proxies cannot be made to look like because its counting interface is internal.</summary>
    internal class PeerInner : DispatchProxy, ISpanKeyHashCache, IConnectionState, ISharedHashTier, IFrameTier
    {
        private volatile bool _connected = true;
        private int _reads;
        private int _countedWrites;
        private int _plainWrites;
        private int _askedMerges;

        public event EventHandler? OnConnectionFailed;

        public event EventHandler? OnConnectionRestored;

        public event EventHandler? OnReconnected
        {
            add
            {
                // Never raised by this fake.
            }

            remove
            {
                // Never raised by this fake.
            }
        }

        public Store Store { get; set; } = null!;

        public PeerFieldLimits Limits { get; set; }

        public TestSignal Changed { get; } = new();
        public AsyncTestSignal Changes { get; } = new();

        public int Reads => Volatile.Read(ref _reads);

        public int CountedWrites => Volatile.Read(ref _countedWrites);

        public int PlainWrites => Volatile.Read(ref _plainWrites);

        /// <summary>The plain writes that asked whether they found a hash.</summary>
        public int AskedMerges => Volatile.Read(ref _askedMerges);

        /// <summary>When set, a counted write waits for it before it reaches the store.</summary>
        public Task? Hold { get; set; }

        /// <summary>Asked for each fill, and with true for each removal, before it reaches the store: what it waits for, or null.</summary>
        public Func<bool, Task?>? Sending { get; set; }

        /// <summary>When set, a field removal waits for it before it reaches the store.</summary>
        public Task? RemoveHold { get; set; }

        /// <summary>When set, a read is counted at once and reaches the store once it completes.</summary>
        public Task? ReadHold { get; set; }

        /// <summary>When set, a held read takes the store's state at once and answers it once the hold completes, as a reply in flight does.</summary>
        public bool HeldReadSnapshots { get; set; }

        /// <summary>Read only by a node that monitors its connection.</summary>
        /// <summary>Stands for a Redis tier: it has met no windowed frame and keeps bounds.</summary>
        public bool MetWindowedFrame => false;

        public bool KeepsBounds => true;

        public TimeProvider? ObservedClock => null;

        public bool IsConnected
        {
            get => _connected;
            set
            {
                _connected = value;
                (value ? OnConnectionRestored : OnConnectionFailed)?.Invoke(this, EventArgs.Empty);
            }
        }

        /// <summary>When set, a write waits for the task it returns, if any, after it reached the store and before it answers.</summary>
        public Func<IDictionary<string, string?>, Task?>? AfterWrite { get; set; }

        /// <summary>When set, a write does not reach the store and answers that it was not written.</summary>
        public bool Refuses { get; set; }

        /// <summary>When set, says by its fields which write is refused, as <see cref="Refuses"/> refuses all.</summary>
        public Func<IDictionary<string, string?>, bool>? Refusing { get; set; }

        /// <summary>When set, hands up what it makes of each entry the store answers, as a tier that reads frames would.</summary>
        public Func<ICacheEntry<IDictionary<string, string?>>, ICacheEntry<IDictionary<string, string?>>>? Shape { get; set; }

        /// <summary>When set, a counted write reaches the store and is counted, yet answers that it was not written.</summary>
        public bool ReportsUnwritten { get; set; }

        /// <summary>When set, maps the version a counted write took to the one it answers with.</summary>
        public Func<long, long>? ReportsVersion { get; set; }

        /// <summary>When set, the fields an event carries do not decode.</summary>
        public bool FailsDecode { get; set; }

        /// <summary>When set, runs as an event's fields are decoded: the node has read its copy and not yet written the merge.</summary>
        public Action? Decoding { get; set; }

        void ISharedTier.Invalidated(CacheKey key)
        {
        }

        void ISharedTier.InvalidatedAll()
        {
        }

        IDisposable ISharedTier.DemandMaster() => NoMasterScope.Instance;

        public ValueTask<VersionedWrite> SetVersionedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, PeerFieldLimits limits, CancellationToken token = default) =>
            WriteVersionedAsync(cacheKey, values, options, limits, onlyIfAbsent: false, token);

        public ValueTask<VersionedWrite> FillVersionedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, PeerFieldLimits limits, bool counted, CancellationToken token = default) =>
            WriteVersionedAsync(cacheKey, values, options, limits, onlyIfAbsent: true, token, counted);

        public ValueTask<VersionedWrite> MergeUncountedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token)
        {
            Interlocked.Increment(ref _askedMerges);
            return new(WritePlainAsync(cacheKey.Name, Texts(values), options));
        }

        public ValueTask<bool> RemoveIfUnreadableAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token) => new(Store.RemoveIfUnreadable(cacheKey.Name));

        ValueTask<bool> ISpanKeyHashCache.RemoveFieldsAsync<T>(CacheKey cacheKey, string[] fields, CancellationToken token) =>
            RemoveFieldsAfter(cacheKey.Name, fields);

        public bool TryDecodeFields<T>(IReadOnlyDictionary<string, byte[]?> encoded, CachePolicy? policy, [MaybeNullWhen(false)] out Dictionary<string, T?> values)
        {
            Decoding?.Invoke();
            if (FailsDecode)
            {
                values = null;
                return false;
            }

            values = (Dictionary<string, T?>)(object)encoded.ToDictionary(f => f.Key, f => (string?)Encoding.UTF8.GetString(f.Value!));
            return true;
        }

        // The multilayer cache removes fields only through a span-key cache.
        ValueTask<T?> ISpanKeyHashCache.GetItemAsync<T>(Span<char> cacheKey, string field, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<ICacheEntry<IDictionary<string, T?>>> ISpanKeyHashCache.GetCacheEntryAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<bool> ISpanKeyHashCache.ContainsAsync<T>(Span<char> cacheKey, CancellationToken token) => throw new NotSupportedException();

        ValueTask<bool> ISpanKeyHashCache.SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<bool> ISpanKeyHashCache.SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, TimeSpan expiration, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<bool> ISpanKeyHashCache.SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<bool> ISpanKeyHashCache.SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetAsync<T>(Span<char> cacheKey, string[] fields, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<IDictionary<string, T?>> ISpanKeyHashCache.GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token) where T : default => throw new NotSupportedException();

        ValueTask<TimeSpan?> ISpanKeyHashCache.TimeToLiveAsync<T>(Span<char> cacheKey, CancellationToken token) => throw new NotSupportedException();

        ValueTask<DateTimeOffset?> ISpanKeyHashCache.ExpireTimeAsync<T>(Span<char> cacheKey, CancellationToken token) => throw new NotSupportedException();

        ValueTask<IDictionary<string, string?>?> ISpanKeyHashCache.GetMetadataAsync<T>(Span<char> cacheKey, CancellationToken token) => throw new NotSupportedException();

        ValueTask<ICacheEntry<IDictionary<string, T?>>> ISharedHashTier.ReadForAdoptionAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token)
            where T : default
        {
            var entry = ReadHold is { } hold ? ReadAfterAsync(hold, cacheKey.Name) : Task.FromResult(ReadStore(cacheKey.Name));
            Interlocked.Increment(ref _reads);
            Broadcast.OperationSignals.Shared.Completed();
            Changes.Pulse();
            Changed.Pulse();
            return new(entry.ContinueWith(static read => (ICacheEntry<IDictionary<string, T?>>)(object)read.Result, TaskScheduler.Default));
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod!.Name)
            {
                case "get_Name":
                    return "Redis";
                case "Dispose":
                    return null;
                case nameof(IHashCache.GetCacheEntryAsync):
                    var key = ((CacheKey)args![0]!).Name;
                    var read = ReadHold is { } hold
                        ? new ValueTask<ICacheEntry<IDictionary<string, string?>>>(ReadAfterAsync(hold, key))
                        : new ValueTask<ICacheEntry<IDictionary<string, string?>>>(ReadStore(key));
                    Interlocked.Increment(ref _reads);
                    Broadcast.OperationSignals.Shared.Completed();
                    Changes.Pulse();
                    Changed.Pulse();
                    return read;
                case nameof(IHashCache.SetMetadataAsync):
                    Store.SetMetadata((IDictionary<string, string?>)args![1]!);
                    return new ValueTask<bool>(true);
                case nameof(IHashCache.RefreshAsync):
                    return new ValueTask<bool>(true);
                case nameof(IHashCache.ExpireTimeAsync):
                    return new ValueTask<DateTimeOffset?>(Store.Expiration());
                case nameof(IHashCache.RemoveAsync):
                    var removed = ((CacheKey)args![0]!).Name;
                    return Sending?.Invoke(true) is { } landing ? new ValueTask<bool>(RemoveAfterAsync(landing, removed)) : new ValueTask<bool>(Store.Remove(removed));
                case nameof(IHashCache.SetAsync):
                    var plain = WritePlainAsync(((CacheKey)args![0]!).Name, (IDictionary<string, string?>)args[1]!, args.OfType<HashCacheEntryOptions>().Single());
                    return plain.IsCompletedSuccessfully ? new ValueTask<bool>(plain.Result.Written) : new ValueTask<bool>(plain.ContinueWith(static p => p.Result.Written, TaskScheduler.Default));
                default:
                    throw new NotSupportedException(targetMethod.Name);
            }
        }

        private static IDictionary<string, string?> Texts<T>(IDictionary<string, T?> values) =>
            values as IDictionary<string, string?> ?? values.ToDictionary(static v => v.Key, static v => v.Value?.ToString());

        private async Task<VersionedWrite> WritePlainAsync(string key, IDictionary<string, string?> values, HashCacheEntryOptions options)
        {
            Interlocked.Increment(ref _plainWrites);
            if (Refused(values))
            {
                return default;
            }

            var written = Store.WriteUncounted(key, values, options);
            if (AfterWrite?.Invoke(values) is { } after)
            {
                await after;
            }

            return written;
        }

        private bool Refused(IDictionary<string, string?> values) => Refuses || Refusing?.Invoke(values) == true;

        private async ValueTask<VersionedWrite> WriteVersionedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, PeerFieldLimits limits, bool onlyIfAbsent, CancellationToken token, bool counted = true)
        {
            Interlocked.Increment(ref _countedWrites);
            if (onlyIfAbsent && Sending?.Invoke(false) is { } landing)
            {
                await landing;
            }

            if (Hold is { } hold)
            {
                await hold.WaitAsync(token);
            }

            var texts = Texts(values);
            if (Refused(texts))
            {
                return default;
            }

            var written = Store.Write(cacheKey.Name, texts, options, limits, counted, onlyIfAbsent);
            if (AfterWrite?.Invoke(texts) is { } after)
            {
                await after.WaitAsync(token);
            }

            if (ReportsVersion is { } report)
            {
                written = written with { Version = report(written.Version) };
            }

            return ReportsUnwritten ? written with { Written = false } : written;
        }

        private async Task<bool> RemoveAfterAsync(Task landing, string key)
        {
            await landing;
            return Store.Remove(key);
        }

        private ValueTask<bool> RemoveFieldsAfter(string key, string[] fields)
        {
            if (RemoveHold is not { } hold)
            {
                Store.RemoveFields(key, fields);
                return new ValueTask<bool>(true);
            }

            return new ValueTask<bool>(LaterAsync());

            async Task<bool> LaterAsync()
            {
                await hold;
                Store.RemoveFields(key, fields);
                return true;
            }
        }

        private ICacheEntry<IDictionary<string, string?>> ReadStore(string key) =>
            Store.Read(key) is var entry && Shape is { } shape ? shape(entry) : entry;

        private async Task<ICacheEntry<IDictionary<string, string?>>> ReadAfterAsync(Task hold, string key)
        {
            var snapshot = HeldReadSnapshots ? ReadStore(key) : null;
            await hold;
            return snapshot ?? ReadStore(key);
        }
    }
}
