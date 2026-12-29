using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>Hosts of the in-memory provider, one per node; with broadcast on, their events travel over a topic in this process.</summary>
internal sealed class MemoryOnlyNodes(ManualTimeProvider clock) : IDisposable
{
    private readonly List<Node> _nodes = [];

    public Node Add(string name, bool broadcast = false, Action<InMemoryCacheOptions>? configure = null, TimeProvider? ownClock = null)
    {
        var node = new Node(this, name, ownClock ?? clock, broadcast, configure);
        _nodes.Add(node);
        return node;
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }
    }

    internal sealed class Node : ITopicProvider, ITopicFactory, IConnectionState
    {
        private readonly MemoryOnlyNodes _nodes;
        private readonly Dictionary<string, NodeTopic> _topics = [with(StringComparer.Ordinal)];
        private readonly ServiceProvider _services;

        public Node(MemoryOnlyNodes nodes, string name, TimeProvider clock, bool broadcast, Action<InMemoryCacheOptions>? configure)
        {
            _nodes = nodes;
            Name = name;
            var services = new ServiceCollection().AddSingleton(clock).AddLogging().AddSingleton<ICachingTelemetryProvider>(Telemetry);
            if (broadcast)
            {
                services.AddSingleton<ITopicFactory>(_ => this).AddSingleton<ICacheEventFactory, CacheEventFactory>().AddSingleton<IChangeTokenFactory, ChangeTokenFactory<byte[]>>();
            }

            _services = services.AddCaching(
                b => b.AddMemory(o =>
                {
                    o.BroadcastEnable = broadcast;
                    configure?.Invoke(o);
                }),
                o =>
                {
                    o.KeyNamespace = "mf";
                    o.SourceUri = new Uri($"urn:node:{name}");
                }).BuildServiceProvider();
            var factory = _services.GetRequiredService<ICacheFactory>();
            Cache = factory.CreateCache(KnownCacheProviderNames.InMemory);
            Hashes = factory.CreateHashCache(KnownCacheProviderNames.InMemory);
        }

        public event EventHandler? OnConnectionFailed
        {
            add => _ = value;
            remove => _ = value;
        }

        public event EventHandler? OnConnectionRestored
        {
            add => _ = value;
            remove => _ = value;
        }

        public event EventHandler? OnReconnected
        {
            add => _ = value;
            remove => _ = value;
        }

        public string Name { get; }

        public ICache Cache { get; }

        public IHashCache Hashes { get; }

        public RecordingTelemetryProvider Telemetry { get; } = new();

        public bool Enabled => true;

        public bool IsConnected { get; set; } = true;

        /// <summary>Runs once, inside the next subscription of an observer of the whole topic, before it is subscribed.</summary>
        public Action? BeforeWatch { get; set; }

        /// <summary>As <see cref="BeforeWatch"/>, inside the next subscription of an entry that is being stored.</summary>
        public Action? BeforeEntry { get; set; }

        public ICollection<TopicKey> Keys => [];

        public IEnumerable<string> ProviderNames => [Name];

        public ITopic<ICacheEvent> Create(TopicKey topicKey) => TopicOf(topicKey);

        public void Remove(TopicKey topicKey)
        {
        }

        public ITopicProvider Get(string? providerName = null) => this;

        public void AddProvider(ITopicProvider provider)
        {
        }

        /// <summary>Tells every observer of the node that events were lost.</summary>
        public void Lose()
        {
            foreach (var topic in Topics())
            {
                topic.Subject.Invalidate(MissedEventsReason.Lost);
            }
        }

        public void Dispose() => _services.Dispose();

        private NodeTopic TopicOf(TopicKey key)
        {
            lock (_topics)
            {
                if (!_topics.TryGetValue(key.Name, out var topic))
                {
                    _topics[key.Name] = topic = new NodeTopic(this, key);
                }

                return topic;
            }
        }

        private NodeTopic[] Topics()
        {
            lock (_topics)
            {
                return [.. _topics.Values];
            }
        }

        private sealed class NodeTopic(Node node, TopicKey key) : ITopic<ICacheEvent>
        {
            public KeyedSubject<ICacheEvent> Subject { get; } = new(NullLogger.Instance);

            public TopicKey TopicKey => key;

            public EventHandler? OnDisposed { get; set; }

            public IDisposable Subscribe(IObserver<ICacheEvent> observer)
            {
                if (observer is TopicWatcher && node.BeforeWatch is { } before)
                {
                    node.BeforeWatch = null;
                    before();
                }

                if (observer is not TopicWatcher && node.BeforeEntry is { } storing)
                {
                    node.BeforeEntry = null;
                    storing();
                }

                return Subject.Subscribe(observer);
            }

            public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default)
            {
                foreach (var peer in node._nodes._nodes)
                {
                    peer.TopicOf(key).Subject.OnNext(@event);
                }

                return new(true);
            }

            public void Dispose()
            {
            }
        }
    }
}
