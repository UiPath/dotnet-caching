using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using StackExchange.Redis;
using UiPath.Caching.Broadcast;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;
using static UiPath.Caching.Tests.Redis.EntryFrameReadIntegrationTests;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A node over a real Redis for the tests of monotonic bounds: frames are written raw, the commands are recorded, and layered caches can be built over any <see cref="ICache"/>.</summary>
internal sealed class FrameHarness : IAsyncDisposable
{
    public static readonly TimeSpan Window = TimeSpan.FromSeconds(60);
    public static readonly TimeSpan Long = TimeSpan.FromMinutes(10);

    /// <summary>The logical life of a windowed frame: the server counts it on real time, so it is long enough that a stalled test cannot use it up, and the fake clock passes it in one step.</summary>
    public static readonly TimeSpan Life = TimeSpan.FromMinutes(5);

    /// <summary>A step of the fake clock past <see cref="Life"/> that the step back of 10 seconds in <see cref="StepBackThenAdvance"/> does not undo.</summary>
    public static readonly TimeSpan Passed = Life + TimeSpan.FromSeconds(5);

    /// <summary>The TTL the server is left to count after the step: inside the window, so the frame has no logical life.</summary>
    public static readonly TimeSpan Left = Window - TimeSpan.FromSeconds(4);

    /// <summary>Wide enough for the real time a test takes, narrower than the window.</summary>
    public static readonly TimeSpan Slack = TimeSpan.FromSeconds(30);

    private readonly ServiceProvider _provider;
    private readonly ConnectionMultiplexer _mux;
    private readonly ConnectionMultiplexer _admin;
    private readonly List<LayeredNode> _nodes = [];

    private FrameHarness(ServiceProvider provider, ConnectionMultiplexer mux, ConnectionMultiplexer admin, ManualTimeProvider time, CommandLog log, bool scripts)
    {
        _provider = provider;
        _mux = mux;
        _admin = admin;
        Time = time;
        Log = log;
        ScriptsOn = scripts;
    }

    public ManualTimeProvider Time { get; }

    public CommandLog Log { get; }

    public bool ScriptsOn { get; }

    public ICacheFactory Factory => _provider.GetRequiredService<ICacheFactory>();

    public RedisCache Redis => (RedisCache)Factory.CreateCache(KnownCacheProviderNames.Redis);

    /// <summary>The layered cache of the provider, with a local maximum of one hour.</summary>
    public ICache Layered => Factory.CreateCache(KnownCacheProviderNames.InMemoryRedis);

    public IDatabase Db => _admin.GetDatabase();

    public static async Task<FrameHarness> StartAsync(RedisContainerFixture fixture, Scripts scripts, Action<RedisCacheOptions>? redis = null, Action<InMemoryRedisCacheOptions>? layered = null)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        if (scripts == Scripts.On)
        {
            Assert.SkipUnless(fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7, "The read script needs EVAL_RO and PEXPIRETIME.");
        }

        var admin = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var time = new ManualTimeProvider(fixture.TimeOrigin);
        var log = new CommandLog();
        var collection = new ServiceCollection().AddSingleton<TimeProvider>(time).AddSingleton<IRedisConnector>(new TestConnector(mux, log));
        var provider = collection
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o =>
                    {
                        o.ReadScriptsEnabled = scripts == Scripts.On;
                        redis?.Invoke(o);
                    });
                    b.AddInMemoryRedis(o =>
                    {
                        o.LocalMaxExpiration = TimeSpan.FromHours(1);
                        layered?.Invoke(o);
                    });
                },
                o => o.KeyNamespace = "fb" + Guid.NewGuid().ToString("N")[..10])
            .BuildServiceProvider();
        return new FrameHarness(provider, mux, admin, time, log, scripts == Scripts.On);
    }

    /// <summary>Counts each read transaction once, along with each standalone value read and read script.</summary>
    public static int ReadSends(List<string> commands)
    {
        var sends = 0;
        var inTransaction = false;
        var transactionRead = false;
        foreach (var command in commands)
        {
            switch (command)
            {
                case "MULTI":
                    inTransaction = true;
                    transactionRead = false;
                    break;
                case "EXEC" when inTransaction:
                    if (transactionRead)
                    {
                        sends++;
                    }

                    inTransaction = false;
                    break;
                case "GET" or "MGET" or "EVAL_RO" or "EVALSHA_RO" when inTransaction:
                    transactionRead = true;
                    break;
                case "GET" or "MGET" or "EVAL_RO" or "EVALSHA_RO":
                    sends++;
                    break;
            }
        }

        return sends;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        await _provider.DisposeAsync();
        await _mux.DisposeAsync();
        await _admin.DisposeAsync();
    }

    /// <summary>A key whose raw Redis key is known.</summary>
    public async Task<(CacheKey Key, RedisKey Raw)> KeyAsync()
    {
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{{id}}}{id}";
        (await Redis.SetAsync(key, "seed", Long, TestContext.Current.CancellationToken)).Should().BeTrue();
        return (key, RedisTestKeys.Keys(_admin, $"*{id}").Single());
    }

    /// <summary>A frame with a window of 60 seconds and a TTL of that window and <see cref="Life"/>, whose frame expiration is far ahead: <see cref="Life"/> of logical life.</summary>
    public Task StoreWindowedAsync(RedisKey raw, string value) => StoreFrameAsync(raw, value, TimeSpan.FromHours(1), Window + Life);

    /// <summary>As <see cref="StoreWindowedAsync"/>, for a command hook that cannot await.</summary>
    public void StoreWindowed(RedisKey raw, string value)
    {
        var bytes = EntryFrame.Write(((IByteCodecCache)Redis).Encode(value, null), Time.GetUtcNow() + TimeSpan.FromHours(1), Window, null);
        Db.StringSet(raw, bytes).Should().BeTrue();
        Db.KeyExpire(raw, Window + Life).Should().BeTrue();
    }

    public async Task StoreFrameAsync(RedisKey raw, string value, TimeSpan life, TimeSpan keyTtl)
    {
        var bytes = EntryFrame.Write(((IByteCodecCache)Redis).Encode(value, null), Time.GetUtcNow() + life, Window, null);
        (await Db.StringSetAsync(raw, bytes)).Should().BeTrue();
        (await Db.KeyExpireAsync(raw, keyTtl)).Should().BeTrue();
    }

    public async Task StorePlainAsync(RedisKey raw, string value, TimeSpan keyTtl)
    {
        (await Db.StringSetAsync(raw, ((IByteCodecCache)Redis).Encode(value, null))).Should().BeTrue();
        (await Db.KeyExpireAsync(raw, keyTtl)).Should().BeTrue();
    }

    /// <summary>The server counts the TTL on real time: this is the passage of the seconds that only the fake clock saw.</summary>
    public async Task LeaveServerAsync(RedisKey raw, TimeSpan left) => (await Db.KeyExpireAsync(raw, left)).Should().BeTrue();

    /// <summary>Moves the UTC clock back before any time passes, then lets <paramref name="passed"/> pass on both clocks.</summary>
    public void StepBackThenAdvance(TimeSpan passed)
    {
        Time.StepUtc(-TimeSpan.FromSeconds(10));
        Time.Advance(passed);
    }

    /// <summary>The reads that were sent; writes and the cache's own streams are left out. With <paramref name="writes"/> the commands that write a value (a SET or a write script) are in the list too.</summary>
    public List<string> TakeLog(bool writes = false) => [.. Log.Take().Select(c => c.Command).Where(c => c is "GET" or "MGET" or "PTTL" or "KeyExpireTimeAsync" or "EXISTS" or "MULTI" or "EXEC" or "EVAL_RO" or "EVALSHA_RO" || (writes && c is "SET" or "EVAL" or "EVALSHA"))];

    public void ClearLog() => Log.Take();

    public LayeredNode Build(ICache inner, bool broadcast = false, string name = "b", Action<InMemoryRedisCacheOptions>? configure = null, TimeProvider? clock = null)
    {
        var node = new LayeredNode(inner, broadcast, name, configure, clock ?? Time);
        _nodes.Add(node);
        return node;
    }

    /// <summary>What a read of <paramref name="key"/> returned, and whether it ran its generator.</summary>
    public readonly record struct Got(bool Found, string? Value, bool Generated, DateTimeOffset? Expiration = null);

    /// <summary>A layered cache built over a given inner tier, with its local tier open to the test.</summary>
    public sealed class LayeredNode : IDisposable
    {
        private static readonly CacheEventFormatter Formatter = new();

        private readonly CapturingMemory _memory;

        internal LayeredNode(ICache inner, bool broadcast, string name, Action<InMemoryRedisCacheOptions>? configure, TimeProvider clock)
        {
            var options = new InMemoryRedisCacheOptions { LocalMaxExpiration = TimeSpan.FromHours(1) };
            configure?.Invoke(options);
            var cacheOptions = new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = true, SourceUri = new Uri($"urn:node:{name}") };
            _memory = new CapturingMemory(new MemoryCacheFactory(clock, NullLoggerFactory.Instance));
            Telemetry = new RecordingTelemetryProvider();
            Events = new CacheEventFactory(Options.Create(cacheOptions));
            IChangeTokenFactory tokens = NullChangeTokenFactory.Instance;
            var topics = NullTopicFactory.Instance as ITopicFactory;
            if (broadcast)
            {
                tokens = new ChangeTokenFactory<byte[]>(Options.Create(cacheOptions), new SystemJsonByteSerializerProxy(), NullLoggerFactory.Instance, Substitute.For<ICachingTelemetryProvider>());
                var provider = Substitute.For<ITopicProvider>();
                provider.Enabled.Returns(true);
                provider.Create(Arg.Any<TopicKey>()).Returns(new NodeTopic(Subject));
                var factory = Substitute.For<ITopicFactory>();
                factory.Get(Arg.Any<string?>()).Returns(provider);
                topics = factory;
            }

            Cache = RunTables.Track(new MultilayerCache(
                KnownCacheProviderNames.InMemoryRedis,
                inner,
                _memory,
                tokens,
                topics,
                broadcast ? Events : NullCacheEventFactory.Instance,
                Telemetry,
                options,
                options,
                cacheOptions,
                NullDistributedLock.Instance,
                NullCachePolicyFactory.Instance,
                clock,
                NullLogger.Instance));
        }

        public MultilayerCache Cache { get; }

        public RecordingTelemetryProvider Telemetry { get; }

        public CacheEventFactory Events { get; }

        /// <summary>The factory of another node, whose events this cache hears.</summary>
        public CacheEventFactory PeerEvents { get; } = new(Options.Create(new CacheOptions { KeyNamespace = "test", SourceUri = new Uri("urn:node:publisher") }));

        public KeyedSubject<ICacheEvent> Subject { get; } = new(NullLogger.Instance);

        /// <summary>Whether the local tier holds an entry for the key.</summary>
        public bool Holds(CacheKey key) => _memory.Local!.TryGetValue(key.Name, out _);

        /// <summary>The local entry of the key, when it holds one.</summary>
        public object? Entry(CacheKey key) => _memory.Local!.TryGetValue(key.Name, out var entry) ? entry : null;

        /// <summary>Hands a peer's event to the cache, as the wire does.</summary>
        public void Deliver(ICacheEvent @event) => Subject.OnNext(Formatter.Decode(Formatter.Encode(@event))!);

        public void Dispose() => Subject.Dispose();
    }

    /// <summary>A cache that forwards every call to a <see cref="RedisCache"/> and implements no interface of the library's own.</summary>
    public class Forwarder : DispatchProxy
    {
        private static readonly MethodInfo RebuildOne = typeof(Forwarder).GetMethod(nameof(RebuildOneAsync), BindingFlags.Static | BindingFlags.NonPublic)!;
        private static readonly MethodInfo RebuildMany = typeof(Forwarder).GetMethod(nameof(RebuildManyAsync), BindingFlags.Static | BindingFlags.NonPublic)!;

        private ICache _target = null!;
        private bool _rebuild;

        /// <param name="rebuild">Copies the value and the expiration of each entry it reads into a new entry of <see cref="CacheEntryFactory"/>.</param>
        public static ICache Wrap(ICache target, bool rebuild = false)
        {
            var proxy = Create<ICache, Forwarder>();
            var forwarder = (Forwarder)(object)proxy;
            forwarder._target = target;
            forwarder._rebuild = rebuild;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            var method = targetMethod!;
            if (method.Name == nameof(IDisposable.Dispose))
            {
                return null;
            }

            object? result;
            try
            {
                result = method.Invoke(_target, args);
            }
            catch (TargetInvocationException ex) when (ex.InnerException is not null)
            {
                ExceptionDispatchInfo.Throw(ex.InnerException);
                throw;
            }

            if (!_rebuild)
            {
                return result;
            }

            var type = method.GetGenericArguments().FirstOrDefault();
            return method.Name switch
            {
                nameof(ICache.GetCacheEntryAsync) => RebuildOne.MakeGenericMethod(type!).Invoke(null, [result]),
                nameof(ICache.GetCacheEntriesAsync) => RebuildMany.MakeGenericMethod(type!).Invoke(null, [result]),
                _ => result,
            };
        }

        private static async ValueTask<ICacheEntry<T?>> RebuildOneAsync<T>(ValueTask<ICacheEntry<T?>> read)
        {
            var entry = await read.ConfigureAwait(false);
            return entry.Found ? new CacheEntryFactory().Create<T?>(entry.Value, entry.Expiration) : entry;
        }

        private static async ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> RebuildManyAsync<T>(ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> read)
        {
            var entries = await read.ConfigureAwait(false);
            return [.. entries.Select(e => e.Value.Found ? new KeyValuePair<CacheKey, ICacheEntry<T?>>(e.Key, new CacheEntryFactory().Create<T?>(e.Value.Value, e.Value.Expiration)) : e)];
        }
    }

    private sealed class CapturingMemory(IMemoryCacheFactory inner) : IMemoryCacheFactory
    {
        public IMemoryCache? Local { get; private set; }

        public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => Local = inner.Get(memoryOptions);
    }

    private sealed class NodeTopic(KeyedSubject<ICacheEvent> subject) : ITopic<ICacheEvent>
    {
        public TopicKey TopicKey { get; } = new("topic");

        public EventHandler? OnDisposed { get; set; }

        public IDisposable Subscribe(IObserver<ICacheEvent> observer) => subject.Subscribe(observer);

        public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => new(true);

        public void Dispose()
        {
        }
    }
}
