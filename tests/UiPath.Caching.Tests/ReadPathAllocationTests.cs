#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using System.Reflection;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

[Collection(AllocationCollection.Name)]
public sealed class ReadPathAllocationTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task MultilayerCache_misses_probe_the_local_tier_once_under_the_default_key_strategy()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        using var realMemory = new MemoryCache(new MemoryCacheOptions { Clock = new TimeProviderSystemClock(clock) });
        var memory = new CountingMemoryCache(realMemory);
        var inner = RedisLikeTier.For<ICache>();
        ValueTaskStubs.Returns(
            inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()),
            _ => new ValueTask<ICacheEntry<string?>>(new TestCacheEntry<string?> { Value = null, Expiration = DateTimeOffset.MinValue }));
        var options = new InMemoryRedisCacheOptions();
        using var cache = RunTables.Track(new MultilayerCache(
            KnownCacheProviderNames.InMemoryRedis,
            inner,
            new FixedMemoryCacheFactory(memory),
            NullChangeTokenFactory.Instance,
            EnabledTopics(),
            Substitute.For<ICacheEventFactory>(),
            Substitute.For<ICachingTelemetryProvider>(),
            options,
            options,
            new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = false },
            NullDistributedLock.Instance,
            NullCachePolicyFactory.Instance,
            clock,
            NullLogger.Instance));

        memory.Reset();
        (await cache.GetAsync<string>("miss-value", policy: null, Ct)).Should().BeNull();
        memory.TryGetCalls.Should().Be(1);

        memory.Reset();
        (await cache.GetCacheEntryAsync<string>("miss-entry", policy: null, Ct)).Found.Should().BeFalse();
        memory.TryGetCalls.Should().Be(1);
    }

    [Fact]
    public async Task MultilayerHashCache_misses_probe_the_local_tier_once_and_item_reads_skip_filtered_entry_creation()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        using var realMemory = new MemoryCache(new MemoryCacheOptions { Clock = new TimeProviderSystemClock(clock) });
        var memory = new CountingMemoryCache(realMemory);
        var entries = new CountingEntryFactory();
        var inner = RedisLikeTier.For<IHashCache>();
        Func<string, ICacheEntry<IDictionary<string, string?>>> onRead =
            _ => new TestCacheEntry<IDictionary<string, string?>> { Value = null, Expiration = DateTimeOffset.MinValue };
        ValueTaskStubs.Returns(
            inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()),
            call => new ValueTask<ICacheEntry<IDictionary<string, string?>>>(onRead(call.ArgAt<CacheKey>(0).Name)));
        var options = new InMemoryRedisCacheOptions { EntryFactory = entries };
        using var cache = RunTables.Track(new MultilayerHashCache(
            KnownCacheProviderNames.InMemoryRedis,
            inner,
            new FixedMemoryCacheFactory(memory),
            NullChangeTokenFactory.Instance,
            EnabledTopics(),
            Substitute.For<ICacheEventFactory>(),
            Substitute.For<ICachingTelemetryProvider>(),
            options,
            options,
            new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = false },
            NullDistributedLock.Instance,
            NullCachePolicyFactory.Instance,
            clock,
            NullLogger.Instance));

        memory.Reset();
        (await cache.GetItemAsync<string>("miss-item", "f", policy: null, Ct)).Should().BeNull();
        memory.TryGetCalls.Should().Be(1);

        memory.Reset();
        (await cache.GetAsync<string>("miss-all", policy: null, Ct)).Should().BeEmpty();
        memory.TryGetCalls.Should().Be(1);

        memory.Reset();
        (await cache.GetCacheEntryAsync<string>("miss-entry", policy: null, Ct)).Found.Should().BeFalse();
        memory.TryGetCalls.Should().Be(1);

        onRead = _ => new TestCacheEntry<IDictionary<string, string?>>
        {
            Value = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
            {
                ["f"] = "v",
                ["other"] = "x",
                ["Upper"] = "u",
            },
            Expiration = clock.GetUtcNow().AddMinutes(5),
        };

        entries.Reset();
        (await cache.GetItemAsync<string>("hit-item", "f", policy: null, Ct)).Should().Be("v");
        entries.Created.Should().Be(1, "only the kept local entry is built without a throwaway filtered entry");

        (await cache.GetItemAsync<string>("hit-case", "upper", policy: null, Ct)).Should().BeNull("item reads match field names ordinally");
    }

    [Fact]
    public async Task RedisHashCache_entry_reads_create_a_single_entry_on_both_hits_and_misses()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var entries = new CountingEntryFactory();
        var database = Substitute.For<IDatabase>();
        database.HashGetAllAsync(Arg.Is<RedisKey>(k => k.ToString().EndsWith("miss", StringComparison.Ordinal)), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(Array.Empty<HashEntry>()));
        database.HashGetAllAsync(Arg.Is<RedisKey>(k => k.ToString().EndsWith("hit", StringComparison.Ordinal)), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(new[] { new HashEntry("f", "\"v\"") }));
        database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult<TimeSpan?>(TimeSpan.FromMinutes(5)));

        using var sut = CreateRedisHashCache(database, clock, entries, readScriptsEnabled: false);

        entries.Reset();
        var miss = await sut.GetCacheEntryAsync<string>("miss", policy: null, Ct);
        miss.Found.Should().BeFalse();
        entries.Created.Should().Be(1);

        entries.Reset();
        var hit = await sut.GetCacheEntryAsync<string>("hit", policy: null, Ct);
        hit.Found.Should().BeTrue();
        hit.Value.Should().ContainKey("f").WhoseValue.Should().Be("v");
        entries.Created.Should().Be(1);
    }

    [Fact]
    public async Task Pending_RedisHashCache_item_reads_avoid_outer_state_machine_allocations()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var (database, proxy) = PendingDatabase.Create();
        using var sut = CreateRedisHashCache(database, clock, new CacheEntryFactory(), readScriptsEnabled: true, useStubConnector: true);

        for (var i = 0; i < 32; i++)
        {
            var gate = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
            proxy.CurrentGate = gate;
            var warm = sut.GetItemAsync<string>("warm", "f", policy: null, Ct);
            gate.SetResult("\"v\"");
            (await warm).Should().Be("v");
        }

        var dbGate = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        proxy.CurrentGate = dbGate;
        var dbOnly = long.MaxValue;
        RedisKey directKey = "test:hash:measured";
        RedisValue directField = "f";
        for (var i = 0; i < 16; i++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            _ = database.HashGetAsync(directKey, directField, CommandFlags.PreferMaster);
            var after = GC.GetAllocatedBytesForCurrentThread();
            dbOnly = Math.Min(dbOnly, after - before);
        }

        dbGate.SetResult("\"v\"");

        var gates = new List<TaskCompletionSource<RedisValue>>(32);
        var calls = new List<ValueTask<string?>>(32);
        var minBytes = long.MaxValue;
        for (var i = 0; i < 32; i++)
        {
            var gate = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
            gates.Add(gate);
            proxy.CurrentGate = gate;
            var before = GC.GetAllocatedBytesForCurrentThread();
            var pending = sut.GetItemAsync<string>("measured", "f", policy: null, Ct);
            var after = GC.GetAllocatedBytesForCurrentThread();
            var wasPending = !pending.IsCompleted;
            calls.Add(pending);
            wasPending.Should().BeTrue();
            minBytes = Math.Min(minBytes, after - before);
        }

        foreach (var gate in gates)
        {
            gate.SetResult("\"v\"");
        }

        foreach (var call in calls)
        {
            (await call).Should().Be("v");
        }

        // Subtracting the DispatchProxy invocation cost isolates RedisHashCache.GetItemAsync itself: without pooling and non-async GetItemCoreAsync it exceeds 320 B.
        (minBytes - dbOnly).Should().BeLessThanOrEqualTo(176L);
    }

    private static ITopicFactory EnabledTopics()
    {
        var topic = Substitute.For<ITopic<ICacheEvent>>();
        var provider = Substitute.For<ITopicProvider>();
        provider.Enabled.Returns(true);
        provider.Create(Arg.Any<TopicKey>()).Returns(topic);
        var factory = Substitute.For<ITopicFactory>();
        factory.Get(Arg.Any<string?>()).Returns(provider);
        return factory;
    }

    private static RedisHashCache CreateRedisHashCache(IDatabase database, TimeProvider clock, ICacheEntryFactory entryFactory, bool readScriptsEnabled, bool useStubConnector = false)
    {
        IRedisConnector connector;
        if (useStubConnector)
        {
            connector = new StubRedisConnector(database);
        }
        else
        {
            connector = Substitute.For<IRedisConnector>();
            connector.Database.Returns(database);
            connector.IsConnected.Returns(true);
            connector.Version.Returns(new Version(7, 2));
            ValueTaskStubs.Returns(connector.ConnectAsync(Arg.Any<CancellationToken>()), _ => ValueTask.CompletedTask);
        }

        var pipelineProvider = Substitute.For<IResiliencePipelineProvider>();
        var emptyPipeline = new EmptyResiliencePipeline();
        pipelineProvider.Get(ResiliencePipelineNames.Read).Returns(emptyPipeline);
        pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(emptyPipeline);

        var redisOptions = new RedisCacheOptions
        {
            ReadScriptsEnabled = readScriptsEnabled,
            EntryFactory = entryFactory,
            DefaultExpiration = TimeSpan.FromMinutes(5),
            ConnectionMonitorEnabled = false,
        };
        var cacheOptions = new CacheOptions
        {
            KeyNamespace = "test",
            ConnectionMonitorEnabled = false,
        };

        return new RedisHashCache(
            connector,
            new SystemJsonByteSerializerProxy(),
            pipelineProvider,
            Substitute.For<ICachingTelemetryProvider>(),
            redisOptions,
            cacheOptions,
            NullCachePolicyFactory.Instance,
            clock,
            NullLogger<RedisHashCache>.Instance);
    }

    private sealed class FixedMemoryCacheFactory(IMemoryCache cache) : IMemoryCacheFactory
    {
        public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => cache;
    }

    private sealed class CountingMemoryCache(IMemoryCache inner) : IMemoryCache
    {
        private int _tryGetCalls;

        public int TryGetCalls => Volatile.Read(ref _tryGetCalls);

        public void Reset() => Volatile.Write(ref _tryGetCalls, 0);

        public Microsoft.Extensions.Caching.Memory.ICacheEntry CreateEntry(object key) => inner.CreateEntry(key);

        public void Remove(object key) => inner.Remove(key);

        public bool TryGetValue(object key, out object? value)
        {
            Interlocked.Increment(ref _tryGetCalls);
            return inner.TryGetValue(key, out value);
        }

        public void Dispose()
        {
        }
    }

    private sealed class CountingEntryFactory : ICacheEntryFactory
    {
        private readonly CacheEntryFactory _inner = new();
        private int _created;

        public int Created => Volatile.Read(ref _created);

        public void Reset() => Volatile.Write(ref _created, 0);

        public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = null)
        {
            Interlocked.Increment(ref _created);
            return _inner.Create(value, expiration, properties);
        }
    }

    private sealed class TimeProviderSystemClock(TimeProvider clock) : Microsoft.Extensions.Internal.ISystemClock
    {
        public DateTimeOffset UtcNow => clock.GetUtcNow();
    }

    private class PendingDatabase : DispatchProxy
    {
        public TaskCompletionSource<RedisValue> CurrentGate { get; set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public static (IDatabase Database, PendingDatabase Proxy) Create()
        {
            var db = Create<IDatabase, PendingDatabase>();
            return (db, (PendingDatabase)(object)db);
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.Name == nameof(IDatabase.HashGetAsync)
                ? CurrentGate.Task
                : throw new NotSupportedException(targetMethod?.Name);
    }

    private sealed class StubRedisConnector(IDatabase database) : IRedisConnector
    {
        private static readonly Version ServerVersion = new(7, 2);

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

        public bool IsConnected => true;

        public Version Version => ServerVersion;

        public IDatabase Database => database;

        public ISubscriber Subscriber => throw new NotSupportedException();

        public void ForceReconnect()
        {
        }

        public System.Net.EndPoint[] GetEndPoints(bool configuredOnly = false) => [];

        public void Dispose()
        {
        }
    }
}
