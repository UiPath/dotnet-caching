#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using System.Reflection;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

public class MultilayerHashCacheRehydrateTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{

    private static readonly TimeSpan Duration = TimeSpan.FromMinutes(10);
    private static readonly IDictionary<string, string?> CachedDict = new Dictionary<string, string?> { ["f"] = "cached" };
    private static readonly IDictionary<string, string?> RefreshedDict = new Dictionary<string, string?> { ["f"] = "rehydrated" };
    private readonly ManualTimeProvider _clock = new();
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    private IHashCache _innerCache = default!;
    private global::Microsoft.Extensions.Caching.Memory.IMemoryCache _memoryCache = default!;
    private ICacheKeyStrategy _cacheKeyStrategy = default!;
    private ITopicKeyStrategy _topicKeyStrategy = default!;
    private ITopicFactory _topicFactory = default!;
    private MultilayerCachePerNameLockTests.ITopicProviderWithConnectionState _topicProvider = default!;
    private ITopic<ICacheEvent> _topic = default!;
    private global::UiPath.Caching.IMemoryCacheFactory _memoryCacheFactory = default!;
    private IDistributedLock _distributedLock = default!;
    private InMemoryRedisCacheOptions _options = default!;
    private CacheKey _cacheKey = default!;
    private TopicKey _topicKey = default!;
    private RecordingTelemetryProvider _telemetry = default!;

    private MultilayerHashCache Sut { get => field ??= RunTables.Track(_fixture.Create<MultilayerHashCache>()); set; }

    [Fact]
    public async Task Hit_before_threshold_does_not_trigger_rehydrate()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var fresh = new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = _clock.GetUtcNow().Add(Duration) };
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(fresh);

        var generatorCalls = 0;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            Interlocked.Increment(ref generatorCalls);
            return Task.FromResult(RefreshedDict);
        }

        var result = await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, RehydratePolicy(), token);

        result.Should().BeEquivalentTo(CachedDict);
        generatorCalls.Should().Be(0);
        await _distributedLock.DidNotReceiveWithAnyArgs().TryAcquireAsync(default!, default, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Hit_past_threshold_acquires_distributed_lock_and_invokes_generator()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var ttl = TimeSpan.FromMinutes(2);
        var aged = new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = _clock.GetUtcNow().Add(ttl) };
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(aged);

        var generatorTcs = new TaskCompletionSource<IDictionary<string, string?>>(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<IDictionary<string, string?>> Generator(CancellationToken _) => generatorTcs.Task;

        var acquiredLock = Substitute.For<IAsyncDisposable>();
        acquiredLock.DisposeAsync().Returns(_ => { _telemetry.Signal.Pulse(); return ValueTask.CompletedTask; });
        _distributedLock.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(acquiredLock);

        var result = await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, RehydratePolicy(), token);

        result.Should().BeEquivalentTo(CachedDict);

        await WaitForAsync(() => _distributedLock.ReceivedCalls().Any(), token);
        await _distributedLock.ReceivedWithAnyArgs(1).TryAcquireAsync(default!, default, Arg.Any<CancellationToken>());
        generatorTcs.TrySetResult(RefreshedDict);
    }

    [Fact]
    public async Task Rehydrate_writes_value_back_through_inner_cache_with_KeyReplace_on_success()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var ttl = TimeSpan.FromMinutes(2);
        var aged = new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = _clock.GetUtcNow().Add(ttl) };
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(aged);

        static Task<IDictionary<string, string?>> Generator(CancellationToken _) => Task.FromResult(RefreshedDict);

        var acquiredLock = Substitute.For<IAsyncDisposable>();
        acquiredLock.DisposeAsync().Returns(_ => { _telemetry.Signal.Pulse(); return ValueTask.CompletedTask; });
        _distributedLock.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(acquiredLock);
        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, RehydratePolicy(), token);

        await WaitForAsync(() => _innerCache.ReceivedCalls().Any(c => c.GetMethodInfo().Name == nameof(IHashCache.SetAsync)), token);
        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            Arg.Is<IDictionary<string, string?>>(d => d != null && d["f"] == "rehydrated"),
            Arg.Is<HashCacheEntryOptions>(o => o.SetOption == HashCacheSetOption.KeyReplace),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
        await acquiredLock.Received(1).DisposeAsync();
    }

    [Fact]
    public async Task Rehydrate_adopts_a_fresh_inner_value_and_skips_the_generator()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var aged = new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = _clock.GetUtcNow().AddMinutes(2) };
        var refreshed = new TestCacheEntry<IDictionary<string, string?>> { Value = RefreshedDict, Expiration = _clock.GetUtcNow().AddMinutes(9) };
        var acquiredLock = Substitute.For<IAsyncDisposable>();
        acquiredLock.DisposeAsync().Returns(_ => { _telemetry.Signal.Pulse(); return ValueTask.CompletedTask; });
        var locked = 0;
        _distributedLock.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns<IAsyncDisposable?>(_ =>
            {
                Volatile.Write(ref locked, 1);
                return acquiredLock;
            });
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => Volatile.Read(ref locked) == 0 ? aged : refreshed);
        var generatorCalls = 0;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            Interlocked.Increment(ref generatorCalls);
            return Task.FromResult(RefreshedDict);
        }

        await Sut.GetOrAddAsync(_cacheKey, Generator, RehydratePolicy(), token);

        await WaitForAsync(() => _telemetry.Events.Any(e => e.Name == "uipath.caching.rehydrate.adopted"), token);
        await WaitForAsync(() => acquiredLock.ReceivedCalls().Any(), token);
        generatorCalls.Should().Be(0);
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.rehydrate.succeeded");
        await acquiredLock.Received(1).DisposeAsync();
    }

    [Fact]
    public async Task Rehydrate_decides_on_the_snapshot_read_of_an_inner_cache_that_offers_one()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var proxy = DispatchProxy.Create<IHashCache, AdoptionHashProxy>();
        var inner = (AdoptionHashProxy)(object)proxy;
        _fixture.Inject(proxy);
        // The plain read always shows the aged copy, so only the snapshot read can tell a peer refreshed it.
        inner.Answer = (name, _) => name == nameof(IHashCache.GetCacheEntryAsync)
            ? new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = _clock.GetUtcNow().AddMinutes(2) }
            : throw new NotSupportedException(name);
        inner.Adoption = _ => new TestCacheEntry<IDictionary<string, string?>> { Value = RefreshedDict, Expiration = _clock.GetUtcNow().AddMinutes(9) };
        _distributedLock.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>()).Returns(Substitute.For<IAsyncDisposable>());
        var generatorCalls = 0;

        await Sut.GetOrAddAsync(
            _cacheKey,
            _ =>
            {
                Interlocked.Increment(ref generatorCalls);
                return Task.FromResult(RefreshedDict);
            },
            RehydratePolicy(),
            token);

        await WaitForAsync(() => _telemetry.Events.Any(e => e.Name == "uipath.caching.rehydrate.adopted"), token);
        generatorCalls.Should().Be(0);
        inner.Count("ReadForAdoptionAsync:" + _cacheKey.Name).Should().Be(1);
    }

    [Fact]
    public async Task Rehydrate_skipped_when_distributed_lock_unavailable()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var ttl = TimeSpan.FromMinutes(2);
        var aged = new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = _clock.GetUtcNow().Add(ttl) };
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(aged);

        var generatorCalls = 0;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            Interlocked.Increment(ref generatorCalls);
            return Task.FromResult(RefreshedDict);
        }

        _distributedLock.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(default(IAsyncDisposable));

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, RehydratePolicy(), token);

        await WaitForAsync(() => _distributedLock.ReceivedCalls().Any(), token);
        generatorCalls.Should().Be(0);
        await _innerCache.DidNotReceive().SetAsync<string?>(_cacheKey, Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Rehydrate_does_not_release_lock_on_generator_failure()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var ttl = TimeSpan.FromMinutes(2);
        var aged = new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = _clock.GetUtcNow().Add(ttl) };
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(aged);

        static Task<IDictionary<string, string?>> Generator(CancellationToken _) => throw new InvalidOperationException("boom");

        var acquiredLock = Substitute.For<IAsyncDisposable>();
        acquiredLock.DisposeAsync().Returns(_ => { _telemetry.Signal.Pulse(); return ValueTask.CompletedTask; });
        _distributedLock.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(acquiredLock);

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, RehydratePolicy(), token);

        await WaitForAsync(() => _distributedLock.ReceivedCalls().Any(), token);
        await acquiredLock.DidNotReceive().DisposeAsync();
        await _innerCache.DidNotReceive().SetAsync<string?>(_cacheKey, Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Rehydrate_disabled_when_policy_RehydrateEnabled_is_null_or_false()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var ttl = TimeSpan.FromMinutes(2);
        var aged = new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = _clock.GetUtcNow().Add(ttl) };
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(aged);

        var generatorCalls = 0;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            Interlocked.Increment(ref generatorCalls);
            return Task.FromResult(RefreshedDict);
        }

        var policy = new CachePolicy
        {
            DistributedExpiration = Duration,
            RehydrateEnabled = false,
            Rehydrate = new RehydrateOptions { Threshold = 0.75 },
        };

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, policy, token);

        generatorCalls.Should().Be(0);
        await _distributedLock.DidNotReceiveWithAnyArgs().TryAcquireAsync(default!, default, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_with_options_lacking_expiry_uses_policy_DistributedExpiration()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var policyTtl = TimeSpan.FromMinutes(7);
        var policy = new CachePolicy { DistributedExpiration = policyTtl };
        var values = new Dictionary<string, string?> { ["k"] = "v" };
        // Options carries only metadata — neither ExpireTime nor TimeToLive set. The cache-wide
        // DefaultExpiration is 10 minutes (Duration); the resolved policy says 7 minutes. Inner
        // SetAsync must receive the policy's value, not the cache-wide fallback.
        var opts = new HashCacheEntryOptions(Metadata: new Dictionary<string, string?> { ["m"] = "1" });
        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, values, opts, policy: policy, token: token);

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            Arg.Any<IDictionary<string, string?>>(),
            Arg.Is<HashCacheEntryOptions>(o =>
                o.ExpireTime.HasValue
                && o.ExpireTime.Value - _clock.GetUtcNow() > policyTtl - TimeSpan.FromSeconds(5)
                && o.ExpireTime.Value - _clock.GetUtcNow() < policyTtl + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Rehydrate_publishes_broadcast_so_other_nodes_invalidate_their_L1()
    {
        // Without the broadcast, peer nodes keep serving the pre-rehydrate L1 value until natural
        // expiry. The rehydrate write must publish a CacheSet event the same way a normal SetAsync does.
        var token = testContextAccessor.Current.CancellationToken;
        var ttl = TimeSpan.FromMinutes(2);
        var aged = new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = _clock.GetUtcNow().Add(ttl) };
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(aged);

        static Task<IDictionary<string, string?>> Generator(CancellationToken _) => Task.FromResult(RefreshedDict);

        var acquiredLock = Substitute.For<IAsyncDisposable>();
        acquiredLock.DisposeAsync().Returns(_ => { _telemetry.Signal.Pulse(); return ValueTask.CompletedTask; });
        _distributedLock.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(acquiredLock);
        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, RehydratePolicy(), token);

        await WaitForAsync(() => _topic.ReceivedCalls().Any(c => c.GetMethodInfo().Name == nameof(ITopic<>.PublishAsync)), token);
        await _topic.ReceivedWithAnyArgs(1).PublishAsync(default!, token);
        _fixture.Create<ICacheEventFactory>().Received(1).Create(Arg.Any<string>(), KnownEventTypes.CacheSet, Arg.Is<CacheEventData>(d => Equals(d.Properties![KnownFieldNames.CauseKey], "fill")), Arg.Any<string?>());
    }

    [Fact]
    public async Task Rehydrate_skipped_when_current_hash_is_cached_empty_and_CacheNullValues_true()
    {
        // Circuit-breaker A (hash variant): existing entry is the cached-empty marker
        // (empty dict + Found=true under CacheNullValues); skip the rehydrate stampede
        // because the factory would just produce the same empty dict.
        _options.CacheNullValues = true;
        var token = testContextAccessor.Current.CancellationToken;
        var ttl = TimeSpan.FromMinutes(2);
        var empty = new Dictionary<string, string?>();
        var aged = new TestCacheEntry<IDictionary<string, string?>> { Value = empty, Found = true, Expiration = _clock.GetUtcNow().Add(ttl) };
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(aged);

        var generatorCalls = 0;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            Interlocked.Increment(ref generatorCalls);
            return Task.FromResult(RefreshedDict);
        }

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, RehydratePolicy(), token);

        generatorCalls.Should().Be(0);
        await _distributedLock.DidNotReceiveWithAnyArgs().TryAcquireAsync(default!, default, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Rehydrate_with_factory_returning_empty_preserves_original_entry_expiration()
    {
        // Circuit-breaker B, hash variant: the factory returns an empty dictionary and we cache nulls,
        // the rehydrate write must reuse the original deadline so a stale empty entry expires
        // at its natural time instead of being extended forever.
        _options.CacheNullValues = true;
        var token = testContextAccessor.Current.CancellationToken;
        var ttl = TimeSpan.FromMinutes(2);
        var originalDeadline = _clock.GetUtcNow().Add(ttl);
        var aged = new TestCacheEntry<IDictionary<string, string?>> { Value = CachedDict, Expiration = originalDeadline };
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(aged);

        static Task<IDictionary<string, string?>> Generator(CancellationToken _) => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?>());

        var acquiredLock = Substitute.For<IAsyncDisposable>();
        acquiredLock.DisposeAsync().Returns(_ => { _telemetry.Signal.Pulse(); return ValueTask.CompletedTask; });
        _distributedLock.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(acquiredLock);
        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, RehydratePolicy(), token);

        await WaitForAsync(() => _innerCache.ReceivedCalls().Any(c => c.GetMethodInfo().Name == nameof(IHashCache.SetAsync)), token);
        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            Arg.Any<IDictionary<string, string?>>(),
            Arg.Is<HashCacheEntryOptions>(o =>
                o.ExpireTime.HasValue
                && Math.Abs((o.ExpireTime.Value - originalDeadline).TotalSeconds) < 1),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task A_write_through_the_adoption_proxy_over_a_plain_hash_cache_works_with_peer_field_updates_on()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _options.PeerFieldUpdates = true;
        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);

        (await Sut.SetAsync<string>(_cacheKey, CachedDict, token)).Should().BeTrue();

        await _innerCache.Received(1).SetAsync<string?>(_cacheKey, Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _fixture.Inject<TimeProvider>(_clock);
        _cacheKey = _fixture.Create<string>();
        _topicKey = _fixture.Create<string>();
        _innerCache = _fixture.Freeze<IHashCache>();
        _fixture.Inject(AdoptionHashProxy.Over(_innerCache));
        _memoryCache = _fixture.Freeze<global::Microsoft.Extensions.Caching.Memory.IMemoryCache>();
        _distributedLock = _fixture.Freeze<IDistributedLock>();
        _telemetry = new RecordingTelemetryProvider();
        _fixture.Inject<ICachingTelemetryProvider>(_telemetry);
        _options = new InMemoryRedisCacheOptions
        {
            // These tests assume a tier that is never seen as disconnected; the ones about disconnection turn the monitor on.
            ConnectionMonitorEnabled = false,
            DefaultExpiration = Duration,
            EntryFactory = new TestCacheEntryFactory(),
            LocalSingleFlightEnabled = false,
            DistributedLockEnabled = false,
        };
        _fixture.Inject<IMultilayerCacheOptions>(_options);
        _fixture.Inject<IMemoryCacheOptions>(_options);
        _cacheKeyStrategy = _fixture.Create<ICacheKeyStrategy>();
        _topicKeyStrategy = _fixture.Create<ITopicKeyStrategy>();
        _cacheKeyStrategy.GetCacheKey<string>(_cacheKey).Returns(_cacheKey);
        _topicKeyStrategy.GetTopicKey<string>().Returns(_topicKey);
        _topicFactory = _fixture.Freeze<ITopicFactory>();
        _topicProvider = _fixture.Freeze<MultilayerCachePerNameLockTests.ITopicProviderWithConnectionState>();
        _topic = _fixture.Freeze<ITopic<ICacheEvent>>();
        _topicFactory.Get(Arg.Any<string>()).Returns(_topicProvider);
        _topicProvider.Create(_topicKey).Returns(_topic);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>()).Returns(_ => true);
        _memoryCacheFactory = _fixture.Freeze<global::UiPath.Caching.IMemoryCacheFactory>();
        _memoryCacheFactory.Get(Arg.Any<IMemoryCacheOptions>()).Returns(_memoryCache);
        _fixture.Freeze<ICacheEventFactory>();
        return ValueTask.CompletedTask;
    }

    private static CachePolicy RehydratePolicy(double threshold = 0.75) => new()
    {
        DistributedExpiration = Duration,
        RehydrateEnabled = true,
        Rehydrate = new RehydrateOptions
        {
            Threshold = threshold,
            BaseCooldown = TimeSpan.FromSeconds(1),
            MaxCooldown = TimeSpan.FromMinutes(5),
            TimeoutFraction = 0.5,
            Name = "test-hash-profile",
        },
    };

    private Task WaitForAsync(Func<bool> predicate, CancellationToken token) =>
        _telemetry.Signal.UntilAsync(predicate, token);
}
