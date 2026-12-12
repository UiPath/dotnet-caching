using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Caching.Memory;
using UiPath.Caching.Locking;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Locking;

public class MultilayerCacheGetOrAddLockTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly Lock _sutLock = new();

    private ICache _innerCache = default!;
    private IChangeTokenFactory _changeTokenFactory = default!;
    private ITopicFactory _topicFactory = default!;
    private MultilayerCacheTests.ITopicProviderWithConnectionState _topicProvider = default!;
    private ITopic<ICacheEvent> _topic = default!;
    private ICacheKeyStrategy _cacheKeyStrategy = default!;
    private ITopicKeyStrategy _topicKeyStrategy = default!;
    private IMemoryCache _memoryCache = default!;
    private ICacheEventFactory _cacheEventFactory = default!;
    private IMemoryCacheFactory _memoryCacheFactory = default!;
    private InMemoryRedisCacheOptions _options = default!;
    private TopicKey _topicKey = default!;

    [AllowNull]
    private MultilayerCache Sut
    {
        get
        {
            if (field is not null)
            {
                return field;
            }

            lock (_sutLock) { return field ??= RunTables.Track(_fixture.Create<MultilayerCache>()); }
        }

        set;
    }

    [Fact]
    public async Task GetOrAddAsync_serializes_concurrent_generator_invocations_for_the_same_key()
    {
        _options.LocalSingleFlightTimeout = TimeSpan.FromMinutes(1);
        Sut = null;

        var token = testContextAccessor.Current.CancellationToken;
        var cacheKey = _fixture.Create<string>();
        _cacheKeyStrategy.GetCacheKey<string>(cacheKey).Returns((CacheKey)cacheKey);

        string? storedValue = null;
        _innerCache.GetCacheEntryAsync<string>((CacheKey)cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => new TestCacheEntry<string?> { Value = storedValue });
        _innerCache.SetAsync<string?>((CacheKey)cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(c => { storedValue = c.Arg<string?>(); return true; });

        var generatorCalls = 0;
        var concurrentInGenerator = 0;
        var maxConcurrent = 0;
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producedValue = "the-value";

        async Task<string?> Generator(CancellationToken ct)
        {
            var inside = Interlocked.Increment(ref concurrentInGenerator);
            int observed;
            do { observed = Volatile.Read(ref maxConcurrent); if (inside <= observed)
                {
                    break;
                }
            }
            while (Interlocked.CompareExchange(ref maxConcurrent, inside, observed) != observed);
            firstEntered.TrySetResult();
            await release.Task.WaitAsync(ct);
            Interlocked.Increment(ref generatorCalls);
            Interlocked.Decrement(ref concurrentInGenerator);
            return producedValue;
        }

        var tasks = Enumerable.Range(0, 32)
            .Select(_ => Task.Run(async () => await Sut.GetOrAddAsync(cacheKey, Generator, (CachePolicy?)null, token)))
            .ToArray();

        await firstEntered.Task.WaitAsync(token);
        release.TrySetResult();

        var results = await Task.WhenAll(tasks);

        results.Should().AllSatisfy(r => r.Should().Be(producedValue));
        maxConcurrent.Should().Be(1, "the local locker must serialize generator invocations for the same key");
        generatorCalls.Should().Be(1, "single-flight should run the generator exactly once when the first call populates the inner cache");
    }

    [Fact]
    public async Task GetOrAddAsync_does_not_block_concurrent_callers_on_different_keys()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var keyA = _fixture.Create<string>();
        var keyB = _fixture.Create<string>();
        _cacheKeyStrategy.GetCacheKey<string>(keyA).Returns((CacheKey)keyA);
        _cacheKeyStrategy.GetCacheKey<string>(keyB).Returns((CacheKey)keyB);

        _innerCache.GetCacheEntryAsync<string>((CacheKey)keyA, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });
        _innerCache.GetCacheEntryAsync<string>((CacheKey)keyB, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });

        var concurrentInGenerator = 0;
        var maxConcurrent = 0;
        var startedCount = 0;
        var bothStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task<string?> Generator(CancellationToken ct)
        {
            var inside = Interlocked.Increment(ref concurrentInGenerator);
            int observed;
            do { observed = Volatile.Read(ref maxConcurrent); if (inside <= observed)
                {
                    break;
                }
            }
            while (Interlocked.CompareExchange(ref maxConcurrent, inside, observed) != observed);

            if (Interlocked.Increment(ref startedCount) == 2)
            {
                bothStarted.TrySetResult();
            }
            await bothStarted.Task.WaitAsync(ct);

            Interlocked.Decrement(ref concurrentInGenerator);
            return "v";
        }

        var taskA = Task.Run(async () => await Sut.GetOrAddAsync(keyA, Generator, (CachePolicy?)null, token));
        var taskB = Task.Run(async () => await Sut.GetOrAddAsync(keyB, Generator, (CachePolicy?)null, token));
        await Task.WhenAll(taskA, taskB);

        maxConcurrent.Should().BeGreaterThan(1, "different keys should be able to run their generators concurrently");
    }

    [Fact]
    public async Task GetOrAddAsync_does_not_generate_when_the_read_under_the_distributed_lock_hits()
    {
        var distributedLock = Substitute.For<IDistributedLock>();
        _fixture.Inject(distributedLock);
        _options.DistributedLockEnabled = true;
        Sut = null;

        var token = testContextAccessor.Current.CancellationToken;
        var cacheKey = _fixture.Create<string>();
        _cacheKeyStrategy.GetCacheKey<string>(cacheKey).Returns((CacheKey)cacheKey);

        var callCount = 0;
        _innerCache.GetCacheEntryAsync<string>((CacheKey)cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => Interlocked.Increment(ref callCount) == 1
                ? new TestCacheEntry<string?> { Value = null }
                : new TestCacheEntry<string?> { Value = "populated" });

        var generatorCalls = 0;
        Task<string?> Generator(CancellationToken ct)
        {
            Interlocked.Increment(ref generatorCalls);
            return Task.FromResult<string?>("generated");
        }

        var result = await Sut.GetOrAddAsync(cacheKey, Generator, (CachePolicy?)null, token);

        result.Should().Be("populated");
        generatorCalls.Should().Be(0, "the read under the distributed lock hits — the generator must not run");
        await distributedLock.Received(1).AcquireAsync(
            Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(null, null, false)]
    [InlineData(false, null, false)]
    [InlineData(true, null, true)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    public async Task GetOrAddAsync_skips_the_read_under_a_lock_taken_at_once_only_when_DistributedLockSkipReread_is_on(bool? optionSkip, bool? policySkip, bool skips)
    {
        // The peer stores and releases between this caller's miss and its lock: only the read under the lock sees it.
        string? stored = null;
        _fixture.Inject<IDistributedLock>(new ContentionReportingDistributedLock(contended: false) { OnAcquire = () => stored = "peer" });
        _options.DistributedLockEnabled = true;
        _options.DistributedLockSkipReread = optionSkip;
        Sut = null;

        var token = testContextAccessor.Current.CancellationToken;
        var cacheKey = _fixture.Create<string>();
        _cacheKeyStrategy.GetCacheKey<string>(cacheKey).Returns((CacheKey)cacheKey);
        _innerCache.GetCacheEntryAsync<string>((CacheKey)cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => new TestCacheEntry<string?> { Value = stored });
        var policy = policySkip is null ? null : new CachePolicy { Lock = new LockProfile { DistributedLockSkipReread = policySkip } };

        var generatorCalls = 0;
        var result = await Sut.GetOrAddAsync(cacheKey, _ => { generatorCalls++; return Task.FromResult<string?>("generated"); }, policy, token);

        var innerReads = _innerCache.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ICache.GetCacheEntryAsync));
        if (skips)
        {
            innerReads.Should().Be(1, "the caller's miss stands for the read under a lock no peer held");
            result.Should().Be("generated", "the skip trades the peer's write within the round trip for one read less");
            generatorCalls.Should().Be(1);
        }
        else
        {
            innerReads.Should().Be(2, "with the skip off the lock is always followed by a read");
            result.Should().Be("peer");
            generatorCalls.Should().Be(0);
        }
    }

    [Theory]
    [InlineData(null)]
    [InlineData(true)]
    public async Task GetOrAddAsync_reads_the_inner_tier_again_after_waiting_for_the_distributed_lock_and_returns_the_peer_value(bool? optionSkip)
    {
        string? stored = null;
        _fixture.Inject<IDistributedLock>(new ContentionReportingDistributedLock(contended: true) { OnAcquire = () => stored = "peer" });
        _options.DistributedLockEnabled = true;
        _options.DistributedLockSkipReread = optionSkip;
        Sut = null;

        var token = testContextAccessor.Current.CancellationToken;
        var cacheKey = _fixture.Create<string>();
        _cacheKeyStrategy.GetCacheKey<string>(cacheKey).Returns((CacheKey)cacheKey);
        _innerCache.GetCacheEntryAsync<string>((CacheKey)cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => new TestCacheEntry<string?> { Value = stored });

        var generatorCalls = 0;
        var result = await Sut.GetOrAddAsync(cacheKey, _ => { generatorCalls++; return Task.FromResult<string?>("generated"); }, (CachePolicy?)null, token);

        result.Should().Be("peer");
        generatorCalls.Should().Be(0);
        _innerCache.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ICache.GetCacheEntryAsync))
            .Should().Be(2, "a peer may have stored the value while this caller waited for the lock");
    }

    [Fact]
    public async Task GetOrAddAsync_without_a_distributed_lock_joins_the_generator_in_flight_at_once_and_reads_the_cache_once()
    {
        _options.LocalSingleFlightTimeout = TimeSpan.FromMilliseconds(200);
        Sut = null;

        var token = testContextAccessor.Current.CancellationToken;
        var cacheKey = _fixture.Create<string>();
        _cacheKeyStrategy.GetCacheKey<string>(cacheKey).Returns((CacheKey)cacheKey);
        _innerCache.GetCacheEntryAsync<string>((CacheKey)cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });

        var holderAcquired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holderRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task<string?> Holder(CancellationToken ct)
        {
            holderAcquired.TrySetResult();
            await holderRelease.Task.WaitAsync(ct);
            return "holder";
        }
        var secondCalls = 0;
        Task<string?> Second(CancellationToken ct)
        {
            Interlocked.Increment(ref secondCalls);
            return Task.FromResult<string?>("second");
        }

        var holderTask = Task.Run(async () => await Sut.GetOrAddAsync(cacheKey, Holder, (CachePolicy?)null, token));
        await holderAcquired.Task.WaitAsync(token);

        var secondTask = Sut.GetOrAddAsync(cacheKey, Second, (CachePolicy?)null, token).AsTask();
        _clock.Advance(TimeSpan.FromMilliseconds(600));

        secondTask.IsCompleted.Should().BeFalse("the second caller joins the generator in flight, and keeps waiting for it past the local lock timeout, which no longer bounds the wait");
        holderRelease.TrySetResult();

        (await holderTask).Should().Be("holder");
        (await secondTask).Should().Be("holder");
        secondCalls.Should().Be(0);
        _innerCache.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ICache.GetCacheEntryAsync)).Should().Be(2, "one read per caller, with no re-read after a lock wait");
    }

    [Fact]
    public async Task GetOrAddAsync_falls_through_to_generator_when_local_lock_is_disabled()
    {
        _options.LocalSingleFlightEnabled = false;
        Sut = null;

        var token = testContextAccessor.Current.CancellationToken;
        var cacheKey = _fixture.Create<string>();
        _cacheKeyStrategy.GetCacheKey<string>(cacheKey).Returns((CacheKey)cacheKey);
        _innerCache.GetCacheEntryAsync<string>((CacheKey)cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });

        const int concurrentCallers = 8;
        var concurrentInGenerator = 0;
        var maxConcurrent = 0;
        var startedCount = 0;
        var allStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task<string?> Generator(CancellationToken ct)
        {
            var inside = Interlocked.Increment(ref concurrentInGenerator);
            int observed;
            do { observed = Volatile.Read(ref maxConcurrent); if (inside <= observed)
                {
                    break;
                }
            }
            while (Interlocked.CompareExchange(ref maxConcurrent, inside, observed) != observed);

            if (Interlocked.Increment(ref startedCount) == concurrentCallers)
            {
                allStarted.TrySetResult();
            }
            await allStarted.Task.WaitAsync(ct);

            Interlocked.Decrement(ref concurrentInGenerator);
            return "v";
        }

        var tasks = Enumerable.Range(0, concurrentCallers)
            .Select(_ => Task.Run(async () => await Sut.GetOrAddAsync(cacheKey, Generator, (CachePolicy?)null, token)))
            .ToArray();
        await Task.WhenAll(tasks);

        maxConcurrent.Should().BeGreaterThan(1, "with single-flight off, generators should run concurrently");
    }

    [Fact]
    public void Ctor_throws_when_DistributedLockExpiry_is_zero_or_negative()
    {
        _options.DistributedLockExpiry = TimeSpan.Zero;
        Sut = null;
        var act = () => _ = Sut;
        act.Should().Throw<Exception>()
            .Which.GetBaseException()
            .Should().BeOfType<OptionsValidationException>()
            .Which.Message.Should().Contain(nameof(IMultilayerCacheOptions.DistributedLockExpiry));
    }

    [Fact]
    public void Ctor_throws_when_DistributedLockTimeout_is_negative()
    {
        _options.DistributedLockTimeout = TimeSpan.FromMilliseconds(-1);
        Sut = null;
        var act = () => _ = Sut;
        act.Should().Throw<Exception>()
            .Which.GetBaseException()
            .Should().BeOfType<OptionsValidationException>()
            .Which.Message.Should().Contain(nameof(IMultilayerCacheOptions.DistributedLockTimeout));
    }

    [Fact]
    public void Ctor_throws_when_LocalSingleFlightTimeout_is_zero_or_negative()
    {
        _options.LocalSingleFlightTimeout = TimeSpan.Zero;
        Sut = null;
        var act = () => _ = Sut;
        act.Should().Throw<Exception>()
            .Which.GetBaseException()
            .Should().BeOfType<OptionsValidationException>()
            .Which.Message.Should().Contain(nameof(IMultilayerCacheOptions.LocalSingleFlightTimeout));
    }

    [Fact]
    public void Ctor_throws_when_LocalSingleFlightEnabled_false_with_DistributedLockEnabled_true()
    {
        _options.LocalSingleFlightEnabled = false;
        _options.DistributedLockEnabled = true;
        Sut = null;
        var act = () => _ = Sut;
        act.Should().Throw<Exception>()
            .Which.GetBaseException()
            .Should().BeOfType<OptionsValidationException>()
            .Which.Message.Should().Contain(nameof(IMultilayerCacheOptions.LocalSingleFlightEnabled));
    }

    public ValueTask InitializeAsync()
    {
        _fixture.Inject<TimeProvider>(_clock);
        _topicKey = _fixture.Create<string>();
        _changeTokenFactory = _fixture.Freeze<IChangeTokenFactory>();
        // A token that never reports a change, so an entry the local tier takes stays there; an auto-made one reports one at random and the entry is gone at once.
        _changeTokenFactory.Create(Arg.Any<string>(), Arg.Any<ITopic<ICacheEvent>>(), Arg.Any<string>(), Arg.Any<Type>())
            .Returns(_ => new TestChangeToken { ActiveChangeCallbacks = true, HasChanged = false });
        _memoryCache = new MemoryCacheFactory(_clock, Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance).Get(new InMemoryCacheOptions());
        _innerCache = _fixture.Freeze<ICache>();
        _options = new InMemoryRedisCacheOptions
        {
            DefaultExpiration = TimeSpan.FromMinutes(10),
            EntryFactory = new TestCacheEntryFactory(),
        };

        _cacheKeyStrategy = _fixture.Create<ICacheKeyStrategy>();
        _topicKeyStrategy = _fixture.Create<ITopicKeyStrategy>();
        _topicKeyStrategy.GetTopicKey<string>().Returns(_topicKey);
        _topicFactory = _fixture.Freeze<ITopicFactory>();
        _topicProvider = _fixture.Freeze<MultilayerCacheTests.ITopicProviderWithConnectionState>();
        _topic = _fixture.Freeze<ITopic<ICacheEvent>>();
        _topicFactory.Get(Arg.Any<string>()).Returns(_topicProvider);
        _topicProvider.Create(_topicKey).Returns(_topic);
        _memoryCacheFactory = _fixture.Freeze<IMemoryCacheFactory>();
        _memoryCacheFactory.Get(Arg.Any<IMemoryCacheOptions>()).Returns(_ => _memoryCache);
        _fixture.Inject<IMultilayerCacheOptions>(_options);
        _fixture.Inject<IMemoryCacheOptions>(_options);
        _cacheEventFactory = _fixture.Freeze<ICacheEventFactory>();
        _cacheEventFactory.Create(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CacheEventData>(), Arg.Any<string?>())
            .Returns(c => new TestCacheEvent
            {
                Id = c.ArgAt<string?>(3),
                Data = c.Arg<CacheEventData>(),
                Type = c.ArgAt<string>(1),
            });
        return ValueTask.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        _memoryCache?.Dispose();
        return ValueTask.CompletedTask;
    }
}
