using System.Diagnostics.CodeAnalysis;
using UiPath.Caching.Locking;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

public class MultilayerCachePerNamePolicyWiringTests : IAsyncLifetime
{
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    private ICache _innerCache = default!;
    private global::Microsoft.Extensions.Caching.Memory.IMemoryCache _memoryCache = default!;
    private ICacheKeyStrategy _cacheKeyStrategy = default!;
    private ITopicKeyStrategy _topicKeyStrategy = default!;
    private ITopicFactory _topicFactory = default!;
    private MultilayerCachePerNameLockTests.ITopicProviderWithConnectionState _topicProvider = default!;
    private ITopic<ICacheEvent> _topic = default!;
    private global::UiPath.Caching.IMemoryCacheFactory _memoryCacheFactory = default!;
    private InMemoryRedisCacheOptions _options = default!;
    private CacheKey _cacheKey = default!;
    private TopicKey _topicKey = default!;

    [AllowNull]
    private MultilayerCache Sut { get => field ??= RunTables.Track(_fixture.Create<MultilayerCache>()); set; }

    [Fact]
    public async Task GetOrAdd_uses_policy_DistributedExpiration_when_caller_omits_expiration()
    {
        var token = TestContext.Current.CancellationToken;
        var policyTtl = TimeSpan.FromMinutes(7);
        var policy = new CachePolicy { DistributedExpiration = policyTtl };
        static Task<string?> Generator(CancellationToken _) => Task.FromResult<string?>("v");

        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<string?>>)Generator, policy, token);

        await _innerCache.Received(1).TryFillAsync<string>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() > policyTtl - TimeSpan.FromSeconds(5) && d - _fixture.Create<TimeProvider>().GetUtcNow() < policyTtl + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task GetOrAdd_caller_expiration_beats_policy_DistributedExpiration()
    {
        var token = TestContext.Current.CancellationToken;
        var callerTtl = TimeSpan.FromMinutes(2);
        var policy = new CachePolicy { DistributedExpiration = TimeSpan.FromMinutes(7) };
        static Task<string?> Generator(CancellationToken _) => Task.FromResult<string?>("v");

        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<string?>>)Generator, callerTtl, policy, token);

        await _innerCache.Received(1).TryFillAsync<string>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() > callerTtl - TimeSpan.FromSeconds(5) && d - _fixture.Create<TimeProvider>().GetUtcNow() < callerTtl + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task GetOrAdd_picks_up_DefaultCachePolicy_when_caller_passes_null_policy()
    {
        var token = TestContext.Current.CancellationToken;
        var defaultTtl = TimeSpan.FromMinutes(9);
        var defaultPolicy = new CachePolicy { DistributedExpiration = defaultTtl };
        _options.DefaultExpiration = null;
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        static Task<string?> Generator(CancellationToken _) => Task.FromResult<string?>("v");

        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<string?>>)Generator, policy: null, token: token);

        await _innerCache.Received(1).TryFillAsync<string>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() > defaultTtl - TimeSpan.FromSeconds(5) && d - _fixture.Create<TimeProvider>().GetUtcNow() < defaultTtl + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task GetOrAdd_falls_back_to_cache_options_DefaultExpiration_when_policy_omits_TTL()
    {
        var token = TestContext.Current.CancellationToken;
        var defaultPolicy = new CachePolicy { Lock = new LockProfile { LocalSingleFlightEnabled = false } };
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        static Task<string?> Generator(CancellationToken _) => Task.FromResult<string?>("v");

        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<string?>>)Generator, policy: null, token: token);

        var optionsTtl = _options.DefaultExpiration!.Value;
        await _innerCache.Received(1).TryFillAsync<string>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() > optionsTtl - TimeSpan.FromSeconds(5) && d - _fixture.Create<TimeProvider>().GetUtcNow() < optionsTtl + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_falls_back_to_the_library_default_when_nothing_configures_a_TTL()
    {
        _options.DefaultExpiration = null;
        _fixture.Inject(new CacheOptions { KeyNamespace = "test" });
        Sut = null;

        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, "v", (CachePolicy?)null, TestContext.Current.CancellationToken);

        var floor = CachePolicy.DefaultDistributedExpiration;
        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() > floor - TimeSpan.FromSeconds(5) && d - _fixture.Create<TimeProvider>().GetUtcNow() < floor + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    /// <summary>An unbounded lifetime is still reachable, by configuring it rather than omitting it.</summary>
    [Fact]
    public async Task SetAsync_stores_unbounded_when_the_default_is_configured_TimeSpan_MaxValue()
    {
        _options.DefaultExpiration = TimeSpan.MaxValue;
        _fixture.Inject(new CacheOptions { KeyNamespace = "test" });
        Sut = null;

        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, "v", (CachePolicy?)null, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey, "v", DateTimeOffset.MaxValue, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    /// <summary>Jittering the unbounded sentinel would clamp it under <see cref="DateTimeOffset.MaxValue"/> and put the key back on EXPIRE.</summary>
    [Fact]
    public async Task SetAsync_keeps_an_unbounded_default_unbounded_when_the_policy_jitters()
    {
        _options.DefaultExpiration = TimeSpan.MaxValue;
        _fixture.Inject(new CacheOptions { KeyNamespace = "test" });
        Sut = null;

        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        var jittered = new CachePolicy { JitterMaxDuration = TimeSpan.FromMinutes(5) };
        await Sut.SetAsync(_cacheKey, "v", jittered, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey, "v", DateTimeOffset.MaxValue, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_uses_DefaultCachePolicy_DistributedExpiration_when_caller_omits_expiration()
    {
        var defaultTtl = TimeSpan.FromMinutes(9);
        var defaultPolicy = new CachePolicy { DistributedExpiration = defaultTtl };
        _options.DefaultExpiration = null;
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, "v", (CachePolicy?)null, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() > defaultTtl - TimeSpan.FromSeconds(5) && d - _fixture.Create<TimeProvider>().GetUtcNow() < defaultTtl + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_falls_back_to_cache_options_DefaultExpiration_when_policy_omits_TTL()
    {
        // Default policy with no DistributedExpiration → SetAsync uses _multiLayerCacheOptions.DefaultExpiration.
        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, "v", (CachePolicy?)null, TestContext.Current.CancellationToken);

        var optionsTtl = _options.DefaultExpiration!.Value;
        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() > optionsTtl - TimeSpan.FromSeconds(5) && d - _fixture.Create<TimeProvider>().GetUtcNow() < optionsTtl + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task GetCacheEntry_L2_hit_populates_L1_with_DefaultCachePolicy_LocalExpiration()
    {
        // Provider's LocalMaxExpiration is unset, so user DefaultCachePolicy.LocalExpiration fills
        // the gap and governs the read-from-L2 populate path on L1. (When provider sets its own,
        // provider wins per the "specific over generic" precedence.)
        var policyCap = TimeSpan.FromMinutes(1);
        _options.LocalMaxExpiration = null;
        var defaultPolicy = new CachePolicy { LocalExpiration = policyCap };
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        var cacheEntry = _fixture.Freeze<Microsoft.Extensions.Caching.Memory.ICacheEntry>();
        _memoryCache.CreateEntry(Arg.Any<object>()).Returns(cacheEntry);
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = "v", Found = true, Expiration = _fixture.Create<TimeProvider>().GetUtcNow().AddHours(1) });

        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: TestContext.Current.CancellationToken);

        var nowPlusPolicyCap = _fixture.Create<TimeProvider>().GetUtcNow().Add(policyCap);
        cacheEntry.AbsoluteExpiration.Should().BeCloseTo(nowPlusPolicyCap,
            TimeSpan.FromSeconds(5),
            "the L1 entry's absolute expiration must come from policy.LocalExpiration, not from LocalMaxExpiration or the L2 entry's 1-hour TTL");
    }

    [Fact]
    public async Task GetCacheEntry_L2_hit_populates_L1_with_caller_supplied_policy_LocalExpiration()
    {
        // Caller passes an explicit policy with LocalExpiration = 2 min. Provider LocalMaxExpiration is 10 min.
        // The L1 populate must apply the CALLER-supplied policy's cap, not the cache-wide one.
        var callerPolicyCap = TimeSpan.FromMinutes(2);
        var callerPolicy = new CachePolicy { LocalExpiration = callerPolicyCap };
        _options.LocalMaxExpiration = TimeSpan.FromMinutes(10);

        var cacheEntry = _fixture.Freeze<Microsoft.Extensions.Caching.Memory.ICacheEntry>();
        _memoryCache.CreateEntry(Arg.Any<object>()).Returns(cacheEntry);
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = "v", Found = true, Expiration = _fixture.Create<TimeProvider>().GetUtcNow().AddHours(1) });

        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, callerPolicy, TestContext.Current.CancellationToken);

        var nowPlusCallerCap = _fixture.Create<TimeProvider>().GetUtcNow().Add(callerPolicyCap);
        cacheEntry.AbsoluteExpiration.Should().BeCloseTo(nowPlusCallerCap,
            TimeSpan.FromSeconds(5),
            "the L1 entry's absolute expiration must come from the CALLER-supplied policy.LocalExpiration, not from LocalMaxExpiration or the L2 entry's 1-hour TTL");
    }

    [Fact]
    public async Task RefreshAsync_uses_DefaultCachePolicy_DistributedExpiration_when_caller_omits_expiration()
    {
        // Provider's DefaultExpiration is unset so user DefaultCachePolicy.DistributedExpiration
        // fills the gap; RefreshAsync(key, policy: null) extends to the user's 7 min.
        var policyTtl = TimeSpan.FromMinutes(7);
        var defaultPolicy = new CachePolicy { DistributedExpiration = policyTtl };
        _options.DefaultExpiration = null;
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        _innerCache.RefreshAsync<string>(_cacheKey, Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.RefreshAsync<string>(_cacheKey, policy: null, token: TestContext.Current.CancellationToken);

        await _innerCache.Received(1).RefreshAsync<string>(
            _cacheKey,
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() > policyTtl - TimeSpan.FromSeconds(5)
                && d - _fixture.Create<TimeProvider>().GetUtcNow() < policyTtl + TimeSpan.FromSeconds(5)),
                Arg.Any<CachePolicy?>(),
                Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_jitters_policy_derived_expiration_within_max()
    {
        var baseTtl = TimeSpan.FromMinutes(5);
        var maxJitter = TimeSpan.FromSeconds(30);
        var defaultPolicy = new CachePolicy { DistributedExpiration = baseTtl, JitterMaxDuration = maxJitter };
        _options.DefaultExpiration = null;
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, "v", (CachePolicy?)null, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() >= baseTtl - TimeSpan.FromSeconds(5)
                && d - _fixture.Create<TimeProvider>().GetUtcNow() <= baseTtl + maxJitter + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_honors_caller_explicit_expiration_without_jitter()
    {
        var maxJitter = TimeSpan.FromMinutes(1);
        var defaultPolicy = new CachePolicy { JitterMaxDuration = maxJitter };
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        var callerTtl = TimeSpan.FromMinutes(2);

        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, "v", callerTtl, policy: null, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() > callerTtl - TimeSpan.FromSeconds(5)
                && d - _fixture.Create<TimeProvider>().GetUtcNow() < callerTtl + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task GetOrAdd_jitters_policy_derived_expiration_within_max()
    {
        var baseTtl = TimeSpan.FromMinutes(5);
        var maxJitter = TimeSpan.FromSeconds(30);
        var defaultPolicy = new CachePolicy { DistributedExpiration = baseTtl, JitterMaxDuration = maxJitter };
        _options.DefaultExpiration = null;
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        static Task<string?> Generator(CancellationToken _) => Task.FromResult<string?>("v");

        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });

        await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<string?>>)Generator, policy: null, token: TestContext.Current.CancellationToken);

        await _innerCache.Received(1).TryFillAsync<string>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() >= baseTtl - TimeSpan.FromSeconds(5)
                && d - _fixture.Create<TimeProvider>().GetUtcNow() <= baseTtl + maxJitter + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_jitters_options_DefaultExpiration_when_policy_DistributedExpiration_is_null()
    {
        var optionsTtl = _options.DefaultExpiration!.Value;
        var maxJitter = TimeSpan.FromSeconds(30);
        var defaultPolicy = new CachePolicy { JitterMaxDuration = maxJitter }; // no DistributedExpiration
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, "v", policy: null, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() >= optionsTtl - TimeSpan.FromSeconds(5)
                && d - _fixture.Create<TimeProvider>().GetUtcNow() <= optionsTtl + maxJitter + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_DateTimeOffset_overload_jitters_when_caller_passes_null()
    {
        var baseTtl = TimeSpan.FromMinutes(5);
        var maxJitter = TimeSpan.FromSeconds(30);
        var defaultPolicy = new CachePolicy { DistributedExpiration = baseTtl, JitterMaxDuration = maxJitter };
        _options.DefaultExpiration = null;
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, "v", policy: null, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() >= baseTtl - TimeSpan.FromSeconds(5)
                && d - _fixture.Create<TimeProvider>().GetUtcNow() <= baseTtl + maxJitter + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_bulk_KeyValuePair_overload_jitters_policy_derived_expiration()
    {
        var baseTtl = TimeSpan.FromMinutes(5);
        var maxJitter = TimeSpan.FromSeconds(30);
        var defaultPolicy = new CachePolicy { DistributedExpiration = baseTtl, JitterMaxDuration = maxJitter };
        _options.DefaultExpiration = null;
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        _innerCache.SetAsync<string?>(Arg.Any<KeyValuePair<CacheKey, string?>[]>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        var keyValues = new[] { new KeyValuePair<CacheKey, string?>(_cacheKey, "v") };
        await Sut.SetAsync(keyValues, (CachePolicy?)null, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).SetAsync<string?>(
            Arg.Any<KeyValuePair<CacheKey, string?>[]>(),
            Arg.Is<DateTimeOffset>(d => d - _fixture.Create<TimeProvider>().GetUtcNow() >= baseTtl - TimeSpan.FromSeconds(5)
                && d - _fixture.Create<TimeProvider>().GetUtcNow() <= baseTtl + maxJitter + TimeSpan.FromSeconds(5)),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SetAsync_jitter_actually_varies_across_calls()
    {
        // Capture per-call relative TTL (expireAt − now_at_capture) so wall-clock drift across
        // the 30 iterations doesn't masquerade as jitter variance on a contended CI agent.
        var baseTtl = TimeSpan.FromSeconds(1);
        var maxJitter = TimeSpan.FromSeconds(10);
        var defaultPolicy = new CachePolicy { DistributedExpiration = baseTtl, JitterMaxDuration = maxJitter };
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        var ttls = new List<TimeSpan>();
        _innerCache.SetAsync<string?>(_cacheKey,
            Arg.Any<string?>(),
                Arg.Do<DateTimeOffset>(d => ttls.Add(d - _fixture.Create<TimeProvider>().GetUtcNow())),
                Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        for (int i = 0; i < 30; i++)
        {
            await Sut.SetAsync(_cacheKey, "v", (CachePolicy?)null, TestContext.Current.CancellationToken);
        }

        ttls.Should().HaveCount(30);
        (ttls.Max() - ttls.Min()).Should().BeGreaterThan(TimeSpan.FromSeconds(1),
            "across 30 draws with maxJitter=10s, per-call TTL spread should clearly exceed 1s — a no-op ApplyJitter would produce zero spread independent of wall-clock time");
    }

    [Fact]
    public async Task SetAsync_with_a_per_call_unbounded_duration_stores_unbounded()
    {
        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        await Sut.SetAsync(_cacheKey, "v", TimeSpan.MaxValue, (CachePolicy?)null, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey, "v", DateTimeOffset.MaxValue, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task GetOrAdd_with_a_per_call_unbounded_duration_stores_unbounded()
    {
        static Task<string?> Generator(CancellationToken _) => Task.FromResult<string?>("v");
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = null });

        await Sut.GetOrAddAsync(_cacheKey, Generator, TimeSpan.MaxValue, policy: null, TestContext.Current.CancellationToken);

        await _innerCache.Received(1).TryFillAsync<string>(
            _cacheKey, "v", DateTimeOffset.MaxValue, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    /// <summary>An L1 cap of "no cap" must not throw on the way to comparing against it.</summary>
    [Fact]
    public async Task GetCacheEntry_L2_hit_populates_L1_uncapped_when_LocalMaxExpiration_is_unbounded()
    {
        _options.LocalMaxExpiration = TimeSpan.MaxValue;
        var l2Expiration = _fixture.Create<TimeProvider>().GetUtcNow().AddHours(1);

        var cacheEntry = _fixture.Freeze<Microsoft.Extensions.Caching.Memory.ICacheEntry>();
        _memoryCache.CreateEntry(Arg.Any<object>()).Returns(cacheEntry);
        _innerCache.GetCacheEntryAsync<string>(_cacheKey, Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new TestCacheEntry<string?> { Value = "v", Found = true, Expiration = l2Expiration });

        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, TestContext.Current.CancellationToken);

        cacheEntry.AbsoluteExpiration.Should().Be(l2Expiration);
    }

    [Fact]
    public async Task SetAsync_survives_an_absurd_JitterMaxDuration()
    {
        var baseTtl = TimeSpan.FromHours(1);
        var defaultPolicy = new CachePolicy { DistributedExpiration = baseTtl, JitterMaxDuration = TimeSpan.MaxValue };
        _fixture.Inject(new CacheOptions { DefaultCachePolicy = defaultPolicy, KeyNamespace = "test" });
        Sut = null;

        _innerCache.SetAsync<string?>(_cacheKey, Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>())
            .Returns(_ => true);

        Func<Task> act = async () =>
            await Sut.SetAsync(_cacheKey, "v", (CachePolicy?)null, TestContext.Current.CancellationToken);

        await act.Should().NotThrowAsync(
            "the jitter draw is bounded under TimeSpan.MaxValue and the clock saturates the deadline, so an absurd JitterMaxDuration can't crash writes");

        await _innerCache.Received(1).SetAsync<string?>(
            _cacheKey,
            "v",
            Arg.Is<DateTimeOffset>(d => d <= DateTimeOffset.MaxValue),
            Arg.Any<CachePolicy?>(),
            Arg.Any<CancellationToken>());
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _cacheKey = _fixture.Create<string>();
        _topicKey = _fixture.Create<string>();
        _innerCache = RedisLikeTier.Freeze(_fixture);
        _memoryCache = _fixture.Freeze<global::Microsoft.Extensions.Caching.Memory.IMemoryCache>();
        _fixture.Freeze<IDistributedLock>();
        _options = new InMemoryRedisCacheOptions
        {
            // These tests assume a tier that is never seen as disconnected; the ones about disconnection turn the monitor on.
            ConnectionMonitorEnabled = false,
            DefaultExpiration = TimeSpan.FromMinutes(10),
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
        _memoryCacheFactory = _fixture.Freeze<global::UiPath.Caching.IMemoryCacheFactory>();
        _memoryCacheFactory.Get(Arg.Any<IMemoryCacheOptions>()).Returns(_memoryCache);
        _fixture.Freeze<ICacheEventFactory>();
        return ValueTask.CompletedTask;
    }
}
