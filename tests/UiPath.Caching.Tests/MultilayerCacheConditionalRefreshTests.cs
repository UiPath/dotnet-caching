using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>Conditional refresh on the memory-only multilayer cache without fail-safe: the generator gets no previous value, and its validators are stored with the value.</summary>
public sealed class MultilayerCacheConditionalRefreshTests : IDisposable
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly CachePolicy Policy = new() { DistributedExpiration = Lifetime };
    private static readonly CacheKey Key = new("k");
    private static readonly DateTimeOffset Modified1 = new(2025, 6, 1, 0, 0, 0, TimeSpan.Zero);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly List<GeneratorContext<string>> _contexts = [];
    private readonly MultilayerCache _cache;

    public MultilayerCacheConditionalRefreshTests() => _cache = Build(new InMemoryCacheOptions());

    public enum Factory
    {
        Custom,
        Delegating,
        Relabeling,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private ICache Cache => _cache;

    [Fact]
    public async Task The_first_call_runs_the_generator_with_no_previous_value()
    {
        var value = await Cache.GetOrAddAsync<string, string>(Key, "v1", Recording, Policy, Ct);

        value.Should().Be("v1");
        _contexts.Should().ContainSingle().Which.HasPreviousValue.Should().BeFalse();
    }

    [Fact]
    public async Task A_hit_does_not_run_the_generator()
    {
        (await Cache.GetOrAddAsync<string, string>(Key, "v1", Recording, Policy, Ct)).Should().Be("v1");

        (await Cache.GetOrAddAsync<string, string>(Key, "v2", Recording, Policy, Ct)).Should().Be("v1");

        _contexts.Should().ContainSingle();
    }

    [Fact]
    public async Task After_expiry_without_fail_safe_the_context_is_empty()
    {
        (await Cache.GetOrAddAsync<string, string>(Key, "v1", Recording, Policy, Ct)).Should().Be("v1");
        _clock.Advance(Lifetime * 2);

        (await Cache.GetOrAddAsync<string, string>(Key, "v2", Recording, Policy, Ct)).Should().Be("v2");

        _contexts.Should().HaveCount(2);
        _contexts[1].HasPreviousValue.Should().BeFalse("the expired entry is gone and nothing kept it");
    }

    [Fact]
    public async Task Modified_stores_the_value_and_its_validators()
    {
        (await Cache.GetOrAddAsync<string, string>(Key, "v1", Recording, Policy, Ct)).Should().Be("v1");

        var entry = await _cache.GetCacheEntryAsync<string>(Key, Policy, Ct);

        entry.Value.Should().Be("v1");
        entry.Metadata.Should().NotBeNull();
        entry.Metadata!["etag"].Should().Be("e:v1");
        entry.Metadata.Should().ContainKey("last-modified");
    }

    [Theory]
    [InlineData(Factory.Custom)]
    [InlineData(Factory.Delegating)]
    [InlineData(Factory.Relabeling)]
    public async Task Modified_without_validators_passes_null_metadata_to_a_custom_factory(Factory factory)
    {
        var label = new Dictionary<string, string?> { ["tenant"] = "t1" };
        ICacheEntryFactory entries = factory switch
        {
            Factory.Custom => new TestCacheEntryFactory(),
            Factory.Delegating => new DelegatingCacheEntryFactory(),
            _ => new DelegatingCacheEntryFactory(label),
        };
        var shown = factory == Factory.Relabeling ? label : null;
        using var cache = Build(new InMemoryCacheOptions { EntryFactory = entries });
        var policy = new CachePolicy
        {
            DistributedExpiration = TimeSpan.FromHours(1),
            RehydrateEnabled = true,
            Rehydrate = new RehydrateOptions { Threshold = 0.8 },
        };
        var deadline = _clock.GetUtcNow() + Lifetime;
        await ((ICache)cache).GetOrAddAsync<string, DateTimeOffset>(Key, deadline, static (expiration, context, _) => Task.FromResult(context.Modified("v1", expiration: expiration)), policy, Ct);

        var entry = await cache.GetCacheEntryAsync<string>(Key, policy, Ct);
        entry.Value.Should().Be("v1");
        entry.Metadata.Should().BeSameAs(shown);

        _clock.Advance(TimeSpan.FromSeconds(30));
        static Task<GeneratorResult<string>> Refresh(int _, GeneratorContext<string> context, CancellationToken token) => Task.FromResult(context.Modified("v2"));
        (await ((ICache)cache).GetOrAddAsync<string, int>(Key, 0, Refresh, policy, Ct)).Should().Be("v1");
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.rehydrate.triggered");

        _clock.Advance(TimeSpan.FromSeconds(20));
        (await ((ICache)cache).GetOrAddAsync<string, int>(Key, 0, Refresh, policy, Ct)).Should().Be("v1");
        await _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name is "uipath.caching.rehydrate.succeeded" or "uipath.caching.rehydrate.failed"), Ct);
        var refreshed = await cache.GetCacheEntryAsync<string>(Key, policy, Ct);
        refreshed.Value.Should().Be("v2");
        refreshed.Metadata.Should().BeSameAs(shown);
    }

    [Fact]
    public async Task A_snapshot_through_a_delegating_factory_reports_the_local_cap()
    {
        var cap = TimeSpan.FromMinutes(1);
        var policy = new CachePolicy { DistributedExpiration = TimeSpan.FromHours(1) };
        using var cache = Build(new InMemoryCacheOptions { EntryFactory = new DelegatingCacheEntryFactory(), LocalMaxExpiration = cap });
        var capped = _clock.GetUtcNow() + cap;
        (await ((ICache)cache).GetOrAddAsync<string, string>(Key, "v1", Recording, policy, Ct)).Should().Be("v1");
        _clock.Advance(TimeSpan.FromSeconds(1));

        var snapshot = await cache.ReadSnapshotAsync<string>(Key, policy, Ct);

        snapshot.Outcome.Should().Be(SnapshotOutcome.Found);
        var entry = snapshot.Entry!;
        entry.Value.Should().Be("v1");
        entry.Expiration.Should().Be(capped);
        entry.Metadata!["etag"].Should().Be("e:v1");
        entry.GetType().Should().Be(new CacheEntryFactory().Create("v1", capped).GetType(), "a public read returns the factory's own entry type");
    }

    [Fact]
    public async Task Interned_entries_keep_the_rehydrate_lifetime_of_each_key()
    {
        var factory = new InterningEntryFactory(_clock.GetUtcNow().AddSeconds(10));
        using var cache = Build(new InMemoryCacheOptions { EntryFactory = factory });
        var policy = new CachePolicy
        {
            DistributedExpiration = Lifetime,
            RehydrateEnabled = true,
            Rehydrate = new RehydrateOptions { Threshold = 0.8 },
        };
        CacheKey first = "a";
        CacheKey second = "b";
        await ((ICache)cache).GetOrAddAsync<string, DateTimeOffset>(first, factory.Deadline, Seed, policy, Ct);
        _clock.Advance(TimeSpan.FromSeconds(5));
        await ((ICache)cache).GetOrAddAsync<string, DateTimeOffset>(second, factory.Deadline, Seed, policy, Ct);

        _clock.Advance(TimeSpan.FromSeconds(3.5));
        (await ((ICache)cache).GetOrAddAsync<string, int>(second, 0, Refresh, policy, Ct)).Should().Be("seed");
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.rehydrate.triggered");
        (await ((ICache)cache).GetOrAddAsync<string, int>(first, 0, Refresh, policy, Ct)).Should().Be("seed");
        _telemetry.Events.Should().ContainSingle(e => e.Name == "uipath.caching.rehydrate.triggered");
        await _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name is "uipath.caching.rehydrate.succeeded" or "uipath.caching.rehydrate.failed"), Ct);

        var refreshed = await cache.GetCacheEntryAsync<string>(first, policy, Ct);
        refreshed.Value.Should().Be("refreshed");
        refreshed.Metadata.Should().BeNull();
        var held = await cache.GetCacheEntryAsync<string>(second, policy, Ct);
        held.Should().BeSameAs(factory.SharedEntry);
        held.Metadata.Should().BeNull();
        (await cache.GetCacheEntryAsync<string>(second.Name.ToCharArray(), policy, Ct)).Should().BeSameAs(held);
        var batch = await cache.GetCacheEntriesAsync<string>([first, second], policy, Ct);
        batch[1].Value.Should().BeSameAs(held);

        static Task<GeneratorResult<string>> Seed(DateTimeOffset expiration, GeneratorContext<string> context, CancellationToken token) =>
            Task.FromResult(context.Modified("seed", expiration: expiration));

        static Task<GeneratorResult<string>> Refresh(int _, GeneratorContext<string> context, CancellationToken token) =>
            Task.FromResult(context.Modified("refreshed"));
    }

    [Fact]
    public async Task A_generator_expiration_wins_over_the_policy_duration()
    {
        var deadline = _clock.GetUtcNow().AddSeconds(10);
        var calls = 0;
        Task<GeneratorResult<string>> Generate(DateTimeOffset expiration, GeneratorContext<string> context, CancellationToken token)
        {
            calls++;
            return Task.FromResult(context.Modified("v1", expiration: expiration));
        }

        (await Cache.GetOrAddAsync<string, DateTimeOffset>(Key, deadline, Generate, Policy, Ct)).Should().Be("v1");

        (await _cache.GetCacheEntryAsync<string>(Key, Policy, Ct)).Expiration.Should().Be(deadline);
        _clock.Advance(TimeSpan.FromSeconds(11));
        (await Cache.GetOrAddAsync<string, DateTimeOffset>(Key, deadline.AddMinutes(1), Generate, Policy, Ct)).Should().Be("v1");
        calls.Should().Be(2, "the entry expired at the generator's deadline, well before the policy duration");
    }

    [Theory]
    [InlineData(false, 2)]
    [InlineData(true, 1)]
    public async Task A_null_from_Modified_follows_CacheNullValues(bool cacheNullValues, int expectedCalls)
    {
        using var cache = Build(new InMemoryCacheOptions { CacheNullValues = cacheNullValues });
        var calls = 0;
        Task<GeneratorResult<string>> Generate(int _, GeneratorContext<string> context, CancellationToken token)
        {
            calls++;
            return Task.FromResult(context.Modified(null));
        }

        (await ((ICache)cache).GetOrAddAsync<string, int>(Key, 0, Generate, Policy, Ct)).Should().BeNull();
        (await ((ICache)cache).GetOrAddAsync<string, int>(Key, 0, Generate, Policy, Ct)).Should().BeNull();

        calls.Should().Be(expectedCalls);
    }

    [Fact]
    public async Task Joined_callers_share_one_generator_run()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        async Task<GeneratorResult<string>> Generate(int _, GeneratorContext<string> context, CancellationToken token)
        {
            Interlocked.Increment(ref calls);
            await release.Task.WaitAsync(token);
            return context.Modified("v1");
        }

        var first = Cache.GetOrAddAsync<string, int>(Key, 0, Generate, Policy, Ct).AsTask();
        var second = Cache.GetOrAddAsync<string, int>(Key, 0, Generate, Policy, Ct).AsTask();
        release.SetResult();

        (await first).Should().Be("v1");
        (await second).Should().Be("v1");
        calls.Should().Be(1);
    }

    [Fact]
    public async Task NotModified_without_a_previous_value_fails_the_call_and_stores_nothing()
    {
        var act = async () => await Cache.GetOrAddAsync<string, int>(Key, 0, static (_, context, _) => Task.FromResult(context.NotModified()), Policy, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>();
        (await _cache.GetCacheEntryAsync<string>(Key, Policy, Ct)).Found.Should().BeFalse();
    }

    public void Dispose() => _cache.Dispose();

    private Task<GeneratorResult<string>> Recording(string value, GeneratorContext<string> context, CancellationToken token)
    {
        _contexts.Add(context);
        return Task.FromResult(context.Modified(value, "e:" + value, Modified1));
    }

    private MultilayerCache Build(InMemoryCacheOptions options)
    {
        options.TrackStatistics = false;
        return RunTables.Track(new MultilayerCache(
            KnownCacheProviderNames.InMemory,
            NullCache.Instance,
            new MemoryCacheFactory(_clock, NullLoggerFactory.Instance),
            NullChangeTokenFactory.Instance,
            NullTopicFactory.Instance,
            NullCacheEventFactory.Instance,
            _telemetry,
            options,
            options,
            new CacheOptions { KeyNamespace = "test" },
            distributedLock: NullDistributedLock.Instance,
            policyFactory: NullCachePolicyFactory.Instance,
            clock: _clock,
            logger: NullLogger.Instance));
    }

    private sealed class InterningEntryFactory(DateTimeOffset deadline) : ICacheEntryFactory
    {
        public DateTimeOffset Deadline { get; } = deadline;

        public TestCacheEntry<string>? SharedEntry { get; private set; }

        public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = null)
        {
            if (typeof(T) == typeof(string) && value is "seed" && expiration == Deadline)
            {
                SharedEntry ??= new TestCacheEntry<string> { Value = "seed", Expiration = expiration, Metadata = properties };
                return (ICacheEntry<T>)SharedEntry;
            }

            return new TestCacheEntry<T> { Value = value, Expiration = expiration, Metadata = properties };
        }
    }
}
