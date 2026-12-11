using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

#pragma warning disable CA1859 // the cache is typed as the interface on purpose, so each read binds as a caller's does

/// <summary>A plain read on the InMemory provider returns the kept value of an expired key when its policy allows stale reads, and only then.</summary>
[Collection(AllocationCollection.Name)]
public sealed class StaleReadTests : IDisposable
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), FailSafeCooldown = TimeSpan.FromSeconds(30) };
    private static readonly CachePolicy StaleReads = new() { FailSafeEnabled = true, FailSafeAllowStaleReads = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), FailSafeCooldown = TimeSpan.FromSeconds(30) };
    private static readonly CacheKey Key = new("k");

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly CapturingMemoryFactory _memory;
    private readonly MultilayerCache _cache;
    private int _calls;

    public StaleReadTests()
    {
        _memory = new CapturingMemoryFactory(_clock);
        _cache = Build(NullLogger.Instance);
    }

    public enum Form
    {
        Key,
        Span,
        Handler,
        Typed,
    }

    public enum Batch
    {
        Values,
        Entries,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task GetAsync_returns_the_expired_value_under_the_option()
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);

        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");
    }

    [Fact]
    public async Task GetCacheEntryAsync_returns_it_found_and_stale_with_its_past_expiration()
    {
        var expiration = _clock.GetUtcNow() + Lifetime;
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);

        var entry = await _cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct);

        entry.Found.Should().BeTrue();
        entry.IsStale.Should().BeTrue();
        entry.Value.Should().Be("v1");
        entry.Expiration.Should().Be(expiration);
        entry.Expiration.Should().BeBefore(_clock.GetUtcNow());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Without_the_option_an_expired_value_is_a_miss(bool optionWithoutFailSafe)
    {
        var logger = new FailSafeLifetimeWarningTests.WarningLogger();
        using var cache = Build(logger);
        (await cache.GetOrAddAsync(Key, Producing("v1"), Lifetime, FailSafe, Ct)).Should().Be("v1");
        _clock.Advance(Lifetime * 2);
        var policy = optionWithoutFailSafe ? new CachePolicy { FailSafeAllowStaleReads = true } : FailSafe;

        (await cache.GetAsync<string>(Key, policy, Ct)).Should().BeNull();
        (await cache.GetCacheEntryAsync<string>(Key, policy, Ct)).Found.Should().BeFalse();

        var warnings = logger.Warnings.Where(w => w.Contains(nameof(CachePolicy.FailSafeAllowStaleReads)));
        warnings.Should().HaveCount(optionWithoutFailSafe ? 1 : 0, "a call-site policy that cannot have the option is warned about once per cache");
    }

    [Fact]
    public async Task Disposing_the_cache_reports_the_stale_reads_still_pending()
    {
        var cache = Build(NullLogger.Instance);
        (await cache.GetOrAddAsync(Key, Producing("v1"), Lifetime, FailSafe, Ct)).Should().Be("v1");
        _clock.Advance(Lifetime * 2);
        (await cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");
        (await cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");
        (await cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");

        cache.Dispose();

        _telemetry.Events.Where(e => e.Name == "uipath.caching.fail_safe.stale_read").Select(e => e.Metrics!["count"]).Should().Equal(1, 2);
    }

    [Fact]
    public async Task A_policy_that_turned_fail_safe_off_reads_without_a_warning()
    {
        var logger = new FailSafeLifetimeWarningTests.WarningLogger();
        using var cache = Build(logger);
        (await cache.GetOrAddAsync(Key, Producing("v1"), Lifetime, FailSafe, Ct)).Should().Be("v1");
        _clock.Advance(Lifetime * 2);
        var off = new CachePolicy { FailSafeEnabled = false, FailSafeAllowStaleReads = true };

        (await cache.GetAsync<string>(Key, off, Ct)).Should().BeNull();
        (await cache.GetCacheEntryAsync<string>(Key, off, Ct)).Found.Should().BeFalse();
        logger.Warnings.Should().NotContain(w => w.Contains(nameof(CachePolicy.FailSafeAllowStaleReads)), "the option does nothing once fail-safe is turned off");

        (await cache.GetAsync<string>(Key, new CachePolicy { FailSafeAllowStaleReads = true }, Ct)).Should().BeNull();
        logger.Warnings.Count(w => w.Contains(nameof(CachePolicy.FailSafeAllowStaleReads))).Should().Be(1, "the one warning is still there for a policy that cannot have the option");
    }

    [Fact]
    public async Task A_live_value_is_returned_as_before_and_is_not_stale()
    {
        await WarmAsync("v1");

        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");
        var entry = await _cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct);
        entry.Found.Should().BeTrue();
        entry.IsStale.Should().BeFalse();
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.stale_read");
    }

    [Fact]
    public async Task A_value_past_the_callers_max_stale_age_is_a_miss()
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime + TimeSpan.FromMinutes(2));
        var oneMinute = new CachePolicy { FailSafeEnabled = true, FailSafeAllowStaleReads = true, FailSafeMaxStaleAge = TimeSpan.FromMinutes(1) };

        (await _cache.GetAsync<string>(Key, oneMinute, Ct)).Should().BeNull("the caller allows one minute and the value expired two minutes ago");
        (await _cache.GetCacheEntryAsync<string>(Key, oneMinute, Ct)).Found.Should().BeFalse();
        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1", "the writer's hour has not passed");
    }

    [Fact]
    public async Task A_removed_value_is_never_returned()
    {
        await WarmAsync("v1");
        await _cache.RemoveAsync<string>(Key, Ct);
        _clock.Advance(Lifetime * 2);

        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().BeNull();
        (await _cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task After_a_newer_write_expires_a_stale_read_returns_the_newer_value()
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);
        (await _cache.SetAsync(Key, "v2", Lifetime, StaleReads, Ct)).Should().BeTrue();
        _clock.Advance(Lifetime * 2);

        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v2");
    }

    [Fact]
    public async Task A_value_generated_with_SkipFailSafe_is_never_returned()
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);
        var skipped = await _cache.GetOrAddWithExpirationAsync(Key, _ => Task.FromResult(new GeneratedValue<string>("not-found", _clock.GetUtcNow() + Lifetime) { SkipFailSafe = true }), StaleReads, Ct);
        skipped.Should().Be("not-found");
        _clock.Advance(Lifetime * 2);

        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().BeNull("neither the skipped value nor the one before it is kept");
    }

    [Theory]
    [InlineData(Form.Key)]
    [InlineData(Form.Span)]
    [InlineData(Form.Handler)]
    [InlineData(Form.Typed)]
    public async Task Every_single_key_form_returns_it(Form form)
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);
        ICache cache = _cache;
        var typed = new Cache<string>(cache, null, StaleReads);

        var value = form switch
        {
            Form.Key => await cache.GetAsync<string>(Key, StaleReads, Ct),
            Form.Span => await _cache.GetAsync<string>("k".ToCharArray().AsSpan(), StaleReads, Ct),
            Form.Handler => await cache.GetAsync<string>($"{Key.Name}", StaleReads, Ct),
            _ => await typed.GetAsync(Key, Ct),
        };

        value.Should().Be("v1");
    }

    [Fact]
    public async Task A_read_that_skips_the_local_probe_returns_it_too()
    {
        using var cache = Build(new FailSafeLifetimeWarningTests.WarningLogger());
        (await cache.GetOrAddAsync(Key, Producing("v1"), Lifetime, StaleReads, Ct)).Should().Be("v1");
        _clock.Advance(Lifetime * 2);

        (await cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1", "trace logging sends the read past the local probe");
        var entry = await cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct);
        entry.Value.Should().Be("v1");
        entry.IsStale.Should().BeTrue();
    }

    [Theory]
    [InlineData(Batch.Values)]
    [InlineData(Batch.Entries)]
    public async Task A_batch_read_never_returns_it(Batch batch)
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);

        if (batch == Batch.Values)
        {
            (await _cache.GetAsync<string>([Key], StaleReads, Ct)).Should().ContainSingle().Which.Value.Should().BeNull();
        }
        else
        {
            (await _cache.GetCacheEntriesAsync<string>([Key], StaleReads, Ct)).Should().ContainSingle().Which.Value.Found.Should().BeFalse();
        }
    }

    [Fact]
    public async Task A_stale_read_starts_no_cooldown()
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);
        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");

        (await _cache.GetOrAddAsync(Key, Producing("v2"), Lifetime, StaleReads, Ct)).Should().Be("v2", "a cooldown would have answered the kept value without the generator");
        _calls.Should().Be(2);
    }

    [Fact]
    public async Task A_stale_read_runs_no_generator_and_no_revalidation()
    {
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeAllowStaleReads = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), RehydrateEnabled = true, Rehydrate = new RehydrateOptions { Threshold = 0.8 } };
        var contexts = new List<GeneratorContext<string>>();
        Task<GeneratorResult<string>> Recording(string value, GeneratorContext<string> context, CancellationToken token)
        {
            contexts.Add(context);
            return Task.FromResult(context.Modified(value, "e:" + value, _clock.GetUtcNow(), _clock.GetUtcNow() + Lifetime));
        }

        (await ((IConditionalRefreshCache)_cache).GetOrAddAsync<string, string>(Key, "v1", Recording, policy, Ct)).Should().Be("v1");
        _clock.Advance(Lifetime * 2);

        var entry = await _cache.GetCacheEntryAsync<string>(Key, policy, Ct);
        (await _cache.GetAsync<string>(Key, policy, Ct)).Should().Be("v1");

        entry.IsStale.Should().BeTrue();
        entry.Metadata!["etag"].Should().Be("e:v1", "the stale entry carries the validators for a caller that revalidates itself");
        contexts.Should().ContainSingle("only the warm-up ran the generator");
        _telemetry.Events.Should().NotContain(e => e.Name.StartsWith("uipath.caching.rehydrate", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_stale_read_keeps_no_live_entry()
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);
        _memory.Local.TryGetValue(Key.Name, out _).Should().BeFalse();
        var entries = _memory.Local.GetCurrentStatistics()!.CurrentEntryCount;

        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");
        (await _cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct)).IsStale.Should().BeTrue();

        (await _cache.ContainsAsync<string>(Key, Ct)).Should().BeFalse();
        _memory.Local.GetCurrentStatistics()!.CurrentEntryCount.Should().Be(entries);
    }

    [Fact]
    public async Task ContainsAsync_and_TimeToLiveAsync_answer_for_the_live_value()
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);

        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");
        (await _cache.ContainsAsync<string>(Key, Ct)).Should().BeFalse();
        (await _cache.TimeToLiveAsync<string>(Key, Ct)).Should().BeNull();
        (await _cache.ExpireTimeAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_stale_cached_null_is_found_stale_and_null()
    {
        using var cache = Build(NullLogger.Instance, cacheNullValues: true);
        (await cache.SetAsync<string?>(Key, null, Lifetime, StaleReads, Ct)).Should().BeTrue();
        _clock.Advance(Lifetime * 2);

        var entry = await cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct);

        entry.Found.Should().BeTrue();
        entry.IsStale.Should().BeTrue();
        entry.Value.Should().BeNull();
    }

    [Fact]
    public async Task After_the_option_goes_off_the_kept_value_is_a_miss_for_plain_reads_and_still_serves_the_fallback()
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);
        (await _cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");

        (await _cache.GetAsync<string>(Key, FailSafe, Ct)).Should().BeNull("the option is read per call");
        (await _cache.GetCacheEntryAsync<string>(Key, FailSafe, Ct)).Found.Should().BeFalse();

        (await _cache.GetOrAddAsync(Key, Throwing, Lifetime, FailSafe, Ct)).Should().Be("v1", "the change dropped nothing");
    }

    [Fact]
    public async Task A_local_miss_under_a_policy_without_the_option_allocates_what_it_did()
    {
        await WarmAsync("v1");
        _clock.Advance(Lifetime * 2);
        var absent = new CacheKey("absent");
        ICache cache = _cache;

        AllocatedBy(() => Complete(cache.GetAsync<string>(Key, FailSafe, Ct))).Should().Be(0, "the kept value is not looked at");
        AllocatedBy(() => Complete(cache.GetAsync<string>(absent, null, Ct))).Should().Be(0);
        AllocatedBy(() => Complete(cache.GetCacheEntryAsync<string>(Key, FailSafe, Ct))).Should().Be(0);
        AllocatedBy(() => Complete(cache.GetCacheEntryAsync<string>(absent, null, Ct))).Should().Be(0);
    }

    public void Dispose() => _cache.Dispose();

    private static T Complete<T>(ValueTask<T> pending) => pending.IsCompletedSuccessfully ? pending.Result : pending.AsTask().GetAwaiter().GetResult();

    /// <summary>The fewest bytes the current thread allocates across a thousand warm calls in any of ten rounds: a per-call allocation shows in every round, a one-off from tiered JIT in one.</summary>
    private static long AllocatedBy(Action read)
    {
        var fewest = long.MaxValue;
        for (var round = 0; round < 10 && fewest > 0; round++)
        {
            for (var i = 0; i < 1_000; i++)
            {
                read();
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < 1_000; i++)
            {
                read();
            }

            fewest = Math.Min(fewest, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return fewest;
    }

    private async Task WarmAsync(string value) =>
        (await _cache.GetOrAddAsync(Key, Producing(value), Lifetime, StaleReads, Ct)).Should().Be(value);

    private Task<string?> Throwing(CancellationToken token)
    {
        Interlocked.Increment(ref _calls);
        return Task.FromException<string?>(new InvalidOperationException("down"));
    }

    private Func<CancellationToken, Task<string?>> Producing(string? value) => _ =>
    {
        Interlocked.Increment(ref _calls);
        return Task.FromResult(value);
    };

    private MultilayerCache Build(Microsoft.Extensions.Logging.ILogger logger, bool cacheNullValues = false)
    {
        var options = new InMemoryCacheOptions { TrackStatistics = true, CacheNullValues = cacheNullValues };
        return RunTables.Track(new MultilayerCache(
            KnownCacheProviderNames.InMemory,
            NullCache.Instance,
            _memory,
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
            logger: logger));
    }

    /// <summary>Builds real local tiers and keeps the last one, so a test reads what the tier holds.</summary>
    private sealed class CapturingMemoryFactory(TimeProvider clock) : IMemoryCacheFactory
    {
        private readonly MemoryCacheFactory _inner = new(clock, NullLoggerFactory.Instance);

        public MemoryCache Local { get; private set; } = null!;

        public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => Local = (MemoryCache)_inner.Get(memoryOptions);
    }
}
