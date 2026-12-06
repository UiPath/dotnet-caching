#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using System.Collections.Concurrent;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary><see cref="CachePolicy.FailSafeDistributedReadTimeout"/>: a slow inner read of a get-or-add miss gives way to the kept value, and only when there is one.</summary>
public sealed class FailSafeDistributedReadTimeoutTests : IDisposable
{
    private const string ServedEvent = "cache.fail_safe.served";
    private const string ReasonTag = "reason";
    private const string DistributedTimeout = "distributed_timeout";

    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan ReadTimeout = TimeSpan.FromMilliseconds(500);
    private static readonly CacheKey Key = new("k");

    private static readonly CachePolicy Policy = new()
    {
        FailSafeEnabled = true,
        FailSafeMaxStaleAge = TimeSpan.FromHours(1),
        FailSafeCooldown = TimeSpan.FromSeconds(30),
        FailSafeDistributedReadTimeout = ReadTimeout,
    };

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly ConcurrentQueue<Task<ICacheEntry<string?>>> _reads = new();
    private readonly ICache _inner = RedisLikeTier.For<ICache>();
    private readonly MultilayerCache _cache;
    private int _readCalls;
    private int _generatorCalls;

    public FailSafeDistributedReadTimeoutTests()
    {
        _inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref _readCalls);
                return _reads.TryDequeue(out var read) ? new ValueTask<ICacheEntry<string?>>(read) : new ValueTask<ICacheEntry<string?>>(Miss());
            });
        _inner.TryFillAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new FillResult<string>(FillOutcome.Added, null));
        _inner.SetAsync(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(true);
        _cache = Build();
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Past_the_read_timeout_the_kept_value_is_returned_and_the_generator_does_not_run()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();

        var pending = _cache.GetOrAddAsync(Key, Producing("v2"), Lifetime, Policy, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(ReadTimeout);

        (await pending).Should().Be("v1");
        _generatorCalls.Should().Be(1, "only the warm-up generated");
        _telemetry.Events.Should().ContainSingle(e => e.Name == ServedEvent).Which.Properties.Should().Contain(ReasonTag, DistributedTimeout);
        read.SetResult(Miss());
    }

    [Fact]
    public async Task A_late_hit_of_the_abandoned_read_fills_the_local_tier()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();
        var pending = _cache.GetOrAddAsync(Key, Producing("v2"), Lifetime, Policy, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(ReadTimeout);
        (await pending).Should().Be("v1");

        // A plain read joins the read still in flight, so it completes once that read has kept its hit.
        var joined = _cache.GetAsync<string>(Key, Policy, Ct).AsTask();
        read.SetResult(Found("v3"));

        (await joined).Should().Be("v3");
        (await _cache.GetAsync<string>(Key, Policy, Ct)).Should().Be("v3", "the late hit was kept locally");
        _readCalls.Should().Be(2, "the warm-up read and the one slow read; the last call hit locally");
    }

    [Fact]
    public async Task A_cold_key_waits_for_the_read()
    {
        var read = SlowRead();
        var timers = _clock.TimersCreated;

        var pending = _cache.GetOrAddAsync(Key, Producing("v2"), Lifetime, Policy, Ct).AsTask();

        _clock.TimersCreated.Should().Be(timers, "with no kept value nothing races the read");
        read.SetResult(Found("v3"));
        (await pending).Should().Be("v3");
        _generatorCalls.Should().Be(0);
    }

    [Fact]
    public async Task Without_the_option_the_miss_waits_for_the_read_and_generates()
    {
        var off = CachePolicyMerger.Merge(new CachePolicy { FailSafeDistributedReadTimeout = TimeSpan.Zero }, Policy);
        await WarmAndExpireAsync(off);
        var read = SlowRead();
        var timers = _clock.TimersCreated;

        var pending = _cache.GetOrAddAsync(Key, Producing("v2"), Lifetime, off, Ct).AsTask();

        _clock.TimersCreated.Should().Be(timers);
        read.SetResult(Miss());
        (await pending).Should().Be("v2");
        _telemetry.Events.Should().NotContain(e => e.Name == ServedEvent);
    }

    [Fact]
    public async Task A_read_that_answers_within_the_timeout_wins()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();

        var pending = _cache.GetOrAddAsync(Key, Producing("v2"), Lifetime, Policy, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        read.SetResult(Found("v3"));

        (await pending).Should().Be("v3");
        _telemetry.Events.Should().NotContain(e => e.Name == ServedEvent);
    }

    [Fact]
    public async Task A_removal_while_the_read_runs_ends_the_fallback()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();
        _inner.RemoveAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CancellationToken>()).Returns(true);

        var pending = _cache.GetOrAddAsync(Key, Producing("v2"), Lifetime, Policy, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        await _cache.RemoveAsync<string>(Key, Ct);
        _clock.Advance(ReadTimeout);
        read.SetResult(Found("v3"));

        (await pending).Should().Be("v3", "a removed value is never returned, so the call waits for the read");
        _telemetry.Events.Should().NotContain(e => e.Name == ServedEvent);
    }

    [Fact]
    public async Task A_cancelled_call_is_not_answered_with_the_kept_value()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var pending = _cache.GetOrAddAsync(Key, Producing("v2"), Lifetime, Policy, cts.Token).AsTask();
        await _clock.WhenTimerScheduledAsync();
        await cts.CancelAsync();

        await pending.Invoking(async p => await p).Should().ThrowAsync<OperationCanceledException>();
        read.SetResult(Miss());
    }

    [Fact]
    public async Task The_result_of_the_fallback_is_neither_generated_nor_dated()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();

        var pending = _cache.GetOrAddResultAsync(Key, Producing("v2"), Lifetime, Policy, Ct).AsTask();
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(ReadTimeout);

        (await pending).Should().Be(new CacheResult<string>("v1", null, false));
        read.SetResult(Miss());
    }

    public void Dispose()
    {
        _cache.Dispose();
        GC.SuppressFinalize(this);
    }

    private static TestCacheEntry<string?> Miss() => new TestCacheEntry<string?> { Expiration = DateTimeOffset.MinValue };

    private TestCacheEntry<string?> Found(string value) => new TestCacheEntry<string?> { Value = value, Expiration = _clock.GetUtcNow() + Lifetime, Found = true };

    private TaskCompletionSource<ICacheEntry<string?>> SlowRead()
    {
        var read = new TaskCompletionSource<ICacheEntry<string?>>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reads.Enqueue(read.Task);
        return read;
    }

    private async Task WarmAndExpireAsync(CachePolicy policy)
    {
        (await _cache.GetOrAddAsync(Key, Producing("v1"), Lifetime, policy, Ct)).Should().Be("v1");
        _clock.Advance(Lifetime * 2);
    }

    private Func<CancellationToken, Task<string?>> Producing(string value) => _ =>
    {
        Interlocked.Increment(ref _generatorCalls);
        return Task.FromResult<string?>(value);
    };

    private MultilayerCache Build()
    {
        var options = new InMemoryCacheOptions { TrackStatistics = false };
        return RunTables.Track(new MultilayerCache(
            KnownCacheProviderNames.InMemory,
            _inner,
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
}
