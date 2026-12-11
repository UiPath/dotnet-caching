#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using System.Collections.Concurrent;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>
/// <see cref="CachePolicy.FailSafeDistributedReadTimeout"/>: past a slow inner read of a get-or-add miss with a kept value, the generator runs,
/// and the kept value is served only if the generator fails or runs past <see cref="CachePolicy.FailSafeTimeout"/>.
/// </summary>
public sealed class FailSafeDistributedReadTimeoutTests : IDisposable
{
    private const string ServedEvent = "uipath.caching.fail_safe.served";
    private const string Kept = "v1";
    private const string Generated = "v2";
    private const string Late = "v3";

    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan ReadTimeout = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan GeneratorTimeout = TimeSpan.FromSeconds(2);
    private static readonly CacheKey Key = new("k");
    private static readonly CachePolicy Policy = With(ReadTimeout);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly ConcurrentQueue<Task<ICacheEntry<string?>>> _reads = new();
    private readonly ICache _inner = RedisLikeTier.For<ICache, IAnchoredTier>();
    private readonly MultilayerCache _cache;
    private Func<Task<string?>> _generate = () => Task.FromResult<string?>(Generated);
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
        var anchored = (IAnchoredTier)_inner;
        anchored.TryFillAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new FillResult<string>(FillOutcome.Added, null));
        anchored.SetAsync(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(true);
        _cache = Build();
    }

    public enum EntryPoint
    {
        Plain,
        Result,
        GeneratedExpiration,
        ConditionalRefresh,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(EntryPoint.Plain, false)]
    [InlineData(EntryPoint.Plain, true)]
    [InlineData(EntryPoint.Result, false)]
    [InlineData(EntryPoint.Result, true)]
    [InlineData(EntryPoint.GeneratedExpiration, false)]
    [InlineData(EntryPoint.GeneratedExpiration, true)]
    [InlineData(EntryPoint.ConditionalRefresh, false)]
    [InlineData(EntryPoint.ConditionalRefresh, true)]
    public async Task Past_the_read_timeout_the_generator_runs_and_its_value_is_returned(EntryPoint entry, bool anchored)
    {
        ((IAnchoredTier)_inner).TakesAnchor.Returns(anchored);
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();

        var pending = CallAsync(entry, Policy);
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(ReadTimeout);

        (await pending).Should().Be(Generated);
        _generatorCalls.Should().Be(2, "the warm-up and the call past the read timeout generated");
        _telemetry.Events.Should().NotContain(e => e.Name == ServedEvent);
        read.SetResult(Miss());
    }

    [Theory]
    [InlineData(EntryPoint.Plain)]
    [InlineData(EntryPoint.Result)]
    public async Task A_generator_that_fails_after_the_read_timeout_falls_back_to_the_kept_value(EntryPoint entry)
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();
        _generate = () => Task.FromException<string?>(new InvalidOperationException("down"));

        var pending = CallAsync(entry, Policy);
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(ReadTimeout);

        (await pending).Should().Be(Kept);
        _telemetry.Events.Should().ContainSingle(e => e.Name == ServedEvent);
        read.SetResult(Miss());
    }

    [Fact]
    public async Task A_generator_past_the_fail_safe_timeout_falls_back_to_the_kept_value()
    {
        var policy = CachePolicyMerger.Merge(new CachePolicy { FailSafeTimeout = GeneratorTimeout }, Policy);
        await WarmAndExpireAsync(policy);
        var read = SlowRead();
        var release = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        _generate = () => release.Task;

        var pending = CallAsync(EntryPoint.Plain, policy);
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(ReadTimeout);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(GeneratorTimeout));
        _clock.Advance(GeneratorTimeout);

        (await pending).Should().Be(Kept);
        release.SetResult(Generated);
        read.SetResult(Miss());
        await CacheWork.CompleteAsync(_cache);
    }

    [Fact]
    public async Task A_late_hit_of_the_abandoned_read_fills_the_local_tier()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();
        _generate = () => Task.FromException<string?>(new InvalidOperationException("down"));
        var pending = CallAsync(EntryPoint.Plain, Policy);
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(ReadTimeout);
        (await pending).Should().Be(Kept);

        read.SetResult(Found(Late));
        await CacheWork.CompleteAsync(_cache);

        (await _cache.GetAsync<string>(Key, Policy, Ct)).Should().Be(Late, "the late hit was kept locally with no caller left waiting for it");
        _readCalls.Should().Be(2, "the warm-up read and the one slow read; the last call hit locally");
    }

    [Fact]
    public async Task A_value_generated_first_is_not_replaced_by_a_late_hit()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();
        var pending = CallAsync(EntryPoint.Plain, Policy);
        await _clock.WhenTimerScheduledAsync();
        _clock.Advance(ReadTimeout);
        (await pending).Should().Be(Generated);

        read.SetResult(Found(Late));
        await CacheWork.CompleteAsync(_cache);

        (await _cache.GetAsync<string>(Key, Policy, Ct)).Should().Be(Generated, "the read began before the generated value was stored");
    }

    [Fact]
    public async Task A_cold_key_waits_for_the_read()
    {
        var read = SlowRead();
        var timers = _clock.TimersCreated;

        var pending = CallAsync(EntryPoint.Plain, Policy);

        _clock.TimersCreated.Should().Be(timers, "with no kept value nothing races the read");
        read.SetResult(Found(Late));
        (await pending).Should().Be(Late);
        _generatorCalls.Should().Be(0);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(0)]
    public async Task Without_the_option_the_miss_waits_for_the_read(int? milliseconds)
    {
        var off = With(milliseconds is { } ms ? TimeSpan.FromMilliseconds(ms) : null);
        await WarmAndExpireAsync(off);
        var read = SlowRead();
        var timers = _clock.TimersCreated;

        var pending = CallAsync(EntryPoint.Plain, off);

        _clock.TimersCreated.Should().Be(timers);
        _generatorCalls.Should().Be(1, "only the warm-up generated while the read runs");
        read.SetResult(Miss());
        (await pending).Should().Be(Generated);
    }

    [Fact]
    public async Task With_the_distributed_lock_on_the_miss_waits_for_the_read()
    {
        var locked = CachePolicyMerger.Merge(new CachePolicy { Lock = new LockProfile { DistributedLockEnabled = true } }, Policy);
        await WarmAndExpireAsync(locked);
        var read = SlowRead();
        var timers = _clock.TimersCreated;

        var pending = CallAsync(EntryPoint.Plain, locked);

        _clock.TimersCreated.Should().Be(timers, "under the lock the generation reads the key again, so no timer races the read");
        read.SetResult(Found(Late));
        (await pending).Should().Be(Late);
        _generatorCalls.Should().Be(1);
    }

    [Fact]
    public async Task A_read_that_answers_within_the_timeout_wins()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();

        var pending = CallAsync(EntryPoint.Plain, Policy);
        await _clock.WhenTimerScheduledAsync();
        read.SetResult(Found(Late));

        (await pending).Should().Be(Late);
        _generatorCalls.Should().Be(1);
    }

    [Fact]
    public async Task A_removal_while_the_read_runs_ends_the_fallback()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();
        _inner.RemoveAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CancellationToken>()).Returns(true);

        var pending = CallAsync(EntryPoint.Plain, Policy);
        await _clock.WhenTimerScheduledAsync();
        await _cache.RemoveAsync<string>(Key, Ct);
        _clock.Advance(ReadTimeout);
        read.SetResult(Found(Late));

        (await pending).Should().Be(Late, "with no kept value left the call waits for the read");
        _generatorCalls.Should().Be(1);
    }

    [Fact]
    public async Task A_cancelled_call_does_not_generate()
    {
        await WarmAndExpireAsync(Policy);
        var read = SlowRead();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var pending = _cache.GetOrAddAsync(Key, _ => Generate(), Lifetime, Policy, cts.Token).AsTask();
        await _clock.WhenTimerScheduledAsync();
        await cts.CancelAsync();

        await pending.Invoking(async p => await p).Should().ThrowAsync<OperationCanceledException>();
        _generatorCalls.Should().Be(1);
        read.SetResult(Miss());
    }

    public void Dispose()
    {
        _cache.Dispose();
        GC.SuppressFinalize(this);
    }

    private static CachePolicy With(TimeSpan? readTimeout) => new()
    {
        FailSafeEnabled = true,
        FailSafeMaxStaleAge = TimeSpan.FromHours(1),
        FailSafeCooldown = TimeSpan.FromSeconds(30),
        FailSafeTimeout = TimeSpan.FromSeconds(10),
        FailSafeDistributedReadTimeout = readTimeout,
    };

    private static TestCacheEntry<string?> Miss() => new() { Expiration = DateTimeOffset.MinValue };

    private TestCacheEntry<string?> Found(string value) => new() { Value = value, Expiration = _clock.GetUtcNow() + Lifetime, Found = true };

    private TaskCompletionSource<ICacheEntry<string?>> SlowRead()
    {
        var read = new TaskCompletionSource<ICacheEntry<string?>>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reads.Enqueue(read.Task);
        return read;
    }

    private async Task WarmAndExpireAsync(CachePolicy policy)
    {
        var warm = _generate;
        _generate = () => Task.FromResult<string?>(Kept);
        (await CallAsync(EntryPoint.Plain, policy)).Should().Be(Kept);
        _generate = warm;
        _clock.Advance(Lifetime * 2);
    }

    private Task<string?> Generate()
    {
        Interlocked.Increment(ref _generatorCalls);
        return _generate();
    }

    private async Task<string?> CallAsync(EntryPoint entry, CachePolicy policy)
    {
        switch (entry)
        {
            case EntryPoint.Plain:
                return await _cache.GetOrAddAsync(Key, _ => Generate(), Lifetime, policy, Ct);
            case EntryPoint.Result:
                return (await _cache.GetOrAddResultAsync(Key, _ => Generate(), Lifetime, policy, Ct)).Value;
            case EntryPoint.GeneratedExpiration:
                return await _cache.GetOrAddWithExpirationAsync<string>(Key, async _ => new GeneratedValue<string>(await Generate()), policy, Ct);
            case EntryPoint.ConditionalRefresh:
                return await _cache.GetOrAddAsync<string, int>(Key, 0, async (_, context, _) => context.Modified(await Generate()), policy, Ct);
            default:
                throw new ArgumentOutOfRangeException(nameof(entry));
        }
    }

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
