using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

public sealed class InjectedClockTests
{
    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    [Fact]
    public void The_local_tier_expires_an_entry_when_the_injected_clock_passes_its_deadline()
    {
        using var tier = new LocalTier(_clock);
        var epoch = new CacheEpoch();
        var key = new LocalKey("c", "k");
        tier.TryFill(key, tier.Capture(key, epoch), epoch, new Item("v"), _clock.GetUtcNow().AddMinutes(1)).Should().BeTrue();

        _clock.Advance(TimeSpan.FromSeconds(59));
        tier.TryGet(key, epoch, out _).Should().BeTrue();

        _clock.Advance(TimeSpan.FromSeconds(2));
        tier.TryGet(key, epoch, out _).Should().BeFalse();
    }

    [Fact]
    public void Latency_samples_age_on_the_monotonic_clock_and_not_on_a_wall_clock_that_jumps()
    {
        var latency = new MoverLatency(_clock);
        var window = TimeSpan.FromMinutes(1);
        for (var i = 0; i < MoverLatency.MinSamples; i++)
        {
            latency.Record(TimeSpan.FromMilliseconds(5));
        }

        _clock.JumpWall(TimeSpan.FromDays(1));
        latency.P99(window).Should().Be(TimeSpan.FromMilliseconds(5));

        _clock.Advance(window + TimeSpan.FromSeconds(1));
        latency.P99(window).Should().BeNull();
    }

    [Fact]
    public async Task A_retry_gives_up_when_its_life_has_passed_on_the_monotonic_clock_and_not_when_the_wall_clock_jumps()
    {
        var gaveUp = new List<string>();
        using var set = new MoveRetrySet(_clock, new KeyMoveOptions(), gaveUp.Add, background: false);
        set.Add("k", _clock.GetUtcNow().AddMinutes(1), _ => Task.FromResult(false));

        _clock.JumpWall(TimeSpan.FromDays(1));
        await set.RunDueAsync(all: true);

        gaveUp.Should().BeEmpty();
        set.IsPending("k").Should().BeTrue();

        _clock.Advance(TimeSpan.FromMinutes(2));
        await set.RunDueAsync(all: true);

        gaveUp.Should().Equal("k");
    }

    [Fact]
    public async Task The_memory_growth_guard_keeps_its_history_when_the_wall_clock_jumps()
    {
        const long Mib = 1024 * 1024;
        var options = new StaticOptionsMonitor<KeyMoveMoverOptions>(new KeyMoveMoverOptions { MaxMemoryGrowthBytesPerSecond = Mib, MemoryGrowthWindow = TimeSpan.FromMinutes(1) });
        IReadOnlyList<NodeInfo> nodes = [new("u1", false, 100 * Mib, 1000 * Mib, "allkeys-lru", 0, 0, null, null)];
        var watch = new RedisInfoWatch(_ => Task.FromResult(nodes), options, _clock);
        await watch.ReadAsync(TestContext.Current.CancellationToken);

        _clock.JumpWall(TimeSpan.FromDays(1));
        _clock.Advance(TimeSpan.FromSeconds(10));
        nodes = [new("u1", false, 140 * Mib, 1000 * Mib, "allkeys-lru", 0, 0, null, null)];

        (await watch.ReadAsync(TestContext.Current.CancellationToken)).MemoryPause.Should().Be("memory_growth");
    }

    [Fact]
    public async Task The_start_read_of_the_cutover_state_is_bounded_on_the_injected_clock()
    {
        var clock = new SignalingTimeProvider(_clock);
        var bound = TimeSpan.FromSeconds(5);
        var core = new RouterCore(clock, TestSettings.Of(_ => false), NullLogger.Instance);
        var cutovers = new CutoverCoordinator(core, TestSettings.Of(_ => true), new HangingCutoverStore(), "app", TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance) { OwnField = "a#router" };
        core.Cutovers = cutovers;
        cutovers.GroupFor("g");

        var starting = Task.Run(() => cutovers.Initialize(bound, clock), TestContext.Current.CancellationToken);
        await clock.WaitForTimerWhileRunningAsync(bound + TimeSpan.FromSeconds(1), starting, TestContext.Current.CancellationToken);
        starting.IsCompleted.Should().BeFalse();

        clock.Advance(bound + TimeSpan.FromSeconds(1));

        await starting.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
    }

    [Fact]
    public void The_p99_reads_the_clock_once_for_all_the_samples()
    {
        var counting = new CountingTimeProvider(_clock);
        var latency = new MoverLatency(counting);
        for (var i = 0; i < 100; i++)
        {
            latency.Record(TimeSpan.FromMilliseconds(i));
        }

        var (stamps, frequencies) = (counting.Stamps, counting.Frequencies);
        latency.P99(TimeSpan.FromMinutes(1)).Should().NotBeNull();

        (counting.Stamps - stamps).Should().Be(1);
        counting.Frequencies.Should().Be(frequencies, "the frequency is read once, when the latency is built");
    }

    private sealed class CountingTimeProvider(TimeProvider inner) : TimeProvider
    {
        private int _stamps;
        private int _frequencies;

        public int Stamps => Volatile.Read(ref _stamps);

        public int Frequencies => Volatile.Read(ref _frequencies);

        public override long TimestampFrequency
        {
            get
            {
                Interlocked.Increment(ref _frequencies);
                return inner.TimestampFrequency;
            }
        }

        public override long GetTimestamp()
        {
            Interlocked.Increment(ref _stamps);
            return inner.GetTimestamp();
        }
    }
}
