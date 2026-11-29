using System.Collections.Concurrent;
using System.Net;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ClockSkewAlertTests(RedisFixture fixture)
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan HostBound = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan CheckInterval = TimeSpan.FromMilliseconds(700);
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan RewireInterval = TimeSpan.FromMilliseconds(500);
    private static readonly ClockReading Aligned = new(TimeSpan.Zero, TimeSpan.Zero);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_topology_reads_the_offset_of_its_clock_to_the_server_clock()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        var clock = new ObservedClock(await KeyMoveKit.ServerTimeAsync(kit.Mux.GetDatabase()));
        var topology = new MultiplexerTopology(kit.Mux, string.Empty, true, null, time: clock);
        var master = kit.Mux.GetServers().First(s => !s.IsReplica).EndPoint;

        var aligned = await topology.ClockAsync(master, Ct);
        clock.UtcOffset = TimeSpan.FromHours(3);
        var ahead = await topology.ClockAsync(master, Ct);
        clock.UtcOffset = TimeSpan.FromHours(-3);
        var behind = await topology.ClockAsync(master, Ct);

        aligned!.Value.Exceeds(Bound).Should().BeFalse();
        ahead!.Value.Offset.Should().BeCloseTo(TimeSpan.FromHours(-3), TimeSpan.FromSeconds(1));
        ahead.Value.Exceeds(Bound).Should().BeTrue();
        behind!.Value.Offset.Should().BeCloseTo(TimeSpan.FromHours(3), TimeSpan.FromSeconds(1));
        behind.Value.Exceeds(Bound).Should().BeTrue();
    }

    [Fact]
    public async Task The_uncertainty_is_half_the_round_trip_on_the_topology_clock()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        var manual = new ManualTimeProvider(await KeyMoveKit.ServerTimeAsync(kit.Mux.GetDatabase()));
        var topology = new MultiplexerTopology(kit.Mux, string.Empty, true, null, time: new SteppingClock(manual, TimeSpan.FromSeconds(4), TimeSpan.Zero));
        var master = kit.Mux.GetServers().First(s => !s.IsReplica).EndPoint;

        var reading = await topology.ClockAsync(master, Ct);

        reading!.Value.Uncertainty.Should().Be(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task A_read_over_which_the_local_clock_stepped_gives_no_reading()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        var manual = new ManualTimeProvider(await KeyMoveKit.ServerTimeAsync(kit.Mux.GetDatabase()));
        var topology = new MultiplexerTopology(kit.Mux, string.Empty, true, null, time: new SteppingClock(manual, TimeSpan.Zero, TimeSpan.FromHours(1)));
        var master = kit.Mux.GetServers().First(s => !s.IsReplica).EndPoint;

        (await topology.ClockAsync(master, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task The_loop_alerts_once_when_a_clock_drifts_and_clears_when_it_is_back()
    {
        var read = new CountedRead();
        await using var host = await MovingCacheHost.CreateAsync(fixture, clockSkewBound: HostBound, clockSkewInterval: CheckInterval, clockRead: read.ReadAsync);
        await ArmAsync(host);
        await AdvanceUntilAsync(host, read, () => read.Started >= 2);
        host.Alerts.Select(a => a.Code).Should().NotContain("clock_skew");

        read.Reading = new ClockReading(TimeSpan.FromSeconds(60), TimeSpan.Zero);
        await AdvanceUntilAsync(host, read, () => host.Alerts.Any(a => a.Code == "clock_skew"));
        var seen = read.Started;
        await AdvanceUntilAsync(host, read, () => read.Started >= seen + 2);

        host.Alerts.Count(a => a.Code == "clock_skew").Should().Be(1, "the alert is raised on the change, not on every round");

        read.Reading = Aligned;
        await AdvanceUntilAsync(host, read, () => host.Alerts.Any(a => a.Code == "clock_skew_cleared"));

        host.Alerts.Count(a => a.Code == "clock_skew_cleared").Should().Be(1);
    }

    [Fact]
    public async Task A_server_that_gives_no_reading_alerts()
    {
        var read = new CountedRead { Reading = null };
        await using var host = await MovingCacheHost.CreateAsync(fixture, clockSkewBound: HostBound, clockSkewInterval: CheckInterval, clockRead: read.ReadAsync);
        await ArmAsync(host);

        await AdvanceUntilAsync(host, read, () => host.Alerts.Any(a => a.Code == "clock_skew"));

        host.Alerts.Single(a => a.Code == "clock_skew").Detail.Should().Contain("could not be read");
    }

    [Fact]
    public async Task Every_connected_server_of_the_connection_is_read()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        var connected = kit.Mux.GetServers().Where(s => s.IsConnected).Select(s => s.EndPoint).ToArray();
        var servers = new ConcurrentBag<EndPoint>();
        var read = new CountedRead { Reading = Aligned, Servers = servers };
        await using var host = await MovingCacheHost.CreateAsync(fixture, clockSkewBound: HostBound, clockSkewInterval: CheckInterval, clockRead: read.ReadAsync);
        await ArmAsync(host);

        await AdvanceUntilAsync(host, read, () => servers.Distinct().Count() == connected.Length);

        servers.Distinct().Should().BeEquivalentTo(connected);
    }

    [Fact]
    public async Task A_check_whose_bound_is_infinite_reads_no_clock_and_alerts_nothing()
    {
        var read = new CountedRead { Reading = null };
        await using var host = await MovingCacheHost.CreateAsync(fixture, clockSkewBound: Timeout.InfiniteTimeSpan, clockSkewInterval: CheckInterval, clockRead: read.ReadAsync);

        for (var step = 0; step < 12; step++)
        {
            await NextArmAsync(host, RewireInterval, advance: true);
        }

        read.Started.Should().Be(0);
        host.Alerts.Select(a => a.Code).Should().NotContain("clock_skew");
    }

    [Fact]
    public async Task Writes_are_not_refused_while_a_clock_is_past_the_bound()
    {
        var read = new CountedRead { Reading = new ClockReading(TimeSpan.FromHours(5), TimeSpan.Zero) };
        await using var host = await MovingCacheHost.CreateAsync(fixture, clockSkewBound: TimeSpan.FromHours(1), clockSkewInterval: CheckInterval, clockRead: read.ReadAsync);
        await ArmAsync(host);
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);
        await host.AdvanceAsync("S1");
        await host.AdvanceAsync("S2");
        await host.AdvanceAsync("S3");
        await AdvanceUntilAsync(host, read, () => host.Alerts.Any(a => a.Code == "clock_skew"));

        await host.WriteAsync("while-skewed", [7]);

        await host.AssertValueAsync("while-skewed", [7]);
    }

    [Fact]
    public async Task A_round_that_runs_long_does_not_push_the_next_one_back()
    {
        var read = new CountedRead { Reading = Aligned, OnFirstRead = host => host.Clock.Advance(CheckInterval * 3) };
        await using var host = await MovingCacheHost.CreateAsync(fixture, clockSkewBound: HostBound, clockSkewInterval: CheckInterval, clockRead: read.ReadAsync);
        read.Host = host;
        await ArmAsync(host);

        host.Clock.Advance(CheckInterval);
        await UntilAsync(() => read.Started >= 2);

        read.Started.Should().BeGreaterThanOrEqualTo(2, "the tick that came due during the first round starts the second at once");
    }

    [Fact]
    public async Task A_stop_while_a_read_is_out_ends_the_loop_without_an_alert()
    {
        var clock = new HeldClock();
        await using var host = await MovingCacheHost.CreateAsync(fixture, clockSkewBound: HostBound, clockSkewInterval: CheckInterval, clockRead: clock.ReadAsync);
        await ArmAsync(host);
        host.Clock.Manual.PeriodicTimerCount(CheckInterval).Should().Be(1);
        clock.Hold();
        host.Clock.Advance(CheckInterval);
        await clock.Entered.Task.WaitAsync(HangGuard, Ct);

        await host.StopNodeAsync().WaitAsync(HangGuard, Ct);

        host.Alerts.Select(a => a.Code).Should().NotContain("clock_skew");
        host.Clock.Manual.PeriodicTimerCount(CheckInterval).Should().Be(0, "the stopped loop disposed its timer");
    }

    // Returns once the loop has created its timer; each wait is bounded.
    private static Task ArmAsync(MovingCacheHost host) => NextArmAsync(host, CheckInterval, advance: false);

    // Moves the clock one interval at a time until the condition holds, each step waiting for the round it set off to begin.
    private static async Task AdvanceUntilAsync(MovingCacheHost host, CountedRead read, Func<bool> condition)
    {
        for (var step = 0; !condition(); step++)
        {
            Assert.InRange(step, 0, 40);
            var before = read.Started;
            host.Clock.Advance(CheckInterval);
            await UntilAsync(() => condition() || read.Started > before);
        }
    }
    private static async Task UntilAsync(Func<bool> condition)
    {
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(HangGuard);
        while (!condition())
        {
            bound.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    // Moves the clock one interval and returns once the loop of that interval has run and armed its next wait; each wait is bounded.
    private static async Task NextArmAsync(MovingCacheHost host, TimeSpan interval, bool advance)
    {
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(HangGuard);
        if (advance)
        {
            host.Clock.Advance(interval);
        }

        while (true)
        {
            var (delay, due) = await host.Clock.NextAlarmAsync(bound.Token);
            if (delay == interval && due > host.Clock.GetTimestamp())
            {
                return;
            }
        }
    }
    // The second reading of the monotonic clock moves it on by a step, and the second reading of the local time moves it by a jump, so a read of a known length and a stepped local clock can be had.
    private sealed class SteppingClock(ManualTimeProvider manual, TimeSpan step, TimeSpan jump) : TimeProvider
    {
        private int _stamps;
        private int _reads;

        public override long TimestampFrequency => manual.TimestampFrequency;

        public override DateTimeOffset GetUtcNow() => Interlocked.Increment(ref _reads) == 2 ? manual.GetUtcNow() + jump : manual.GetUtcNow();

        public override long GetTimestamp()
        {
            if (Interlocked.Increment(ref _stamps) == 2)
            {
                manual.Advance(step);
            }

            return manual.GetTimestamp();
        }
    }

    // Counts the reads that begin and answers each at once with the set reading, so a round never ends on a timeout.
    private sealed class CountedRead
    {
        private int _started;

        public ClockReading? Reading { get; set; } = Aligned;

        public ConcurrentBag<EndPoint>? Servers { get; init; }

        public Action<MovingCacheHost>? OnFirstRead { get; init; }

        public MovingCacheHost? Host { get; set; }

        public int Started => Volatile.Read(ref _started);

        public Task<ClockReading?> ReadAsync(EndPoint server, CancellationToken cancellationToken)
        {
            Servers?.Add(server);
            if (Interlocked.Increment(ref _started) == 1 && Host is { } host)
            {
                OnFirstRead?.Invoke(host);
            }

            return Task.FromResult(Reading);
        }
    }
    // Answers an aligned reading until held, then keeps every read out until released.
    private sealed class HeldClock
    {
        private TaskCompletionSource<ClockReading?>? _held;

        public TaskCompletionSource Entered { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Hold()
        {
            Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _held, new TaskCompletionSource<ClockReading?>(TaskCreationOptions.RunContinuationsAsynchronously));
        }

        public void Release() => Interlocked.Exchange(ref _held, null)?.TrySetResult(Aligned);

        public Task<ClockReading?> ReadAsync(EndPoint master, CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref _held) is not { } held)
            {
                return Task.FromResult<ClockReading?>(Aligned);
            }

            Entered.TrySetResult();
            return held.Task;
        }
    }
}
