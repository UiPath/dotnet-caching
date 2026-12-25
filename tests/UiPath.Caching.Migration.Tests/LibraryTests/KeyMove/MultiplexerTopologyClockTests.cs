using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class MultiplexerTopologyClockTests
{
    private static readonly DnsEndPoint Master = new("master", 6379);
    private static readonly DateTime ServerTime = new(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan Pause = TimeSpan.FromMilliseconds(50);
    private static readonly TimeSpan ServerOffset = ServerTime - DateTime.UnixEpoch;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_preflight_read_that_meets_a_background_read_still_out_joins_it_and_both_get_the_reading()
    {
        var pending = new TaskCompletionSource<DateTime>(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new TimeSource { Next = pending.Task };
        var topology = Topology(source);
        var background = topology.ClockAsync(Master, Ct);
        var preflight = topology.ClockAsync(Master, Ct);

        pending.SetResult(ServerTime);
        var fromBackground = await background.WaitAsync(HangGuard, Ct);
        var fromPreflight = await preflight.WaitAsync(HangGuard, Ct);

        source.Calls.Should().Be(1, "the second caller asked nothing more of the server");
        fromBackground.Should().NotBeNull();
        fromPreflight.Should().Be(fromBackground, "both see the one reading");
        source.Next = Task.FromResult(ServerTime);
        await topology.ClockAsync(Master, Ct);
        source.Calls.Should().Be(2, "it is read again once the earlier read has come back");
    }

    [Fact]
    public async Task A_caller_that_gives_up_leaves_the_read_for_the_one_that_joined_it()
    {
        var pending = new TaskCompletionSource<DateTime>(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new TimeSource { Next = pending.Task };
        var topology = Topology(source);
        using var giveUp = new CancellationTokenSource();
        var first = topology.ClockAsync(Master, giveUp.Token);
        var second = topology.ClockAsync(Master, Ct);
        await giveUp.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(HangGuard, Ct));

        var third = topology.ClockAsync(Master, Ct);
        pending.SetResult(ServerTime);

        (await second.WaitAsync(HangGuard, Ct)).Should().NotBeNull();
        (await third.WaitAsync(HangGuard, Ct)).Should().NotBeNull();
        source.Calls.Should().Be(1, "the read that has not come back is the only one out");
    }
    [Fact]
    public async Task A_hung_read_that_many_rounds_join_and_time_out_on_keeps_one_fault_observer()
    {
        var pending = new TaskCompletionSource<DateTime>();
        var topology = Topology(new TimeSource { Next = pending.Task });
        var fault = new InvalidOperationException("the hung read failed");
        var observed = 0;
        void OnObserved(Task task, AggregateException? exception)
        {
            if (ReferenceEquals(exception?.InnerException, fault))
            {
                Interlocked.Increment(ref observed);
            }
        }

        PendingReads.Observed += OnObserved;
        try
        {
            for (var round = 0; round < 50; round++)
            {
                using var timeout = new CancellationTokenSource();
                var wait = topology.ClockAsync(Master, timeout.Token);
                await timeout.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait.WaitAsync(HangGuard, Ct));
            }

            pending.SetException(fault);

            observed.Should().Be(1, "a round that joins the read or gives up on it adds no observer");
        }
        finally
        {
            PendingReads.Observed -= OnObserved;
        }
    }

    [Fact]
    public async Task A_clock_read_that_was_given_up_on_and_faults_later_is_observed()
    {
        var pending = new TaskCompletionSource<DateTime>(TaskCreationOptions.RunContinuationsAsynchronously);
        var topology = Topology(new TimeSource { Next = pending.Task });
        var observed = new TaskCompletionSource<AggregateException?>(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnObserved(Task task, AggregateException? exception)
        {
            if (exception?.InnerException?.Message == "the abandoned read failed")
            {
                observed.TrySetResult(exception);
            }
        }

        PendingReads.Observed += OnObserved;
        try
        {
            using var giveUp = new CancellationTokenSource();
            var read = topology.ClockAsync(Master, giveUp.Token);
            await giveUp.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read.WaitAsync(HangGuard, Ct));

            var fault = new InvalidOperationException("the abandoned read failed");
            pending.SetException(fault);

            (await observed.Task.WaitAsync(HangGuard, Ct))!.InnerException.Should().BeSameAs(fault, "the observer took the exception");
        }
        finally
        {
            PendingReads.Observed -= OnObserved;
        }
    }

    [Fact]
    public async Task A_pause_between_the_first_wall_read_and_the_first_monotonic_read_widens_the_uncertainty()
    {
        var clock = new ManualTimeProvider();
        var topology = Topology(new TimeSource(), clock);
        clock.AfterNextRead(() => clock.Advance(Pause));

        var reading = await topology.ClockAsync(Master, Ct);

        reading.Should().NotBeNull("no clock stepped");
        reading.Should().Be(new ClockReading(ServerOffset - (Pause / 2), Pause / 2), "half of the span the pause fell in");
    }

    [Fact]
    public async Task A_pause_between_the_last_monotonic_read_and_the_last_wall_read_widens_the_uncertainty()
    {
        var clock = new ManualTimeProvider();
        var source = new TimeSource { OnCall = () => clock.BeforeNextRead(() => clock.Advance(Pause)) };
        var topology = Topology(source, clock);

        var reading = await topology.ClockAsync(Master, Ct);

        reading.Should().NotBeNull("no clock stepped");
        reading.Should().Be(new ClockReading(ServerOffset - (Pause / 2), Pause / 2), "half of the span the pause fell in");
    }

    [Fact]
    public async Task A_pause_before_the_first_wall_read_widens_the_uncertainty()
    {
        var clock = new ManualTimeProvider();
        var topology = Topology(new TimeSource(), clock);
        clock.BeforeNextRead(() => clock.Advance(Pause));

        var reading = await topology.ClockAsync(Master, Ct);

        reading.Should().Be(new ClockReading(ServerOffset - (Pause / 2), Pause / 2), "half of the span the pause fell in");
    }

    [Fact]
    public async Task A_pause_after_the_last_wall_read_widens_the_uncertainty()
    {
        var clock = new ManualTimeProvider();
        var source = new TimeSource { OnCall = () => clock.AfterNextRead(() => clock.Advance(Pause)) };
        var topology = Topology(source, clock);

        var reading = await topology.ClockAsync(Master, Ct);

        reading.Should().Be(new ClockReading(ServerOffset + (Pause / 2), Pause / 2), "half of the span the pause fell in");
    }

    [Fact]
    public async Task A_wall_clock_that_steps_during_the_server_call_gives_no_reading()
    {
        var clock = new ManualTimeProvider();
        var source = new TimeSource { OnCall = () => clock.JumpWall(TimeSpan.FromHours(1)) };
        var topology = Topology(source, clock);

        var reading = await topology.ClockAsync(Master, Ct);

        reading.Should().BeNull();
    }

    private static MultiplexerTopology Topology(TimeSource source, ManualTimeProvider? clock = null)
    {
        var server = Substitute.For<IServer>();
        server.TimeAsync(Arg.Any<CommandFlags>()).Returns(_ =>
        {
            source.Calls++;
            source.OnCall?.Invoke();
            return source.Next;
        });
        var mux = Substitute.For<IConnectionMultiplexer>();
        mux.GetServer(Arg.Any<EndPoint>(), Arg.Any<object>()).Returns(server);
        return new MultiplexerTopology(mux, string.Empty, useScripts: true, serverVersion: null, time: clock ?? new ManualTimeProvider());
    }

    private sealed class TimeSource
    {
        public Task<DateTime> Next { get; set; } = Task.FromResult(ServerTime);

        public int Calls { get; set; }

        public Action? OnCall { get; init; }
    }
}
