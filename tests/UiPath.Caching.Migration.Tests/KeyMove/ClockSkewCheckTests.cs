using System.Net;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class ClockSkewCheckTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan ReadTimeout = TimeSpan.FromHours(1);
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(20);
    private static readonly EndPoint A = new DnsEndPoint("node-a", 6379);
    private static readonly EndPoint B = new DnsEndPoint("node-b", 6379);
    private static readonly EndPoint C = new DnsEndPoint("node-c", 6379);

    public enum ReadFailure
    {
        None,
        Throws,
        NoSample,
        Hangs,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Servers_that_all_read_within_the_bound_raise_nothing()
    {
        var run = new Run { Servers = [A, B] };
        run.Clocks[A] = Reading(500);
        run.Clocks[B] = Reading(-500);

        await run.RoundAsync();

        run.Alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_server_past_the_bound_raises_one_alert_that_names_it_and_its_offset()
    {
        var run = new Run { Servers = [A, B] };
        run.Clocks[A] = Reading(0);
        run.Clocks[B] = Reading(5000);

        await run.RoundAsync();
        await run.RoundAsync();

        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew");
        run.Alerts[0].Detail.Should().Contain("node-b").And.Contain("5s").And.NotContain("node-a");
    }

    [Fact]
    public async Task A_reading_exactly_at_the_bound_is_fine_and_one_tick_over_alerts()
    {
        var run = new Run { Servers = [A] };
        run.Clocks[A] = new ClockReading(Bound, TimeSpan.Zero);
        await run.RoundAsync();
        run.Alerts.Should().BeEmpty();

        run.Clocks[A] = new ClockReading(-Bound - TimeSpan.FromTicks(1), TimeSpan.Zero);
        await run.RoundAsync();

        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew");
    }

    [Theory]
    [InlineData(ReadFailure.Throws)]
    [InlineData(ReadFailure.NoSample)]
    [InlineData(ReadFailure.Hangs)]
    public async Task A_server_that_cannot_be_read_raises_an_alert_that_names_it(ReadFailure failure)
    {
        var run = new Run { Servers = [A], Failure = failure };
        var round = run.RoundAsync();
        if (failure == ReadFailure.Hangs)
        {
            await run.HangStarted.Task.WaitAsync(HangGuard, Ct);
            run.Time.Advance(ReadTimeout);
        }

        await round.WaitAsync(HangGuard, Ct);

        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew");
        run.Alerts[0].Detail.Should().Contain("node-a").And.Contain("could not be read");
    }

    [Fact]
    public async Task The_alert_is_cleared_after_two_clean_rounds_and_one_is_not_enough()
    {
        var run = new Run { Servers = [A] };
        run.Clocks[A] = Reading(2500);
        await run.RoundAsync();

        run.Clocks[A] = Reading(-500);
        await run.RoundAsync();
        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew");

        await run.RoundAsync();

        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew", "clock_skew_cleared");
        await run.RoundAsync();
        run.Alerts.Should().HaveCount(2, "a clear is raised once");
    }

    [Fact]
    public async Task A_bad_round_between_clean_ones_restarts_the_count()
    {
        var run = new Run { Servers = [A] };
        run.Clocks[A] = Reading(2500);
        await run.RoundAsync();
        run.Clocks[A] = Reading(0);
        await run.RoundAsync();
        run.Clocks[A] = Reading(2500);
        await run.RoundAsync();
        run.Clocks[A] = Reading(0);

        await run.RoundAsync();

        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew");
    }

    [Fact]
    public async Task A_server_that_stops_answering_does_not_let_the_others_clear_the_alert()
    {
        var run = new Run { Servers = [A, B] };
        run.Clocks[A] = Reading(0);
        run.Clocks[B] = Reading(5000);
        await run.RoundAsync();

        run.Clocks[B] = Reading(0);
        await run.RoundAsync();
        run.Failing = [B];
        await run.RoundAsync();
        await run.RoundAsync();

        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew");
    }

    [Fact]
    public async Task A_round_that_could_not_run_alerts_once()
    {
        var run = new Run { Servers = [A] };
        run.Clocks[A] = Reading(0);
        await run.RoundAsync();

        run.Check.Fail("the clocks could not be checked: no connection");
        run.Check.Fail("the clocks could not be checked: no connection");

        run.Alerts.Should().ContainSingle().Which.Detail.Should().Contain("no connection");
    }

    [Fact]
    public async Task A_round_with_no_server_neither_alerts_nor_counts_as_clean()
    {
        var run = new Run { Servers = [A] };
        run.Clocks[A] = Reading(2500);
        await run.RoundAsync();
        run.Servers = [];
        await run.RoundAsync();
        await run.RoundAsync();
        run.Servers = [A];
        run.Clocks[A] = Reading(0);

        await run.RoundAsync();

        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew");
    }

    [Fact]
    public async Task A_server_whose_read_is_still_out_gets_no_second_read_and_counts_as_unread()
    {
        var run = new Run { Servers = [A, B] };
        run.Clocks[A] = Reading(0);
        run.Clocks[B] = Reading(0);
        run.Hanging = [B];
        var first = run.RoundAsync();
        await run.HangStarted.Task.WaitAsync(HangGuard, Ct);
        run.Time.Advance(ReadTimeout);
        await first.WaitAsync(HangGuard, Ct);

        await run.RoundAsync().WaitAsync(HangGuard, Ct);
        await run.RoundAsync().WaitAsync(HangGuard, Ct);

        run.Starts[B].Should().Be(1, "the read that has not come back is the only one out");
        run.Starts[A].Should().Be(3);
        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew");

        run.ReleaseHung();
        run.Hanging = [];
        await run.RoundAsync();
        await run.RoundAsync();

        run.Starts[B].Should().Be(3, "it is read again once its earlier read has come back");
        run.Alerts.Select(a => a.Code).Should().Equal("clock_skew", "clock_skew_cleared");
    }

    [Fact]
    public async Task A_read_that_was_given_up_on_and_faults_later_is_observed()
    {
        var run = new Run { Servers = [A], Hanging = [A] };
        var round = run.RoundAsync();
        await run.HangStarted.Task.WaitAsync(HangGuard, Ct);
        run.Time.Advance(ReadTimeout);
        await round.WaitAsync(HangGuard, Ct);
        var given = run.LastHung!;
        var observed = new TaskCompletionSource<AggregateException?>(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnObserved(Task task, AggregateException? exception)
        {
            if (ReferenceEquals(task, given))
            {
                observed.TrySetResult(exception);
            }
        }

        PendingReads.Observed += OnObserved;
        try
        {
            var fault = new InvalidOperationException("the abandoned read failed");
            run.FaultHung(fault);

            (await observed.Task.WaitAsync(HangGuard, Ct))!.InnerException.Should().BeSameAs(fault, "the observer took the exception");
        }
        finally
        {
            PendingReads.Observed -= OnObserved;
        }
    }

    [Fact]
    public async Task The_servers_are_read_in_parallel()
    {
        var run = new Run { Servers = [A, B, C] };
        var started = new CountdownEvent(3);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var round = run.Check.RunAsync(
            run.Servers,
            async (_, _) =>
            {
                started.Signal();
                await release.Task;
                return Reading(2500);
            },
            run.Stop.Token);

        await Task.Run(() => started.Wait(HangGuard, Ct), Ct).WaitAsync(HangGuard, Ct);
        started.CurrentCount.Should().Be(0, "no read waited for another");
        release.SetResult();
        await round.WaitAsync(HangGuard, Ct);

        run.Alerts.Should().ContainSingle().Which.Detail.Should().Contain("node-a").And.Contain("node-b").And.Contain("node-c");
    }

    [Fact]
    public async Task A_round_cancelled_during_a_read_ends_with_the_cancellation_and_alerts_nothing()
    {
        var run = new Run { Servers = [A], Failure = ReadFailure.Hangs };

        var round = run.RoundAsync();
        await run.HangStarted.Task.WaitAsync(HangGuard, Ct);
        run.Stop.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => round.WaitAsync(HangGuard, Ct));
        run.Alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_round_reads_every_server_under_one_timeout()
    {
        var run = new Run { Servers = [A, B, C] };
        run.Clocks[A] = Reading(0);
        run.Clocks[B] = Reading(0);
        run.Clocks[C] = Reading(0);

        await run.RoundAsync();
        run.TimersCreated.Should().Be(1, "the servers share the timeout of the round");
        await run.RoundAsync();

        run.TimersCreated.Should().Be(2);
    }

    [Fact]
    public void The_check_interval_is_thirty_seconds_whatever_the_bound_unless_set_and_the_check_is_off_when_the_bound_is_infinite()
    {
        var defaults = new KeyMoveStateOptions { ClockSkewBound = TimeSpan.FromSeconds(2) };
        var wide = new KeyMoveStateOptions { ClockSkewBound = TimeSpan.FromMinutes(5) };
        var set = new KeyMoveStateOptions { ClockSkewBound = TimeSpan.FromSeconds(2), ClockSkewCheckInterval = TimeSpan.FromSeconds(4) };

        defaults.ClockSkewInterval.Should().Be(TimeSpan.FromSeconds(30));
        wide.ClockSkewInterval.Should().Be(TimeSpan.FromSeconds(30));
        defaults.ClockSkewReadTimeout.Should().BeLessThanOrEqualTo(defaults.ClockSkewInterval);
        set.ClockSkewInterval.Should().Be(TimeSpan.FromSeconds(4));
        defaults.ClockSkewChecked.Should().BeTrue();
        new KeyMoveStateOptions { ClockSkewBound = Timeout.InfiniteTimeSpan }.ClockSkewChecked.Should().BeFalse();
    }

    private static ClockReading Reading(int offsetMilliseconds) => new(TimeSpan.FromMilliseconds(offsetMilliseconds), TimeSpan.Zero);

    private sealed class Run
    {
        private readonly List<TaskCompletionSource<ClockReading?>> _hung = [];

        public Run()
        {
            Time = new ManualTimeProvider(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero), _ => TimersCreated++);
            Check = new ClockSkewCheck(Bound, ReadTimeout, Time, (code, detail) => Alerts.Add((code, detail)));
        }

        public ManualTimeProvider Time { get; }

        public int TimersCreated { get; private set; }

        public CancellationTokenSource Stop { get; } = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        public ClockSkewCheck Check { get; }

        public EndPoint[] Servers { get; set; } = [];

        public Dictionary<EndPoint, ClockReading> Clocks { get; } = [];

        public List<(string Code, string Detail)> Alerts { get; } = [];

        public ReadFailure Failure { get; set; }

        public EndPoint[] Failing { get; set; } = [];

        public TaskCompletionSource HangStarted { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public EndPoint[] Hanging { get; set; } = [];

        public Dictionary<EndPoint, int> Starts { get; } = [];

        public Task? LastHung => _hung.Count > 0 ? _hung[^1].Task : null;

        public void ReleaseHung()
        {
            foreach (var hung in _hung)
            {
                hung.TrySetResult(null);
            }

            _hung.Clear();
        }

        public void FaultHung(Exception fault)
        {
            foreach (var hung in _hung)
            {
                hung.TrySetException(fault);
            }

            _hung.Clear();
        }

        public Task RoundAsync()
        {
            HangStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return Check.RunAsync(Servers, ReadAsync, Stop.Token);
        }

        private Task<ClockReading?> ReadAsync(EndPoint server, CancellationToken cancellationToken)
        {
            Starts[server] = Starts.GetValueOrDefault(server) + 1;
            if (Failing.Contains(server) || Failure == ReadFailure.Throws)
            {
                throw new TimeoutException();
            }

            if (Failure == ReadFailure.Hangs || Hanging.Contains(server))
            {
                var hung = new TaskCompletionSource<ClockReading?>(TaskCreationOptions.RunContinuationsAsynchronously);
                _hung.Add(hung);
                HangStarted.TrySetResult();
                return hung.Task;
            }

            return Task.FromResult<ClockReading?>(Failure == ReadFailure.NoSample || !Clocks.TryGetValue(server, out var reading) ? null : reading);
        }
    }
}