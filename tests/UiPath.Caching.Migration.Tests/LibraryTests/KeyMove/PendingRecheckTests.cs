using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The gate check of a transition that is already pending: the writes of its group wait, so a scan the check lacks is waited for inside the attempt.
public sealed class PendingRecheckTests
{
    private static readonly StageDriverOptions Options = new();
    private static readonly GateFailure Scan = new("instance.destination_empty", InstanceInventoryCache.Pending);
    private static readonly StateRecord Pending = PlannerKit.State("S3") with { Durable = false };

    private readonly InstanceMoveGateInput _gate = InstanceMoveGateTests.Ready();
    private readonly TaskCompletionSource _source = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _destination = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _checks;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private ManualTimeProvider Time => (ManualTimeProvider)_gate.Time;

    [Fact]
    public async Task A_check_that_lacks_a_scan_is_asked_again_when_the_scans_of_both_sides_end()
    {
        var run = RunAsync(check => check == 1 ? [Scan] : []);
        await Time.WaitForTimerAsync(Ct);
        _source.SetResult();
        run.IsCompleted.Should().BeFalse("the destination is still scanned");
        _destination.SetResult();

        (await run.WaitAsync(TimeSpan.FromSeconds(10), Ct)).Failures.Should().BeEmpty();
        _checks.Should().Be(2);
    }

    [Fact]
    public async Task A_scan_longer_than_a_step_is_left_to_the_next_step()
    {
        var run = RunAsync(_ => [Scan]);
        await Time.WaitForTimerAsync(Ct);
        Time.Advance(Options.StepInterval);

        (await run.WaitAsync(TimeSpan.FromSeconds(10), Ct)).Failures.Should().Equal(Scan);
        _checks.Should().Be(1);
    }

    [Fact]
    public async Task No_node_list_is_read_once_the_time_of_a_step_is_over()
    {
        var reads = 0;

        var run = RunAsync(_ => [Scan], Reading(_ =>
        {
            Interlocked.Increment(ref reads);
            return Task.CompletedTask;
        }));
        await Time.WaitForTimerAsync(Ct);
        Time.Advance(Options.StepInterval);

        await run.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        reads.Should().Be(2, "both sides are read once, before the first check");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(null)]
    public async Task Slow_reads_of_the_node_lists_do_not_make_the_wait_longer_than_a_step(int? seconds)
    {
        var began = Time.GetUtcNow();
        var reads = 0;
        var cancelled = 0;
        var gate = Reading(token =>
        {
            // The reads before the first check answer at once.
            if (Interlocked.Increment(ref reads) <= 2)
            {
                return Task.CompletedTask;
            }

            var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            token.Register(() =>
            {
                if (answer.TrySetCanceled(token))
                {
                    Interlocked.Increment(ref cancelled);
                }
            });
            if (seconds is { } lasts)
            {
                Time.CreateTimer(_ => answer.TrySetResult(), null, TimeSpan.FromSeconds(lasts), Timeout.InfiniteTimeSpan);
            }

            return answer.Task;
        });

        var run = RunAsync(_ => [Scan], gate, options: Options with { AdvertFresh = TimeSpan.FromSeconds(1.5) });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        stop.CancelAfter(TimeSpan.FromSeconds(10));
        for (var step = 0; step < 20 && await Task.WhenAny(run, Time.WaitForTimerAsync(stop.Token)) != run; step++)
        {
            Time.TryAdvanceToNextTimer();
        }

        (await run.WaitAsync(TimeSpan.FromSeconds(1), Ct)).Failures.Should().Equal(Scan);
        (Time.GetUtcNow() - began).Should().Be(Options.StepInterval);
        cancelled.Should().Be(seconds is null ? 2 : 0, "a read is given up only when the time is over");
    }

    [Fact]
    public async Task A_check_that_lacks_more_than_a_scan_answers_at_once()
    {
        var changed = new GateFailure(KeyMoveGateIds.StartNodeList, "src:view_changed");

        (await RunAsync(_ => [Scan, changed])).Failures.Should().Equal(Scan, changed);
        _checks.Should().Be(1);
    }

    [Fact]
    public async Task A_failed_scan_is_left_to_the_check_that_follows()
    {
        var failed = new GateFailure("instance.destination_empty", "read_timeout");
        _source.SetException(new TimeoutException());
        _destination.SetResult();

        (await RunAsync(check => check == 1 ? [Scan] : [failed])).Failures.Should().Equal(failed);
        _checks.Should().Be(2);
    }

    [Fact]
    public async Task A_check_that_starts_another_scan_each_time_ends()
    {
        _source.SetResult();
        _destination.SetResult();

        (await RunAsync(_ => [Scan])).Failures.Should().Equal(Scan);
        _checks.Should().Be(4);
    }

    [Fact]
    public async Task A_stop_ends_the_wait()
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var run = RunAsync(_ => [Scan], cancellationToken: stop.Token);
        await Time.WaitForTimerAsync(Ct);
        await stop.CancelAsync();

        await ((Func<Task>)(() => run)).Should().ThrowAsync<OperationCanceledException>();
    }

    // The nodes write their adverts every 2.2 s. The approval read them 5.3 s before the check that passes, and an advert lives for 6 s:
    // without a read in between, the first one could have ended before the next was written.
    [Fact]
    public async Task A_view_no_node_left_keeps_its_stable_time_while_the_attempt_waits_for_a_scan()
    {
        var began = Time.GetUtcNow();
        var views = new SideViewStability(Time, Options.AdvertFresh);
        Observe(RecordSide.Src);
        Observe(RecordSide.Dst);
        Time.Advance(TimeSpan.FromSeconds(3.5));
        var gate = _gate with
        {
            Source = _gate.Source with { ObserveCloseFlags = (_, _) => ObserveAsync(RecordSide.Src) },
            Destination = _gate.Destination with { ObserveCloseFlags = (_, _) => ObserveAsync(RecordSide.Dst) },
        };
        var stable = TimeSpan.Zero;

        var run = RunAsync(
            check =>
            {
                if (check == 1)
                {
                    return [Scan];
                }

                stable = new[] { Observe(RecordSide.Src), Observe(RecordSide.Dst) }.Min();
                return [];
            },
            gate);
        await Time.WaitForTimerAsync(Ct);
        Time.Advance(TimeSpan.FromSeconds(1.8));
        _source.SetResult();
        _destination.SetResult();
        await run.WaitAsync(TimeSpan.FromSeconds(10), Ct);

        stable.Should().Be(TimeSpan.FromSeconds(5.3));

        Task ObserveAsync(RecordSide side)
        {
            Observe(side);
            return Task.CompletedTask;
        }

        TimeSpan Observe(RecordSide side)
        {
            var written = new[] { -1.9, 0.3, 2.5, 4.7 }.Last(at => began + TimeSpan.FromSeconds(at) <= Time.GetUtcNow());
            var at = began + TimeSpan.FromSeconds(written);
            return views.Observer(side)(PlannerKit.Group, [new NodeAdvert("n1", Time.GetUtcNow() - at, [], at.ToUnixTimeMilliseconds())]);
        }
    }

    private InstanceMoveGateInput Reading(Func<CancellationToken, Task> read) => _gate with
    {
        Source = _gate.Source with { ObserveCloseFlags = (_, token) => read(token) },
        Destination = _gate.Destination with { ObserveCloseFlags = (_, token) => read(token) },
    };

    private Task<InstanceGateDecision> RunAsync(
        Func<int, IReadOnlyList<GateFailure>> decide, InstanceMoveGateInput? gate = null, CancellationToken? cancellationToken = null, StageDriverOptions? options = null)
    {
        var input = gate ?? _gate;
        input = input with
        {
            Source = input.Source with { InventoryFlight = () => _source.Task },
            Destination = input.Destination with { InventoryFlight = () => _destination.Task },
        };
        return new PendingRecheck(input, options ?? Options, Time).RunAsync(
            (_, _, _) => Task.FromResult(new InstanceGateDecision(decide(++_checks))), PlannerKit.Group, Pending, cancellationToken ?? Ct);
    }
}
