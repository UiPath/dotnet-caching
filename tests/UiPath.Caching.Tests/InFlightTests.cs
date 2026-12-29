using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

public class InFlightTests
{
    private const string AbandonedFailure = "work failed after every caller left";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // The exception type, not a factory: a delegate does not serialize, so each row would not show on its own.
    public static TheoryData<Type, bool> StarterFailures() => new()
    {
        { typeof(InvalidOperationException), false },
        { typeof(InvalidOperationException), true },
        { typeof(OperationCanceledException), false },
        { typeof(OperationCanceledException), true },
        { typeof(TaskCanceledException), false },
        { typeof(TaskCanceledException), true },
    };

    [Fact]
    public async Task Concurrent_callers_for_one_key_share_one_run()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var runs = 0;

        var callers = Enumerable.Range(0, 10)
            .Select(_ => flights.RunAsync("k", release, (r, _) => { Interlocked.Increment(ref runs); return new ValueTask<int>(r.Task); }, Ct).AsTask())
            .ToArray();
        release.SetResult(42);

        (await Task.WhenAll(callers)).Should().AllBeEquivalentTo(42);
        runs.Should().Be(1);
    }

    [Fact]
    public async Task A_run_is_abandoned_only_once_every_caller_has_left()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var firstLeaves = new CancellationTokenSource();
        using var secondLeaves = new CancellationTokenSource();
        var observed = new List<bool>();
        IInFlightRun? seen = null;
        ValueTask<int> Work(TaskCompletionSource<int> gate, IInFlightRun run)
        {
            seen = run;
            return new ValueTask<int>(gate.Task);
        }

        var first = flights.RunAsync("k", release, Work, firstLeaves.Token).AsTask();
        var second = flights.RunAsync("k", release, Work, secondLeaves.Token).AsTask();
        observed.Add(seen!.IsAbandoned);
        await firstLeaves.CancelAsync();
        await first.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        observed.Add(seen.IsAbandoned);
        await secondLeaves.CancelAsync();
        await second.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        observed.Add(seen.IsAbandoned);
        release.SetResult(1);

        observed.Should().Equal(false, false, true);
    }

    [Fact]
    public async Task A_run_whose_caller_stays_is_not_abandoned_when_it_ends()
    {
        var flights = new InFlight<string, int>();
        IInFlightRun? seen = null;

        var result = await flights.RunAsync("k", 7, (s, run) => { seen = run; return new ValueTask<int>(s); }, Ct);

        result.Should().Be(7);
        seen!.IsAbandoned.Should().BeFalse();
        seen.IsCompleted.Should().BeTrue();
    }

    [Fact]
    public async Task Different_keys_run_separately()
    {
        var flights = new InFlight<string, string>();

        var a = await flights.RunAsync("a", "A", static (s, _) => new ValueTask<string>(s), Ct);
        var b = await flights.RunAsync("b", "B", static (s, _) => new ValueTask<string>(s), Ct);

        (a, b).Should().Be(("A", "B"));
    }

    [Fact]
    public async Task A_caller_cancelled_before_it_arrives_starts_no_work()
    {
        var flights = new InFlight<string, int>();
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        var runs = 0;

        var call = () => flights.RunAsync("k", 0, (_, _) => new ValueTask<int>(Interlocked.Increment(ref runs)), cancelled.Token).AsTask();

        await call.Should().ThrowAsync<OperationCanceledException>();
        runs.Should().Be(0);
        flights.Count.Should().Be(0);
    }


    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Work_every_caller_left_fails_without_an_unobserved_exception(bool workEnds)
    {
        var unobserved = 0;
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            if (e.Exception.InnerExceptions.Any(x => x.Message == AbandonedFailure))
            {
                Interlocked.Increment(ref unobserved);
            }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await AbandonAFailingRunAsync(workEnds);
#pragma warning disable S1215 // The test needs the abandoned task finalized to prove it raises no unobserved exception.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
#pragma warning restore S1215

            Volatile.Read(ref unobserved).Should().Be(0);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [Fact]
    public async Task Work_every_caller_left_cannot_commit()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var committed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var leaving = new CancellationTokenSource();
        async ValueTask<int> IgnoreCancellation(TaskCompletionSource gate, IInFlightRun run)
        {
            await gate.Task;
            committed.SetResult(run.TryCommit(0, static _ => { }));
            return 0;
        }

        var abandoned = flights.RunAsync("k", release, IgnoreCancellation, leaving.Token).AsTask();
        await leaving.CancelAsync();
        await abandoned.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        release.SetResult();

        (await committed.Task.WaitAsync(Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_finished_run_is_not_reused()
    {
        var flights = new InFlight<string, int>();
        var runs = 0;

        await flights.RunAsync("k", 0, (_, _) => new ValueTask<int>(Interlocked.Increment(ref runs)), Ct);
        var second = await flights.RunAsync("k", 0, (_, _) => new ValueTask<int>(Interlocked.Increment(ref runs)), Ct);

        second.Should().Be(2);
    }

    [Fact]
    public async Task A_failure_reaches_every_caller()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);

        var callers = Enumerable.Range(0, 3)
            .Select(_ => flights.RunAsync("k", release, static (r, _) => new ValueTask<int>(r.Task), Ct).AsTask())
            .ToArray();
        release.SetException(new InvalidOperationException("boom"));

        foreach (var caller in callers)
        {
            await caller.Invoking(c => c).Should().ThrowAsync<InvalidOperationException>();
        }
    }

    [Fact]
    public async Task A_caller_that_cancels_leaves_the_run_going_for_the_others()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var workToken = CancellationToken.None;
        using var leaving = new CancellationTokenSource();

        var leaverRun = flights.RunAsync("k", release, (r, run) => { workToken = run.Token; return new ValueTask<int>(r.Task); }, leaving.Token);
        var leaver = leaverRun.AsTask();
        var stayer = flights.RunAsync("k", release, static (r, _) => new ValueTask<int>(r.Task), Ct).AsTask();
        await leaving.CancelAsync();

        await leaver.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        workToken.IsCancellationRequested.Should().BeFalse();
        release.SetResult(7);
        (await stayer).Should().Be(7);
    }

    [Fact]
    public async Task The_run_is_cancelled_once_every_caller_has_cancelled()
    {
        var flights = new InFlight<string, int>();
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var first = new CancellationTokenSource();
        using var second = new CancellationTokenSource();
        static async ValueTask<int> UntilCancelled(TaskCompletionSource seen, IInFlightRun run)
        {
            using var registration = run.Token.Register(() => seen.TrySetResult());
            await seen.Task;
            run.Token.ThrowIfCancellationRequested();
            return 0;
        }

        var aRun = flights.RunAsync("k", cancelled, UntilCancelled, first.Token);
        var a = aRun.AsTask();
        var b = flights.RunAsync("k", cancelled, UntilCancelled, second.Token).AsTask();
        await first.CancelAsync();
        cancelled.Task.IsCompleted.Should().BeFalse("one caller is still waiting");
        await second.CancelAsync();

        await cancelled.Task.WaitAsync(Ct);
        await a.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        await b.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task A_run_every_caller_left_leaves_the_table_even_if_its_work_ignores_cancellation()
    {
        var flights = new InFlight<string, int>();
        var never = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var leaving = new CancellationTokenSource();

        var abandoned = flights.RunAsync("k", never, static (n, _) => new ValueTask<int>(n.Task), leaving.Token).AsTask();
        await leaving.CancelAsync();
        await abandoned.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();

        flights.Count.Should().Be(0);
    }

    [Fact]
    public async Task A_caller_after_everyone_left_starts_a_fresh_run()
    {
        var flights = new InFlight<string, int>();
        var runs = 0;
        using var leaving = new CancellationTokenSource();
        async ValueTask<int> Hang(int _, IInFlightRun run)
        {
            Interlocked.Increment(ref runs);
            await new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(run.Token);
            return 0;
        }

        var abandoned = flights.RunAsync("k", 0, Hang, leaving.Token).AsTask();
        await leaving.CancelAsync();
        await abandoned.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();

        var fresh = await flights.RunAsync("k", 0, (_, _) => new ValueTask<int>(Interlocked.Increment(ref runs)), Ct);

        fresh.Should().Be(2);
    }

    [Theory]
    [MemberData(nameof(StarterFailures))]
    public async Task A_starter_surfaces_the_exception_its_work_failed_with(Type failure, bool cancellableToken)
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var source = new CancellationTokenSource();
        var expected = (Exception)Activator.CreateInstance(failure, "not ours")!;
        async ValueTask<int> FailLate(TaskCompletionSource gate, IInFlightRun run)
        {
            await gate.Task;
            throw expected;
        }

        var starter = flights.RunAsync("k", release, FailLate, cancellableToken ? source.Token : CancellationToken.None).AsTask();
        release.SetResult();

        var thrown = await starter.Invoking(t => t).Should().ThrowAsync<Exception>();
        thrown.Which.Should().BeSameAs(expected);
    }

    [Theory]
    [MemberData(nameof(StarterFailures))]
    public async Task A_joiner_surfaces_the_exception_the_starters_work_failed_with(Type failure, bool cancellableToken)
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var source = new CancellationTokenSource();
        var expected = (Exception)Activator.CreateInstance(failure, "not ours")!;
        async ValueTask<int> FailLate(TaskCompletionSource gate, IInFlightRun run)
        {
            await gate.Task;
            throw expected;
        }

        var token = cancellableToken ? source.Token : CancellationToken.None;
        var starterRun = flights.RunAsync("k", release, FailLate, token);
        var starter = starterRun.AsTask();
        var joiner = flights.RunAsync("k", release, FailLate, token).AsTask();
        release.SetResult();

        (await starter.Invoking(t => t).Should().ThrowAsync<Exception>()).Which.Should().BeSameAs(expected);
        (await joiner.Invoking(t => t).Should().ThrowAsync<Exception>()).Which.Should().BeSameAs(expected);
    }

    [Fact]
    public async Task A_starter_that_cancels_while_waiting_surfaces_a_TaskCanceledException_and_the_joiner_gets_the_value()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var leaving = new CancellationTokenSource();

        var starterRun = flights.RunAsync("k", release, static (r, _) => new ValueTask<int>(r.Task), leaving.Token);
        var starter = starterRun.AsTask();
        var joiner = flights.RunAsync("k", release, static (r, _) => new ValueTask<int>(r.Task), Ct).AsTask();
        await leaving.CancelAsync();

        await starter.Invoking(t => t).Should().ThrowExactlyAsync<TaskCanceledException>();
        release.SetResult(9);
        (await joiner).Should().Be(9);
    }

    [Fact]
    public async Task A_starter_that_cancels_while_alone_surfaces_a_TaskCanceledException()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var leaving = new CancellationTokenSource();

        var starter = flights.RunAsync("k", release, static (r, _) => new ValueTask<int>(r.Task), leaving.Token).AsTask();
        await leaving.CancelAsync();

        await starter.Invoking(t => t).Should().ThrowExactlyAsync<TaskCanceledException>();
        flights.Count.Should().Be(0);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task A_starter_whose_work_ends_asynchronously_resumes_on_the_thread_that_ended_it(bool cancellableToken, bool workEnds)
    {
        var flights = new InFlight<string, int>();
        const int Rounds = 100;
        var inline = 0;
        for (var i = 0; i < Rounds; i++)
        {
            // The work's continuation runs inside SetResult, and the starter's after it unless the run queues it.
            var release = new TaskCompletionSource<int>();
            var resumedOn = 0;
            async Task Resume()
            {
                var token = cancellableToken ? Ct : CancellationToken.None;
                if (workEnds)
                {
                    await flights.StartOrJoinAsync("k", release, EndOwn, token, out _).ConfigureAwait(false);
                }
                else
                {
                    await flights.RunAsync("k", release, static (r, _) => new ValueTask<int>(r.Task), token).ConfigureAwait(false);
                }
                Volatile.Write(ref resumedOn, Environment.CurrentManagedThreadId);
            }

            var starter = Resume();
            var endedOn = Environment.CurrentManagedThreadId;
            release.SetResult(1);
            inline += Volatile.Read(ref resumedOn) == endedOn ? 1 : 0;
            await starter;
        }

        // A starter that was not yet waiting when the work ended resumes on its own thread, which a busy machine does now and then; a hop makes it every round.
        inline.Should().BeGreaterThan(Rounds * 9 / 10, "a starter waits on the work it started, not on a task the run publishes through a thread-pool hop");
    }

    [Fact]
    public async Task Callers_of_a_run_its_work_ends_are_told_who_started_it_and_share_its_value()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);

        var starterRun = flights.StartOrJoinAsync("k", release, EndOwn, Ct, out var started);
        var starter = starterRun.AsTask();
        var joiner = flights.StartOrJoinAsync("k", release, EndOwn, Ct, out var startedToo).AsTask();
        release.SetResult(42);

        (started, startedToo).Should().Be((true, false));
        (await starter, await joiner).Should().Be((42, 42));
        flights.Count.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_run_its_work_ends_has_left_the_table_when_its_callers_resume(bool cancellableToken)
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var token = cancellableToken ? Ct : CancellationToken.None;
        async Task<int> RunsOnResume(ValueTask<int> call)
        {
            await call.ConfigureAwait(false);
            return flights.Count;
        }

        var starter = RunsOnResume(flights.StartOrJoinAsync("k", release, EndOwn, token, out _));
        var joiner = RunsOnResume(flights.StartOrJoinAsync("k", release, EndOwn, token, out _));
        release.SetResult(1);

        (await starter).Should().Be(0);
        (await joiner).Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(StarterFailures))]
    public async Task A_failure_of_work_that_ends_its_run_reaches_the_starter_and_the_joiner(Type failure, bool cancellableToken)
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var source = new CancellationTokenSource();
        var expected = (Exception)Activator.CreateInstance(failure, "not ours")!;
        var token = cancellableToken ? source.Token : CancellationToken.None;

        var starterRun = flights.StartOrJoinAsync("k", release, EndOwn, token, out _);
        var starter = starterRun.AsTask();
        var joiner = flights.StartOrJoinAsync("k", release, EndOwn, token, out _).AsTask();
        release.SetException(expected);

        (await starter.Invoking(t => t).Should().ThrowAsync<Exception>()).Which.Should().BeSameAs(expected);
        (await joiner.Invoking(t => t).Should().ThrowAsync<Exception>()).Which.Should().BeSameAs(expected);
        flights.Count.Should().Be(0);
    }

    [Fact]
    public async Task A_starter_that_cancels_leaves_work_that_ends_its_run_going_for_the_joiner()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var leaving = new CancellationTokenSource();

        var starterRun = flights.StartOrJoinAsync("k", release, EndOwn, leaving.Token, out _);
        var starter = starterRun.AsTask();
        var joiner = flights.StartOrJoinAsync("k", release, EndOwn, Ct, out _).AsTask();
        await leaving.CancelAsync();

        await starter.Invoking(t => t).Should().ThrowExactlyAsync<TaskCanceledException>();
        flights.Count.Should().Be(1, "the joiner still waits on the run");
        release.SetResult(9);
        (await joiner).Should().Be(9);
        flights.Count.Should().Be(0);
    }

    [Fact]
    public async Task Work_that_ends_its_run_before_it_yields_leaves_no_run_behind()
    {
        var flights = new InFlight<string, int>();
        var runs = 0;
        ValueTask<int> EndNow(int value, IInFlightEnd<int> run)
        {
            Interlocked.Increment(ref runs);
            run.Complete(value);
            return new ValueTask<int>(value);
        }

        var first = await flights.StartOrJoinAsync("k", 1, EndNow, Ct, out var started);
        var second = await flights.StartOrJoinAsync("k", 2, EndNow, Ct, out var startedAgain);

        (first, second, started, startedAgain, runs).Should().Be((1, 2, true, true, 2));
        flights.Count.Should().Be(0);
    }

    [Fact]
    public async Task Work_that_fails_its_run_before_it_yields_surfaces_the_failure_and_leaves_no_run_behind()
    {
        var flights = new InFlight<string, int>();
        var expected = new InvalidOperationException("now");
        static ValueTask<int> FailNow(Exception failure, IInFlightEnd<int> run)
        {
            run.Fail(failure);
            return ValueTask.FromException<int>(failure);
        }

        var call = () => flights.StartOrJoinAsync("k", expected, FailNow, Ct, out _).AsTask();

        (await call.Should().ThrowAsync<InvalidOperationException>()).Which.Should().BeSameAs(expected);
        flights.Count.Should().Be(0);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Readers_that_join_a_run_its_starter_runs_itself_share_the_end_the_starter_gives_it(bool joinersCancel, bool fails)
    {
        var flights = new InFlight<string, int>();
        var failure = new InvalidOperationException("the work failed");
        var joinerRuns = 0;

        flights.TryStart("k", out var run).Should().BeTrue("no run holds the key");
        var joiners = Enumerable.Range(0, 9)
            .Select(_ => flights.RunAsync("k", 0, (_, _) => new ValueTask<int>(Interlocked.Increment(ref joinerRuns)), Token(joinersCancel)).AsTask())
            .ToArray();
        var whileOpen = (Runs: flights.Count, Ended: joiners.Count(joiner => joiner.IsCompleted));
        if (fails)
        {
            run!.Fail(failure);
        }
        else
        {
            run!.Complete(42);
        }

        foreach (var joiner in joiners)
        {
            var failed = await Record.ExceptionAsync(() => joiner);
            failed.Should().BeSameAs(fails ? failure : null);
        }

        if (!fails)
        {
            (await Task.WhenAll(joiners)).Should().AllBeEquivalentTo(42);
        }

        whileOpen.Should().Be((1, 0), "the run ends only through its starter");
        joinerRuns.Should().Be(0, "a reader that finds the run joins it and runs no work");
        flights.Count.Should().Be(0, "a run that ended leaves the table, failed or not");
        flights.TryStart("k", out var fresh).Should().BeTrue("a reader that arrives after the run ended starts a new one");
        fresh!.Complete(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_joiner_that_cancels_leaves_a_run_its_starter_runs_itself_going(bool stayerCancels)
    {
        var flights = new InFlight<string, int>();
        using var leaving = new CancellationTokenSource();
        var joinerRuns = 0;
        ValueTask<int> Join(CancellationToken token) => flights.RunAsync("k", 0, (_, _) => new ValueTask<int>(Interlocked.Increment(ref joinerRuns)), token);

        flights.TryStart("k", out var run).Should().BeTrue();
        var leaver = Join(leaving.Token).AsTask();
        var stayer = Join(Token(stayerCancels)).AsTask();
        await leaving.CancelAsync();

        await leaver.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        run!.Token.CanBeCanceled.Should().BeFalse("the starter cannot leave, so nothing can cancel its run");
        stayer.IsCompleted.Should().BeFalse();
        flights.Count.Should().Be(1, "the run goes on for the starter and the reader that stayed");
        run.TryCommit(0, static _ => { }).Should().BeTrue("the starter still runs the work when it comes to commit");
        run.Complete(7);
        (await stayer).Should().Be(7);
        joinerRuns.Should().Be(0);
        flights.Count.Should().Be(0);
    }

    [Fact]
    public async Task A_run_its_starter_runs_itself_goes_on_when_its_only_joiner_cancels()
    {
        var flights = new InFlight<string, int>();
        using var leaving = new CancellationTokenSource();
        var joinerRuns = 0;
        ValueTask<int> Join(CancellationToken token) => flights.RunAsync("k", 0, (_, _) => new ValueTask<int>(Interlocked.Increment(ref joinerRuns)), token);

        flights.TryStart("k", out var run).Should().BeTrue();
        var leaver = Join(leaving.Token).AsTask();
        await leaving.CancelAsync();
        await leaver.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();

        var late = Join(Ct).AsTask();
        flights.Count.Should().Be(1);
        run!.Complete(7);

        (await late).Should().Be(7, "a reader after the one that left still joins the starter's run");
        joinerRuns.Should().Be(0);
        flights.Count.Should().Be(0);
    }

    [Fact]
    public async Task A_reader_whose_token_cannot_cancel_takes_no_key_a_run_holds()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var holder = flights.RunAsync("k", release, static (r, _) => new ValueTask<int>(r.Task), Ct).AsTask();

        flights.TryStart("k", out var second).Should().BeFalse("a run a reader that can cancel started holds the key");
        second.Should().BeNull();
        flights.Count.Should().Be(1);
        release.SetResult(1);
        await holder;

        flights.TryStart("k", out var own).Should().BeTrue("the run ended, so the key is free");
        flights.TryStart("k", out var third).Should().BeFalse("a run its starter runs itself holds the key too");
        third.Should().BeNull();
        flights.Count.Should().Be(1);
        own!.Complete(2);
        flights.Count.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_run_its_starter_ends_with_no_reader_joined_leaves_no_run_behind(bool fails)
    {
        var flights = new InFlight<string, int>();

        for (var read = 1; read <= 2; read++)
        {
            flights.TryStart("k", out var run).Should().BeTrue("each reader finds no run and starts its own");
            if (fails)
            {
                run!.Fail(new InvalidOperationException("now"));
            }
            else
            {
                run!.Complete(read);
            }

            flights.Count.Should().Be(0);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_caller_that_joined_a_cancelled_run_runs_again_and_is_told_which_run_answered(bool workEnds)
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var own = 0;
        var first = Retrying(flights, workEnds, () => new ValueTask<int>(release.Task));
        var joined = Retrying(flights, workEnds, () => new ValueTask<int>(Interlocked.Increment(ref own)));

        release.SetException(CancelledSharedLoadContract.Cancelled());

        (await joined.AsTask().WaitAsync(Ct)).Should().Be(1);
        await CancelledSharedLoadContract.Throws<OperationCanceledException>(first.AsTask());
        flights.Count.Should().Be(0);
    }

    [Fact]
    public async Task A_caller_that_ran_again_gets_the_run_its_value_came_from()
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = flights.StartOrJoinAsync("k", () => new ValueTask<int>(release.Task), EndAsync, Ct, out _).AsTask();
        static ValueTask<int> Second(int state, IInFlightEnd<int> run)
        {
            run.Expiration = DateTimeOffset.UnixEpoch;
            run.Complete(state);
            return new ValueTask<int>(state);
        }

        var pending = flights.StartOrJoinAsync("k", 2, Second, Ct, out var started, out var joinedRun);
        started.Should().BeFalse();
        var joined = flights.WaitOrRetryAsync(pending, joinedRun, "k", 2, Second, Ct).AsTask();
        release.SetException(CancelledSharedLoadContract.Cancelled());

        await CancelledSharedLoadContract.Throws<OperationCanceledException>(first);
        var (value, run) = await joined.WaitAsync(Ct);
        value.Should().Be(2);
        run.Should().NotBeSameAs(joinedRun);
        run.Expiration.Should().Be(DateTimeOffset.UnixEpoch);
        joinedRun.Expiration.Should().BeNull();
    }

    [Fact]
    public async Task A_run_every_retrying_caller_left_is_not_run_again()
    {
        var flights = new InFlight<string, int>();
        using var firstLeaves = new CancellationTokenSource();
        using var secondLeaves = new CancellationTokenSource();
        var runs = 0;
        ValueTask<int> Work(TaskCompletionSource<int> gate, IInFlightRun run)
        {
            Interlocked.Increment(ref runs);
            return new ValueTask<int>(gate.Task.WaitAsync(run.Token));
        }

        var never = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = flights.RunOrRetryAsync("k", never, Work, firstLeaves.Token).AsTask();
        var second = flights.RunOrRetryAsync("k", never, Work, secondLeaves.Token).AsTask();
        await firstLeaves.CancelAsync();
        await secondLeaves.CancelAsync();

        await CancelledSharedLoadContract.Throws<OperationCanceledException>(first);
        await CancelledSharedLoadContract.Throws<OperationCanceledException>(second);
        runs.Should().Be(1);
        flights.Count.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_caller_waits_for_three_cancelled_runs_at_most(bool workEnds)
    {
        var hook = new RunTableHook();
        var flights = new InFlight<string, int>(hook.Comparer<string>());
        var own = 0;
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var starters = new List<Task> { Retrying(flights, workEnds, () => new ValueTask<int>(release.Task)).AsTask() };
        var joined = Retrying(flights, workEnds, () => new ValueTask<int>(Interlocked.Increment(ref own))).AsTask();

        for (var run = 2; run <= 3; run++)
        {
            var next = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            var found = hook.TakeOver(() => starters.Add(Retrying(flights, workEnds, () => new ValueTask<int>(next.Task)).AsTask()));
            release.SetException(CancelledSharedLoadContract.Cancelled());
            await Task.WhenAny(found, joined).WaitAsync(Ct);
            release = next;
        }

        release.SetException(CancelledSharedLoadContract.Cancelled());

        await CancelledSharedLoadContract.Throws<OperationCanceledException>(joined);
        starters.Should().HaveCount(3);
        foreach (var starter in starters)
        {
            await CancelledSharedLoadContract.Throws<OperationCanceledException>(starter);
        }

        own.Should().Be(0);
    }

    [Fact]
    public void Only_a_cancellation_nobody_asked_for_is_tried_again_and_only_a_known_one_without_a_limit()
    {
        var cancelled = CancelledSharedLoadContract.Cancelled();
        var timedOut = new TaskCanceledException("timed out", new TimeoutException());
        var asked = new CancellationToken(canceled: true);
        var retry = default(CancelledLoadRetry);

        retry.Allows(cancelled, Ct).Should().BeTrue();
        retry.Allows(new TaskCanceledException("wrapped", new InvalidOperationException()), Ct).Should().BeTrue();
        retry.Allows(cancelled, asked).Should().BeFalse("the caller's own token is cancelled");
        retry.Allows(timedOut, Ct).Should().BeFalse("a timeout is a failure");
        retry.Allows(new TimeoutException(), Ct).Should().BeFalse();
        retry.Allows(new InvalidOperationException(), Ct, asked).Should().BeFalse();

        var spent = retry.Next().NextAfter(asked).NextAfter(CancellationToken.None);
        retry.Next().NextAfter(asked).Allows(cancelled, Ct).Should().BeTrue("a load whose leader was cancelled is not counted");
        spent.Allows(cancelled, Ct).Should().BeFalse();
        spent.Allows(cancelled, Ct, asked).Should().BeTrue();
    }

    [Fact]
    public void Keys_that_differ_in_any_part_are_different_and_a_lifetime_that_is_not_set_is_not_zero()
    {
        var minute = TimeSpan.FromMinutes(1);
        var key = new InFlightKey("k", typeof(string), minute, null);

        key.Should().Be(new InFlightKey("k", typeof(string), TimeSpan.FromSeconds(60), null));
        key.GetHashCode().Should().Be(new InFlightKey("k", typeof(string), TimeSpan.FromSeconds(60), null).GetHashCode());
        new InFlightKey("k", typeof(string), null, null).Should().Be(new InFlightKey("k", typeof(string), null, null));
        var others = new[]
        {
            new InFlightKey("other", typeof(string), minute, null),
            new InFlightKey("k", typeof(int), minute, null),
            new InFlightKey("k", typeof(string), null, null),
            new InFlightKey("k", typeof(string), TimeSpan.Zero, null),
            new InFlightKey("k", typeof(string), minute, TimeSpan.Zero),
            new InFlightKey("k", typeof(string), minute, minute),
            new InFlightKey("k", typeof(string), null, minute),
            new InFlightKey("k", typeof(string), TimeSpan.Zero, TimeSpan.Zero),
            new InFlightKey("k", typeof(string), TimeSpan.MaxValue, null),
        };

        others.Should().OnlyHaveUniqueItems();
        others.Should().NotContain(key);
    }

    [Fact]
    public void A_key_with_the_lowest_lifetime_there_is_differs_from_one_with_that_lifetime_not_set()
    {
        var unset = new InFlightKey("k", typeof(string), null, null);
        var lowest = new InFlightKey("k", typeof(string), TimeSpan.MinValue, TimeSpan.MinValue);

        new InFlightKey("k", typeof(string), TimeSpan.MinValue, null).Should().NotBe(unset);
        new InFlightKey("k", typeof(string), null, TimeSpan.MinValue).Should().NotBe(unset);
        lowest.Should().NotBe(unset);
        lowest.Should().Be(new InFlightKey("k", typeof(string), TimeSpan.MinValue, TimeSpan.MinValue));
        lowest.GetHashCode().Should().Be(new InFlightKey("k", typeof(string), TimeSpan.MinValue, TimeSpan.MinValue).GetHashCode());
    }

    private static CancellationToken Token(bool cancels) => cancels ? Ct : CancellationToken.None;

    private static ValueTask<int> Retrying(InFlight<string, int> flights, bool workEnds, Func<ValueTask<int>> work) => workEnds
        ? flights.StartOrJoinOrRetryAsync("k", work, EndAsync, CancellationToken.None)
        : flights.RunOrRetryAsync("k", work, static (w, _) => w(), CancellationToken.None);

    private static async ValueTask<int> EndAsync(Func<ValueTask<int>> work, IInFlightEnd<int> run)
    {
        try
        {
            var value = await work();
            run.Complete(value);
            return value;
        }
        catch (Exception ex)
        {
            run.Fail(ex);
            throw;
        }
    }

    /// <summary>Work that ends its run itself, as a generation does: out of the table with its result or failure before its task completes.</summary>
    private static async ValueTask<int> EndOwn(TaskCompletionSource<int> release, IInFlightEnd<int> run)
    {
        try
        {
            var value = await release.Task;
            run.Complete(value);
            return value;
        }
        catch (Exception ex)
        {
            run.Fail(ex);
            throw;
        }
    }

    // Not inlined, so nothing in the calling frame keeps the flight reachable when the test collects.
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static async Task AbandonAFailingRunAsync(bool workEnds)
    {
        var flights = new InFlight<string, int>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var leaving = new CancellationTokenSource();
        async ValueTask<int> FailLate(TaskCompletionSource gate, IInFlightRun run)
        {
            await gate.Task;
            failing.SetResult();
            throw new InvalidOperationException(AbandonedFailure);
        }

        async ValueTask<int> FailLateAndEnd(TaskCompletionSource gate, IInFlightEnd<int> run)
        {
            try
            {
                return await FailLate(gate, run);
            }
            catch (Exception ex)
            {
                run.Fail(ex);
                throw;
            }
        }

        var abandonedRun = workEnds ? flights.StartOrJoinAsync("k", release, FailLateAndEnd, leaving.Token, out _) : flights.RunAsync("k", release, FailLate, leaving.Token);
        var abandoned = abandonedRun.AsTask();
        await leaving.CancelAsync();
        await abandoned.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        var completions = flights.Completions();
        release.SetResult();
        await failing.Task;
        await Task.WhenAll(completions.Select(t => t.ContinueWith(_ => { }, TaskScheduler.Default)));
    }
}
