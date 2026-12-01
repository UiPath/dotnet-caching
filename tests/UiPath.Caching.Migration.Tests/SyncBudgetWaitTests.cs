using System.Threading.Tasks.Sources;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

/// <summary>The waiting thread's own check of the budget, for a clock whose timers cannot run, as when the callers hold every pool thread.</summary>
public sealed class SyncBudgetWaitTests : BlockingCallTestBase
{
    private static readonly TimeSpan Short = TimeSpan.FromMilliseconds(50);

    [Fact]
    public async Task A_stopped_budget_wakes_its_thread_on_resume_so_a_timer_that_cannot_run_does_not_hold_the_call_past_the_budget()
    {
        // A cap of an hour: only the wake on resume can bring the thread back in time.
        using var budget = new SyncBudget(new StarvedClock(Clock), Short, TimeSpan.FromHours(1), CancellationToken.None);
        budget.Start(new Route(RoutePath.Library, Route.Flag));
        budget.Stop();
        var sleeping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        budget.Sleeping = () => sleeping.TrySetResult();

        var call = OnOwnThread(() => budget.Wait(new ValueTask<int>(new TaskCompletionSource<int>().Task)));
        await SignalledAsync(sleeping.Task, call);
        Clock.Advance(TimeSpan.FromMinutes(1));
        budget.Resume();
        Clock.Advance(Short);

        await AwaitThrowsAsync<OperationCanceledException>(call);
        budget.RanOut.Should().BeTrue();
    }

    [Fact]
    public async Task On_a_wrapped_clock_whose_timers_cannot_run_the_thread_ends_the_call_at_the_budget()
    {
        using var budget = new SyncBudget(new StarvedClock(Clock), Short, CancellationToken.None);
        budget.Start(new Route(RoutePath.Library, Route.Flag));
        var sleeping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        budget.Sleeping = () => sleeping.TrySetResult();

        var call = OnOwnThread(() => budget.Wait(new ValueTask<int>(new TaskCompletionSource<int>().Task)));
        await SignalledAsync(sleeping.Task, call);
        Clock.Advance(Short);

        await AwaitThrowsAsync<OperationCanceledException>(call);
        budget.RanOut.Should().BeTrue();
    }

    [Fact]
    public void A_budget_longer_than_a_blocking_wait_can_take_is_slept_in_slices_of_the_cap()
    {
        using var budget = new SyncBudget(Clock, TimeSpan.FromDays(30), CancellationToken.None);
        budget.Start(new Route(RoutePath.Library, Route.Flag));

        budget.Slice().Should().Be(SyncBudget.DefaultSliceCap);
    }

    [Fact]
    public void A_value_task_that_has_completed_is_read_once()
    {
        using var budget = new SyncBudget(Clock, Short, CancellationToken.None);
        budget.Start(new Route(RoutePath.Library, Route.Flag));
        var source = new PooledSource();
        var pending = source.Next();
        source.Complete(7);

        budget.Wait(pending).Should().Be(7);

        source.Reads.Should().Be(1);
    }

    [Fact]
    public async Task A_value_task_that_completes_while_the_thread_sleeps_is_read_once()
    {
        using var budget = new SyncBudget(Clock, TimeSpan.FromMinutes(1), CancellationToken.None);
        budget.Start(new Route(RoutePath.Library, Route.Flag));
        var sleeping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        budget.Sleeping = () => sleeping.TrySetResult();
        var source = new PooledSource();
        var pending = source.Next();

        var call = OnOwnThread(() => budget.Wait(pending));
        await SignalledAsync(sleeping.Task, call);
        source.Complete(7);

        await UntilAsync(() => call.IsCompleted);
        (await call).Should().Be(7);
        source.Reads.Should().Be(1);
    }

    [Fact]
    public void A_budget_refuses_the_generator_once_its_caller_has_given_up_or_returned()
    {
        using var cancel = new CancellationTokenSource();
        using var cancelled = new SyncBudget(Clock, Short, cancel.Token);
        cancelled.Start(new Route(RoutePath.Library, Route.Flag));
        cancel.Cancel();
        var returned = new SyncBudget(Clock, Short, CancellationToken.None);
        returned.Start(new Route(RoutePath.Library, Route.Flag));
        returned.Dispose();

        cancelled.TryClaim().Should().BeFalse();
        returned.TryClaim().Should().BeFalse();
    }

    /// <summary>A value task source that is reused after each read, as a pooled one is, so a second read of the same value task throws.</summary>
    private sealed class PooledSource : IValueTaskSource<int>
    {
        private ManualResetValueTaskSourceCore<int> _core;

        public int Reads { get; private set; }

        public ValueTask<int> Next() => new(this, _core.Version);

        public void Complete(int value) => _core.SetResult(value);

        public int GetResult(short token)
        {
            Reads++;
            var result = _core.GetResult(token);
            _core.Reset();
            return result;
        }

        public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            _core.OnCompleted(continuation, state, token, flags);
    }

    /// <summary>Tells the time of the test clock, but its timers never fire, as a timer whose callback waits for a pool thread.</summary>
    private sealed class StarvedClock(ManualTimeProvider clock) : TimeProvider
    {
        public override long TimestampFrequency => clock.TimestampFrequency;

        public override long GetTimestamp() => clock.GetTimestamp();

        public override DateTimeOffset GetUtcNow() => clock.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => new NeverTimer();

        private sealed class NeverTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
