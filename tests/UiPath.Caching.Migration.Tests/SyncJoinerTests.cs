using System.Collections.Concurrent;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

/// <summary>Blocking callers that join a shared load: what happens to their budgets when the load fails, is handed over or is cut.</summary>
public sealed class SyncJoinerTests : BlockingCallTestBase
{
    // Under the one-second slice cap, so Slice() tells a stopped budget (the cap) from a running one (what is left).
    private static readonly TimeSpan Budget = TimeSpan.FromMilliseconds(800);
    private static readonly TimeSpan Half = TimeSpan.FromMilliseconds(400);

    private readonly ConcurrentQueue<SyncBudget> _budgets = new();

    [Fact]
    public async Task A_joiner_of_a_generator_that_throws_gets_the_exception_with_its_budget_resumed_and_no_timer_left()
    {
        var node = Node();
        var (readGate, generating, release) = Gates();
        node.LibraryBackend.AfterRead = () => readGate.Task;
        ICache<Item> cache = node.Cache;
        var timers = Clock.TimerCount;

        var leader = node.Cache.GetOrAddAsync("k", Failing(generating, release), default, Ct).AsTask();
        await UntilAsync(() => node.LibraryBackend.Reads == 1);
        var joiner = OnOwnThread(() => cache.GetOrAdd("k", () => new Item("own"), Ct));
        var budget = await BudgetAsync(1, joiner);
        readGate.SetResult();
        await SignalledAsync(generating.Task, joiner, leader);
        await StoppedAsync(budget, joiner);
        Clock.Advance(Budget * 2);

        release.SetResult();

        await AwaitThrowsAsync<InvalidOperationException>(joiner);
        await FluentActions.Awaiting(() => leader).Should().ThrowAsync<InvalidOperationException>();
        budget.Slice().Should().Be(Budget, "the generator's time is not taken from the joiner's budget");
        Clock.TimerCount.Should().Be(timers);
    }

    [Fact]
    public async Task Stopped_joiners_of_a_leader_cancelled_while_it_generates_are_resumed_and_load_once_for_themselves()
    {
        var node = Node();
        var (readGate, generating, _) = Gates();
        node.LibraryBackend.AfterRead = () => readGate.Task;
        ICache<Item> cache = node.Cache;
        var timers = Clock.TimerCount;
        using var leaderCancel = new CancellationTokenSource();
        var runs = 0;
        Item? Own()
        {
            Interlocked.Increment(ref runs);
            return new Item("own");
        }

        async Task<Item?> Leading(CancellationToken token)
        {
            generating.TrySetResult();
            await new TaskCompletionSource().Task.WaitAsync(token);
            return new Item("leader");
        }

        var leader = node.Cache.GetOrAddAsync("k", Leading, default, leaderCancel.Token).AsTask();
        await UntilAsync(() => node.LibraryBackend.Reads == 1);
        var first = OnOwnThread(() => cache.GetOrAdd("k", Own, Ct));
        var second = OnOwnThread(() => cache.GetOrAdd("k", Own, Ct));
        var firstBudget = await BudgetAsync(1, first, second);
        var secondBudget = await BudgetAsync(2, first, second);
        readGate.SetResult();
        await SignalledAsync(generating.Task, first, second, leader);
        await StoppedAsync(firstBudget, first, second);
        await StoppedAsync(secondBudget, first, second);
        Clock.Advance(Budget * 2);

        await leaderCancel.CancelAsync();

        (await AwaitAsync(first)).Should().Be(new Item("own"));
        (await AwaitAsync(second)).Should().Be(new Item("own"));
        await FluentActions.Awaiting(() => leader).Should().ThrowAsync<OperationCanceledException>();
        runs.Should().Be(1, "one joiner takes the load over and the other joins it");
        firstBudget.Slice().Should().Be(Budget);
        secondBudget.Slice().Should().Be(Budget);
        Clock.TimerCount.Should().Be(timers);
    }

    [Fact]
    public async Task A_joiner_takes_the_load_over_once_the_leaders_budget_runs_out_and_keeps_what_is_left_of_its_own()
    {
        var node = Node();
        var answer = new TaskCompletionSource();
        node.LibraryBackend.AfterRead = () => answer.Task;
        ICache<Item> cache = node.Cache;
        var timers = Clock.TimerCount;
        var runs = 0;
        Item? Make(string value)
        {
            Interlocked.Increment(ref runs);
            return new Item(value);
        }

        var leader = OnOwnThread(() => cache.GetOrAdd("k", () => Make("leader"), Ct));
        var leaderBudget = await BudgetAsync(1, leader);
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || leader.IsCompleted);
        Clock.Advance(Half);
        var joiner = OnOwnThread(() => cache.GetOrAdd("k", () => Make("joiner"), Ct));
        var joinerBudget = await BudgetAsync(2, leader, joiner);
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || joiner.IsCompleted);
        Clock.Advance(Half);
        await AwaitThrowsAsync<CacheUnavailableException>(leader);
        leaderBudget.RanOut.Should().BeTrue();

        // The leader's read answers after it left: its load is refused the generator, and the joiner loads for itself.
        answer.SetResult();

        (await AwaitAsync(joiner)).Should().Be(new Item("joiner"));
        runs.Should().Be(1);
        node.LibraryBackend.Writes.Should().Be(1);
        joinerBudget.RanOut.Should().BeFalse();
        joinerBudget.Slice().Should().Be(Half, "the joiner had spent half its budget waiting on the leader");
        Clock.TimerCount.Should().Be(timers);
    }

    [Fact]
    public async Task On_the_source_path_a_joiner_is_stopped_while_the_load_generates_and_gets_its_value()
    {
        var node = Node(useLibrary: _ => false);
        var (readGate, generating, release) = Gates();
        node.SourceBackend.AfterRead = () => readGate.Task;
        ICache<Item> cache = node.Cache;
        var timers = Clock.TimerCount;

        async Task<Item?> Leading(CancellationToken token)
        {
            generating.TrySetResult();
            await release.Task;
            return new Item("made");
        }

        var leader = node.Cache.GetOrAddAsync("k", Leading, default, Ct).AsTask();
        await UntilAsync(() => node.SourceBackend.Reads == 1);
        var joiner = OnOwnThread(() => cache.GetOrAdd("k", () => new Item("own"), Ct));
        var budget = await BudgetAsync(1, joiner);
        readGate.SetResult();
        await SignalledAsync(generating.Task, joiner, leader);
        await StoppedAsync(budget, joiner);
        Clock.Advance(Budget * 2);

        release.SetResult();

        (await AwaitAsync(joiner)).Should().Be(new Item("made"));
        (await leader).Should().Be(new Item("made"));
        budget.Path.Should().Be(RoutePath.Source);
        budget.Slice().Should().Be(Budget);
        node.SourceBackend.Writes.Should().Be(1);
        node.LibraryBackend.Reads.Should().Be(0);
        Clock.TimerCount.Should().Be(timers);
    }

    [Fact]
    public async Task A_joiner_of_a_leader_whose_fill_write_the_budget_cuts_gets_the_value_the_leader_made()
    {
        var node = Node(pendingWindow: TimeSpan.FromSeconds(30));
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.LibraryBackend.InFlight = token => answer.Task.WaitAsync(token);
        ICache<Item> cache = node.Cache;
        var timers = Clock.TimerCount;

        var leader = OnOwnThread(() => cache.GetOrAdd("k", () => new Item("made"), Ct));
        var leaderBudget = await BudgetAsync(1, leader);
        await UntilAsync(() => node.LibraryBackend.Writes == 1 || leader.IsCompleted);
        Clock.Advance(Half);
        var joiner = OnOwnThread(() => cache.GetOrAdd("k", () => new Item("own"), Ct));
        var joinerBudget = await BudgetAsync(2, leader, joiner);
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || joiner.IsCompleted);

        Clock.Advance(Half);

        (await AwaitAsync(leader)).Should().Be(new Item("made"));
        (await AwaitAsync(joiner)).Should().Be(new Item("made"));
        leaderBudget.RanOut.Should().BeTrue();
        joinerBudget.RanOut.Should().BeFalse();
        joinerBudget.Slice().Should().Be(Half);
        node.Cache.PendingKeyCount.Should().Be(1, "the cut write may still land");

        // The pending write's settle timer is the one left; once it has run, no timer of either budget is.
        await node.Time.WaitForTimerAsync(TimeSpan.FromSeconds(30), Ct);
        Clock.Advance(TimeSpan.FromSeconds(30));
        await node.Core.DrainAsync().WaitAsync(Ct);
        node.Cache.PendingKeyCount.Should().Be(0);
        Clock.TimerCount.Should().Be(timers);
    }

    private static (TaskCompletionSource ReadGate, TaskCompletionSource Generating, TaskCompletionSource Release) Gates() =>
        (new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously));

    private static Func<CancellationToken, Task<Item?>> Failing(TaskCompletionSource generating, TaskCompletionSource release) => async _ =>
    {
        generating.TrySetResult();
        await release.Task;
        throw new InvalidOperationException("The generator failed.");
    };

    private TestNode Node(Func<string, bool>? useLibrary = null, TimeSpan? pendingWindow = null)
    {
        var node = NewNode(useLibrary, pendingWindow: pendingWindow, sourceTimeout: Budget);
        node.Core.SyncBudgetMade = budget =>
        {
            _budgets.Enqueue(budget);
            Changes.Pulse();
        };
        return node;
    }

    /// <summary>The budget of the <paramref name="nth"/> blocking call that missed the local tier, once that call has made it.</summary>
    private async Task<SyncBudget> BudgetAsync(int nth, params Task[] calls)
    {
        await UntilAsync(() => _budgets.Count >= nth || calls.Any(c => c.IsCompleted));
        _budgets.Count.Should().BeGreaterThanOrEqualTo(nth, "every blocking call should still be waiting");
        return _budgets.ElementAt(nth - 1);
    }

    /// <summary>Waits until the joiner's budget has stopped for the load's generator: it then sleeps the slice cap.</summary>
    private Task StoppedAsync(SyncBudget budget, params Task[] calls) =>
        UntilAsync(() => budget.Slice() == SyncBudget.DefaultSliceCap || calls.Any(c => c.IsCompleted));
}
