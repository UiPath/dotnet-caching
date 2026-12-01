using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

public sealed class SyncBudgetTests : BlockingCallTestBase
{
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task A_sync_get_that_hits_the_local_tier_answers_at_once_and_starts_no_budget()
    {
        var node = NewNode(sourceTimeout: Budget, localCap: TimeSpan.FromMinutes(1));
        ICache<Item> cache = node.Cache;
        await cache.SetAsync("k", new Item("v"), TimeSpan.FromMinutes(5), Ct);
        await cache.GetAsync("k", Ct);
        var timers = Clock.TimerCount;

        cache.Get("k", Ct).Should().Be(new Item("v"));

        Clock.TimerCount.Should().Be(timers);
    }

    [Fact]
    public async Task One_budget_covers_the_library_read_and_the_retry_on_the_source_and_then_the_call_is_unavailable()
    {
        var node = NewNode(sourceTimeout: Budget);
        var libraryAnswer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.LibraryBackend.ReadOverride = ReadOutcome.Unavailable;
        node.LibraryBackend.AfterRead = () => libraryAnswer.Task;
        node.SourceBackend.AfterRead = () => new TaskCompletionSource().Task;
        ICache<Item> cache = node.Cache;

        var call = OnOwnThread(() => cache.Get("k", Ct));
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || call.IsCompleted);
        Clock.Advance(TimeSpan.FromSeconds(3));
        libraryAnswer.SetResult();
        await UntilAsync(() => node.SourceBackend.Reads == 1);
        Clock.Advance(TimeSpan.FromMilliseconds(1900));

        // The budget's own timer shows what is left: one budget for both clients, with 100 ms of it unused.
        Clock.HasTimerDueIn(TimeSpan.FromMilliseconds(100)).Should().BeTrue("the library and the source have used 4.9 s of the 5 s together");
        call.IsCompleted.Should().BeFalse();

        Clock.Advance(TimeSpan.FromMilliseconds(100));

        await AwaitThrowsAsync<CacheUnavailableException>(call);
        call.Exception!.InnerException!.InnerException.Should().BeAssignableTo<OperationCanceledException>("the budget's cancellation is the cause");
    }

    [Fact]
    public async Task On_the_source_path_a_sync_get_past_the_budget_fails_open_as_a_miss()
    {
        var node = NewNode(useLibrary: _ => false, sourceTimeout: Budget);
        node.SourceBackend.AfterRead = () => new TaskCompletionSource().Task;
        ICache<Item> cache = node.Cache;

        var call = OnOwnThread(() => cache.Get("k", Ct));
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || call.IsCompleted);
        Clock.Advance(Budget);

        (await AwaitAsync(call)).Should().BeNull();
        node.LibraryBackend.Reads.Should().Be(0);
    }

    [Fact]
    public async Task On_the_source_path_a_sync_get_or_add_past_the_budget_runs_the_generator_and_stores_nothing()
    {
        var node = NewNode(useLibrary: _ => false, sourceTimeout: Budget);
        node.SourceBackend.AfterRead = () => new TaskCompletionSource().Task;
        ICache<Item> cache = node.Cache;
        var runs = 0;
        Item? Make()
        {
            Interlocked.Increment(ref runs);
            return new Item("made");
        }

        var call = OnOwnThread(() => cache.GetOrAdd("k", Make, Ct));
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || call.IsCompleted);
        Clock.Advance(Budget);

        (await AwaitAsync(call)).Should().Be(new Item("made"));
        runs.Should().Be(1);
        node.SourceBackend.Writes.Should().Be(0);
        node.LibraryBackend.Writes.Should().Be(0);
    }

    [Fact]
    public async Task On_the_library_path_a_sync_get_or_add_past_the_budget_is_unavailable_and_runs_no_generator()
    {
        var node = NewNode(sourceTimeout: Budget);

        // Continuations run inline, so the late answer has run the load to its end when SetResult returns.
        var answer = new TaskCompletionSource();
        node.LibraryBackend.AfterRead = () => answer.Task;
        ICache<Item> cache = node.Cache;
        var runs = 0;
        Item? Make()
        {
            Interlocked.Increment(ref runs);
            return new Item("made");
        }

        var call = OnOwnThread(() => cache.GetOrAdd("k", Make, Ct));
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || call.IsCompleted);
        Clock.Advance(Budget);

        await AwaitThrowsAsync<CacheUnavailableException>(call);
        call.Exception!.InnerException!.InnerException.Should().BeAssignableTo<OperationCanceledException>();

        // The read answers late: the load it belonged to was cancelled, so nothing generates or writes for it.
        answer.SetResult();
        runs.Should().Be(0);
        node.LibraryBackend.Writes.Should().Be(0);
        node.SourceBackend.Reads.Should().Be(0);
    }

    [Fact]
    public async Task A_load_refused_by_a_spent_budget_counts_no_factory_run_and_counts_the_budget_exhausted()
    {
        using var meters = new MeterCollector(CacheName);
        var node = NewNode(sourceTimeout: Budget);

        // Continuations run inline, so the late answer has run the load to its end when SetResult returns.
        var answer = new TaskCompletionSource();
        node.LibraryBackend.AfterRead = () => answer.Task;
        ICache<Item> cache = node.Cache;

        var call = OnOwnThread(() => cache.GetOrAdd("k", () => new Item("made"), Ct));
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || call.IsCompleted);
        Clock.Advance(Budget);
        await AwaitThrowsAsync<CacheUnavailableException>(call);
        answer.SetResult();

        meters.Count("miss").Should().Be(1);
        meters.Count("factory_runs").Should().Be(0, "the load was refused the generator");
        meters.Count("sync_budget_exhausted").Should().Be(1);
        meters.Count("sync_budget_exhausted", "path", "library").Should().Be(1);
    }

    [Fact]
    public async Task A_load_whose_blocking_caller_gave_up_runs_no_generator_when_its_read_answers_late()
    {
        var node = NewNode(sourceTimeout: Budget);
        var answer = new TaskCompletionSource();
        node.LibraryBackend.AfterRead = () => answer.Task;
        ICache<Item> cache = node.Cache;
        using var cancel = new CancellationTokenSource();
        var runs = 0;
        Item? Make()
        {
            Interlocked.Increment(ref runs);
            return new Item("made");
        }

        var call = OnOwnThread(() => cache.GetOrAdd("k", Make, cancel.Token));
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || call.IsCompleted);
        await cancel.CancelAsync();
        await AwaitThrowsAsync<OperationCanceledException>(call);

        // The read ignores the token and answers a miss: nobody waits for the value, so nothing generates or writes.
        answer.SetResult();

        runs.Should().Be(0);
        node.LibraryBackend.Writes.Should().Be(0);
    }

    [Fact]
    public async Task The_time_the_generator_runs_is_not_taken_from_the_budget()
    {
        var node = NewNode(sourceTimeout: Budget);
        ICache<Item> cache = node.Cache;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();

        Item? Make()
        {
            entered.SetResult();
            release.Wait(Ct);
            return new Item("made");
        }

        var call = OnOwnThread(() => cache.GetOrAdd("k", Make, Ct));
        await SignalledAsync(entered.Task, call);
        Clock.Advance(Budget * 2);
        release.Set();

        (await AwaitAsync(call)).Should().Be(new Item("made"));
        node.LibraryBackend.Writes.Should().Be(1, "the fill still had its whole budget after the generator");
    }

    [Fact]
    public async Task A_fill_write_cut_by_the_budget_answers_with_the_value_and_is_settled_when_it_lands_late()
    {
        var node = NewNode(sourceTimeout: Budget, pendingWindow: TimeSpan.FromSeconds(30));
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.LibraryBackend.InFlight = token => answer.Task.WaitAsync(token);
        Bus.OnPublish = _ => Changes.Pulse();
        ICache<Item> cache = node.Cache;

        var call = OnOwnThread(() => cache.GetOrAdd("k", () => new Item("made"), Ct));
        await UntilAsync(() => node.LibraryBackend.Writes == 1 || call.IsCompleted);
        Clock.Advance(Budget);

        (await AwaitAsync(call)).Should().Be(new Item("made"));
        await UntilAsync(() => Bus.Published == 1);
        node.Cache.PendingKeyCount.Should().Be(1, "the write may still land, so no node-local copy is kept for the key");

        // The write lands after the caller was answered: the router evicts and publishes again after it.
        node.LibraryBackend.Land("k", new Item("made"));
        await node.Time.WaitForTimerAsync(TimeSpan.FromSeconds(30), Ct);
        Clock.Advance(TimeSpan.FromSeconds(30));
        await node.Core.DrainAsync().WaitAsync(Ct);

        Bus.Published.Should().Be(2);
        node.Cache.PendingKeyCount.Should().Be(0);
    }

    [Fact]
    public async Task A_sync_caller_that_joins_a_shared_load_is_not_failed_while_the_load_generates()
    {
        var node = NewNode(sourceTimeout: Budget);
        var readGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var generating = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var made = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.LibraryBackend.AfterRead = () => readGate.Task;
        ICache<Item> cache = node.Cache;
        var runs = 0;

        async Task<Item?> Factory(CancellationToken token)
        {
            Interlocked.Increment(ref runs);
            generating.TrySetResult();
            await made.Task;
            return new Item("made");
        }

        var leader = node.Cache.GetOrAddAsync("k", Factory, default, Ct).AsTask();
        await UntilAsync(() => node.LibraryBackend.Reads == 1);
        var waiter = OnOwnThread(() => cache.GetOrAdd("k", () => new Item("own"), Ct));
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || waiter.IsCompleted);
        readGate.SetResult();
        await SignalledAsync(generating.Task, waiter, leader);

        // The waiter's budget stops while the load generates, so its timer leaves the clock.
        await UntilAsync(() => !Clock.HasTimerDueIn(Budget) || waiter.IsCompleted);
        Clock.Advance(Budget * 2);
        made.SetResult();

        (await AwaitAsync(waiter)).Should().Be(new Item("made"));
        (await leader).Should().Be(new Item("made"));
        runs.Should().Be(1);
    }

    [Fact]
    public async Task A_sync_caller_cancelled_by_its_own_token_is_cancelled_and_not_failed_by_the_budget()
    {
        var node = NewNode(sourceTimeout: Budget);
        node.LibraryBackend.AfterRead = () => new TaskCompletionSource().Task;
        ICache<Item> cache = node.Cache;
        using var cancel = new CancellationTokenSource();

        var call = OnOwnThread(() => cache.Get("k", cancel.Token));
        await UntilAsync(() => Clock.HasTimerDueIn(Budget) || call.IsCompleted);
        await cancel.CancelAsync();

        await AwaitThrowsAsync<OperationCanceledException>(call);
    }

    [Fact]
    public async Task An_async_caller_is_not_bounded_by_the_sync_budget()
    {
        var node = NewNode(sourceTimeout: Budget);
        node.LibraryBackend.AfterRead = () => new TaskCompletionSource().Task;
        ICache<Item> cache = node.Cache;
        var timers = Clock.TimerCount;

        var pending = cache.GetAsync("k", Ct);
        await UntilAsync(() => node.LibraryBackend.Reads == 1);
        Clock.Advance(Budget * 2);

        pending.IsCompleted.Should().BeFalse();
        Clock.TimerCount.Should().Be(timers);
    }
}
