using AwesomeAssertions.Execution;

namespace UiPath.Caching.Migration.Tests;

/// <summary>A node that starts with the bypass flag on: the flag keeps the library off for the groups that have not cut over, never for a group that has.</summary>
public sealed class CutoverStartUnderBypassTests : RouterTestBase
{
    private static readonly TimeSpan StartRetry = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan BackedOff = TimeSpan.FromSeconds(4);
    private static readonly TimeSpan SlowPoll = TimeSpan.FromSeconds(10);

    private readonly FakeCutoverStore _store = new();
    private readonly FakeMigrationCache _library = new() { Read = (_, _) => Task.FromResult<object?>(new Item("library")) };
    private readonly FakeBackend _sourceG;
    private readonly FakeBackend _sourceH;
    private bool _cutOver;
    private bool _failStarts;
    private int _factoryCalls;
    private TaskCompletionSource<LibraryParts>? _holdStarts;
    private TaskCompletionSource? _factoryEntered;
    private RoutedCache<Item>? _cacheH;

    public CutoverStartUnderBypassTests()
    {
        _sourceG = new FakeBackend(Store, Clock) { Changes = Changes };
        _sourceH = new FakeBackend(Store, Clock) { Changes = Changes };
    }

    [Fact]
    public async Task A_group_that_has_cut_over_is_answered_by_the_library_when_the_node_starts_with_the_bypass_flag_on()
    {
        var node = await StartNodeAsync(TestFlag.On, group => group == "g");
        await Settled(node);

        using (node.Core.Admit(node.Core.CutoverFor("g")!, "g", out var route))
        {
            route.Path.Should().Be(RoutePath.Library);
            route.Reason.Should().Be(Route.CutOver);
            route.Tier.Should().BeFalse("the shared tier stays closed in bypass");
        }

        var read = await node.Cache.TryGetAsync("k", Ct);
        var readKeys = _library.Keys.Count;
        var write = await node.Cache.SetAsync("k", new Item("v"), default, Ct);

        using var all = new AssertionScope();
        read.Should().Be(new Item("library"));
        write.Should().Be(WriteOutcome.Committed);
        readKeys.Should().BeGreaterThan(0, "the read reached the library client");
        _library.Keys.Count.Should().BeGreaterThan(readKeys, "the write reached the library client");
        (_sourceG.Reads, _sourceG.Writes).Should().Be((0, 0));
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary, "the flag still decides the mode for every group");
        node.Router.ModeReason.Should().Be(RouterModeReason.Flag);
    }

    [Fact]
    public async Task A_group_that_has_not_cut_over_stays_on_the_source_with_the_shared_tier_closed_when_another_group_has_cut_over_under_the_flag()
    {
        var node = await StartNodeAsync(TestFlag.On, group => group == "g");
        await Settled(node);

        using (node.Core.Admit(node.Core.CutoverFor("h")!, "h", out var route))
        {
            route.Path.Should().Be(RoutePath.Source);
            route.Reason.Should().Be(Route.Bypassed, "the library runs for the group that has cut over, so it is the flag that sends this call to the source");
            route.Bypass.Should().BeTrue();
            route.Tier.Should().BeFalse("the shared tier stays closed for a group that is bypassed");
        }

        var read = await _cacheH!.TryGetAsync("k", Ct);
        await _cacheH.SetAsync("k", new Item("v"), default, Ct);

        read.Should().BeNull("the source holds no such key");
        (_sourceH.Reads, _sourceH.Writes).Should().Be((1, 1));
        _library.Keys.Should().BeEmpty("a group that has not cut over never reaches the library under the flag");
    }

    [Fact]
    public async Task A_cutover_that_applies_while_the_flag_is_on_starts_the_library_at_once()
    {
        var node = await StartNodeAsync(TestFlag.On, group => group == "g" && _cutOver);
        await Settled(node);
        _factoryCalls.Should().Be(0, "no group has cut over");

        _cutOver = true;
        node.EvaluateCutovers();
        await LibraryStartedAsync(node);

        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(new Item("library"));
        _sourceG.Reads.Should().Be(0);
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
    }

    [Fact]
    public async Task A_cutover_that_applies_while_source_calls_still_run_starts_the_library_at_once()
    {
        var node = await StartNodeAsync(TestFlag.On, group => group == "g" && _cutOver);
        await Settled(node);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _sourceG.AfterRead = () => release.Task;
        var inFlight = node.Cache.TryGetAsync("k", Ct).AsTask();
        await UntilAsync(() => _sourceG.Reads == 1);

        _cutOver = true;
        node.EvaluateCutovers();

        var cutover = node.Core.CutoverFor("g")!;
        (cutover.Applied, cutover.Acked).Should().Be((true, false), "the acknowledgement waits for the call on the source, so the coordinator's change event has not fired");
        try
        {
            await LibraryStartedAsync(node);
        }
        finally
        {
            release.SetResult();
            await BoundedAsync(inFlight, "the held source read to end");
        }
    }

    [Fact]
    public async Task A_cutover_that_applies_once_the_router_began_to_stop_starts_no_library()
    {
        var node = await StartNodeAsync(TestFlag.On, group => group == "g" && _cutOver);
        await Settled(node);
        await ArmedAsync(node, StartRetry);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _sourceG.AfterRead = () => release.Task;
        var inFlight = node.Cache.TryGetAsync("k", Ct).AsTask();
        await UntilAsync(() => _sourceG.Reads == 1);

        // The stop waits for the held source call, so the background work, and with it the start loop, is not cancelled yet.
        var stop = node.StartStop(Ct);
        await UntilAsync(() => node.Core.IsStopped);
        try
        {
            _cutOver = true;
            node.EvaluateCutovers();
            node.Core.CutoverFor("g")!.Applied.Should().BeTrue("the change wakes the start loop");
        }
        finally
        {
            release.SetResult();
            await BoundedAsync(inFlight, "the held source read to end");
        }

        // The stop ends only once the start loop has ended, so a start the loop made is counted by now.
        await BoundedAsync(stop, "the router to stop");
        _factoryCalls.Should().Be(0, "a router that began to stop starts no library");
        node.Core.LibraryStarted.Should().BeFalse();
    }

    [Fact]
    public async Task The_bypass_flag_keeps_the_library_off_while_no_group_has_cut_over()
    {
        var node = await StartNodeAsync(TestFlag.On, _ => false);
        await Settled(node);

        for (var step = 0; step < 5; step++)
        {
            await ArmedAsync(node, StartRetry);
            Clock.Advance(StartRetry);
        }

        _factoryCalls.Should().Be(0);
        node.Core.LibraryStarted.Should().BeFalse();
        (await node.Cache.TryGetAsync("k", Ct)).Should().BeNull();
        _sourceG.Reads.Should().Be(1);
        _library.Keys.Should().BeEmpty();
    }

    [Fact]
    public async Task A_group_that_has_cut_over_keeps_the_library_when_the_flag_turns_on_after_the_library_started()
    {
        var flag = new TestFlag();
        var node = await StartNodeAsync(flag.ReadAsync, group => group == "g");
        await Settled(node);
        _factoryCalls.Should().Be(1, "the flag is off at the start");

        await TurnFlagOnAsync(node, flag);

        var read = await node.Cache.TryGetAsync("k", Ct);
        var readKeys = _library.Keys.Count;
        var write = await node.Cache.SetAsync("k", new Item("v"), default, Ct);

        read.Should().Be(new Item("library"));
        write.Should().Be(WriteOutcome.Committed);
        _library.Keys.Count.Should().BeGreaterThan(readKeys);
        (_sourceG.Reads, _sourceG.Writes).Should().Be((0, 0));
        (await _cacheH!.TryGetAsync("k", Ct)).Should().BeNull();
        _sourceH.Reads.Should().Be(1, "a group that has not cut over is on the source under the flag");
    }

    [Fact]
    public async Task A_write_of_a_group_that_has_cut_over_under_the_flag_invalidates_a_second_node()
    {
        var flag = new TestFlag();
        var node = await StartNodeAsync(flag.ReadAsync, group => group == "g");
        await Settled(node);
        await TurnFlagOnAsync(node, flag);
        var peer = NewNode(cacheName: CacheName + "g");
        Store["k"] = new Item("old");
        (await peer.Cache.TryGetAsync("k", Ct)).Should().Be(new Item("old"));
        peer.IsLocal("k").Should().BeTrue();

        await node.Cache.SetAsync("k", new Item("new"), default, Ct);

        await UntilAsync(() => !peer.IsLocal("k"));
    }

    [Fact]
    public async Task The_start_retry_is_the_first_one_again_after_failed_starts_and_a_withdrawn_cutover_under_the_flag()
    {
        _cutOver = true;
        _failStarts = true;
        var node = await StartNodeAsync(TestFlag.On, group => group == "g" && _cutOver, flagInterval: SlowPoll);
        await Settled(node);
        await BackOffAsync(node);

        // The withdrawal wakes the loop. The last start failed less than the first delay ago, so the loop waits that delay out, not the backed-off one. The clock does not move.
        _cutOver = false;
        node.EvaluateCutovers();
        await ArmedAsync(node, StartRetry);
        _factoryCalls.Should().Be(3);

        // The cutover applies again while starts still fail: no attempt at once, and one as soon as the first delay has passed.
        var applied = NextFactoryCall();
        _cutOver = true;
        node.EvaluateCutovers();
        await Assert.ThrowsAsync<TimeoutException>(() => applied.WaitAsync(TimeSpan.FromMilliseconds(300), Ct));
        Clock.Advance(StartRetry);
        await BoundedAsync(applied, "the attempt of the new cutover, one first delay after the last failed start");
        await ArmedAsync(node, StartRetry);
        _factoryCalls.Should().Be(4);

        // The schedule began again: the next attempt waits the first delay, and none comes before it ends.
        var retried = NextFactoryCall();
        await Assert.ThrowsAsync<TimeoutException>(() => retried.WaitAsync(TimeSpan.FromMilliseconds(300), Ct));
        _factoryCalls.Should().Be(4, "the loop waits for the first delay, not for none");

        _failStarts = false;
        Clock.Advance(StartRetry);

        await LibraryStartedAsync(node);
        _factoryCalls.Should().Be(5);
    }

    [Fact]
    public async Task A_cutover_withdrawn_and_applied_again_during_a_backed_off_retry_starts_the_library_after_the_first_delay_and_not_the_backed_off_one()
    {
        _cutOver = true;
        _failStarts = true;
        var node = await StartNodeAsync(TestFlag.On, group => group == "g" && _cutOver, flagInterval: SlowPoll);
        await Settled(node);
        await BackOffAsync(node);

        _cutOver = false;
        node.EvaluateCutovers();
        _failStarts = false;
        _cutOver = true;
        node.EvaluateCutovers();

        // The backed-off timer has 4 s to go. The loop is woken and waits out the first delay since the last failed start; the clock moves once that wait is armed.
        await ArmedAsync(node, StartRetry);
        Clock.Advance(StartRetry);
        await LibraryStartedAsync(node);
        _factoryCalls.Should().Be(4);
    }

    [Fact]
    public async Task A_change_of_the_applied_cutovers_right_after_a_failed_start_does_not_skip_the_first_delay()
    {
        _cutOver = true;
        _failStarts = true;
        var node = await StartNodeAsync(TestFlag.On, group => group == "g" && _cutOver, flagInterval: SlowPoll);
        await Settled(node);
        await FailTwiceAsync(node);

        // Withdrawn and applied again at once: the loop is woken, but the last start failed less than the first delay ago.
        var retried = NextFactoryCall();
        _cutOver = false;
        node.EvaluateCutovers();
        _cutOver = true;
        node.EvaluateCutovers();
        await ArmedAsync(node, StartRetry);
        await Assert.ThrowsAsync<TimeoutException>(() => retried.WaitAsync(TimeSpan.FromMilliseconds(300), Ct));
        _factoryCalls.Should().Be(2, "two starts are never closer than the first delay");

        _failStarts = false;
        Clock.Advance(StartRetry);
        await LibraryStartedAsync(node);
        _factoryCalls.Should().Be(3);
    }

    [Fact]
    public async Task A_start_failure_from_before_a_withdrawn_cutover_is_not_reported_when_the_cutover_applies_again()
    {
        _cutOver = true;
        _failStarts = true;
        var node = await StartNodeAsync(TestFlag.On, group => group == "g" && _cutOver, flagInterval: SlowPoll);
        await Settled(node);
        node.Core.LastStartFailure.Should().NotBeNull("the start failed while the cutover applied");
        await FailTwiceAsync(node);

        _failStarts = false;
        _holdStarts = new TaskCompletionSource<LibraryParts>(TaskCreationOptions.RunContinuationsAsynchronously);
        _cutOver = false;
        node.EvaluateCutovers();
        node.Core.LastStartFailure.Should().BeNull("no start is tried while the flag keeps the library off");
        _cutOver = true;
        node.EvaluateCutovers();

        // Nothing but the change itself dropped the old failure. The attempt that is held begins one first delay after the failed one.
        node.Core.LastStartFailure.Should().BeNull("no start has failed since the cutover applied again");
        await ArmedAsync(node, StartRetry);
        Clock.Advance(StartRetry);
        await UntilAsync(() => _factoryCalls == 3);
        var waiting = node.Router.WaitUntilStartedAsync(Ct);
        await ArmedAsync(node, RouterCore.StartWaitBound);
        Clock.Advance(RouterCore.StartWaitBound);
        await ArmedAsync(node, RouterCore.StartWaitBound);
        waiting.IsCompleted.Should().BeFalse("the held attempt has not failed, and the old failure is not reported");

        _holdStarts.SetResult(Parts(_library));
        await BoundedAsync(waiting, "the wait for the start to end once the held attempt succeeds");
    }

    [Fact]
    public async Task A_change_of_the_applied_cutovers_does_not_shorten_the_backoff_while_the_flag_is_off()
    {
        _failStarts = true;
        var node = await StartNodeAsync(TestFlag.Off, group => group == "g" && _cutOver, flagInterval: SlowPoll);
        await Settled(node);
        await BackOffAsync(node);
        var entered = NextFactoryCall();

        foreach (var applied in (bool[])[true, false, true])
        {
            _cutOver = applied;
            node.EvaluateCutovers();
        }

        await Assert.ThrowsAsync<TimeoutException>(() => entered.WaitAsync(TimeSpan.FromMilliseconds(300), Ct));
        Clock.Advance(BackedOff - StartRetry);
        await Assert.ThrowsAsync<TimeoutException>(() => entered.WaitAsync(TimeSpan.FromMilliseconds(300), Ct));
        _factoryCalls.Should().Be(3, "the loop still waits for the delay it had backed off to");

        Clock.Advance(StartRetry);
        await BoundedAsync(entered, "the fourth attempt at the end of the backed-off delay");
        _factoryCalls.Should().Be(4);
    }

    private static async Task Settled(TestNode node)
    {
        node.EvaluateCutovers();
        (await BoundedAsync(node.Core.Cutovers!.RefreshAsync(Ct), "the first read of the switch state")).Should().BeTrue();
    }

    private static Task ArmedAsync(TestNode node, TimeSpan due) =>
        BoundedAsync(node.Time.WaitForDelayAsync(due, Ct), $"a {due.TotalSeconds:0.#} s timer to be armed");

    private static Task LibraryStartedAsync(TestNode node) =>
        BoundedAsync(node.Core.LibraryStartedOnce, "the library to start, with the clock not moved");

    private async Task TurnFlagOnAsync(TestNode node, TestFlag flag)
    {
        flag.Value = true;

        // The poll's timer is armed after its first read, so the clock moves only once it is.
        await BoundedAsync(node.Time.WaitForTimerAsync(TestNode.FlagInterval, Ct), "the flag poll to be armed");
        await BoundedAsync(PollFlagAsync(node), "the flag poll to see the change");
        await UntilAsync(() => node.Router.Mode == RouterMode.BypassLibrary);
    }

    // The first failure keeps the first delay and each one after it doubles it: 1 s, 2 s, then 4 s.
    private async Task BackOffAsync(TestNode node)
    {
        foreach (var delay in (TimeSpan[])[StartRetry, TimeSpan.FromSeconds(2)])
        {
            await ArmedAsync(node, delay);
            Clock.Advance(delay);
        }

        await ArmedAsync(node, BackedOff);
        _factoryCalls.Should().Be(3);
    }

    // After the second failed start the loop's own timer is 2 s, so the 1 s wait it arms after a change is told apart from it.
    private async Task FailTwiceAsync(TestNode node)
    {
        await ArmedAsync(node, StartRetry);
        Clock.Advance(StartRetry);
        await ArmedAsync(node, TimeSpan.FromSeconds(2));
        _factoryCalls.Should().Be(2);
    }

    private Task NextFactoryCall()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref _factoryEntered, entered);
        return entered.Task;
    }

    // The node starts on a thread of its own: its creation waits on the test clock, so a start that never ends fails the test with a message instead of holding it.
    private async Task<TestNode> StartNodeAsync(Func<CancellationToken, ValueTask<bool>> bypass, Func<string, bool> cutoverWhen, TimeSpan? flagInterval = null)
    {
        // The coordinator's poll and the flag's poll get due times of their own, so a wait for a start retry cannot match their timers.
        var creating = Task.Run(() => TestNode.Create(Bus, Clock, Store, CacheName, useLibrary: _ => true, bypass: bypass, bypassInterval: flagInterval, cutoverWhen: cutoverWhen, cutoverStore: _store, lazyLibraryAsync: _ => StartLibrary(), buildCache: BuildCaches, cutoverPollInterval: TimeSpan.FromMilliseconds(700)), Ct);
        var node = Own(await BoundedAsync(creating, "the node to start"));
        node.Router.ModeChanged += (_, _) => Changes.Pulse();
        return node;
    }

    private Task<LibraryParts> StartLibrary()
    {
        Interlocked.Increment(ref _factoryCalls);
        Changes.Pulse();
        Volatile.Read(ref _factoryEntered)?.TrySetResult();
        if (_failStarts)
        {
            return Task.FromException<LibraryParts>(new InvalidOperationException("no library"));
        }

        return _holdStarts?.Task ?? Task.FromResult(Parts(_library));
    }

    // Group g is the node's cache; group h is a second cache of the same router that has its own source.
    private RoutedCache<Item> BuildCaches(RouterCore core)
    {
        _cacheH = NewCache(core, "h", _sourceH);
        return NewCache(core, "g", _sourceG);
    }

    private RoutedCache<Item> NewCache(RouterCore core, string group, FakeBackend source) =>
        new(core, new RouterCacheRegistration<Item> { Name = CacheName + group, Group = group, Source = source, RedisKey = key => key, LocalCap = TimeSpan.FromMinutes(1) });
}
