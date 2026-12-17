using AwesomeAssertions.Execution;

namespace UiPath.Caching.Migration.Tests;

/// <summary>A node that starts with the bypass flag on: the flag keeps the library off for the groups that have not cut over, never for a group that has.</summary>
public sealed class CutoverStartUnderBypassTests : RouterTestBase
{
    private static readonly TimeSpan StartRetry = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan SlowPoll = TimeSpan.FromSeconds(10);

    private readonly FakeCutoverStore _store = new();
    private readonly FakeMigrationCache _library = new() { Read = (_, _) => Task.FromResult<object?>(new Item("library")) };
    private readonly FakeBackend _sourceG;
    private readonly FakeBackend _sourceH;
    private bool _cutOver;
    private bool _failStarts;
    private int _factoryCalls;
    private RoutedCache<Item>? _cacheH;

    public CutoverStartUnderBypassTests()
    {
        _sourceG = new FakeBackend(Store, Clock) { Changes = Changes };
        _sourceH = new FakeBackend(Store, Clock) { Changes = Changes };
    }

    [Fact]
    public async Task A_group_that_has_cut_over_is_answered_by_the_library_when_the_node_starts_with_the_bypass_flag_on()
    {
        var node = NewTwoGroupNode(TestFlag.On, group => group == "g");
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
        var node = NewTwoGroupNode(TestFlag.On, group => group == "g");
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
    public async Task A_cutover_that_applies_while_the_flag_is_on_starts_the_library_within_the_start_retry()
    {
        var node = NewTwoGroupNode(TestFlag.On, group => group == "g" && _cutOver);
        await Settled(node);
        await node.Time.WaitForDelayAsync(StartRetry, Ct);
        _factoryCalls.Should().Be(0, "no group has cut over");

        _cutOver = true;
        node.EvaluateCutovers();
        Clock.Advance(StartRetry);
        await node.Core.LibraryStartedOnce.WaitAsync(TimeSpan.FromSeconds(3), Ct);

        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(new Item("library"));
        _sourceG.Reads.Should().Be(0);
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
    }

    [Fact]
    public async Task The_bypass_flag_keeps_the_library_off_while_no_group_has_cut_over()
    {
        var node = NewTwoGroupNode(TestFlag.On, _ => false);
        await Settled(node);

        for (var step = 0; step < 5; step++)
        {
            await node.Time.WaitForDelayAsync(StartRetry, Ct);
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
        var node = NewTwoGroupNode(flag.ReadAsync, group => group == "g");
        await Settled(node);
        _factoryCalls.Should().Be(1, "the flag is off at the start");

        flag.Value = true;
        await PollFlagAsync(node);
        await UntilAsync(() => node.Router.Mode == RouterMode.BypassLibrary);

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
        var node = NewTwoGroupNode(flag.ReadAsync, group => group == "g");
        await Settled(node);
        flag.Value = true;
        await PollFlagAsync(node);
        await UntilAsync(() => node.Router.Mode == RouterMode.BypassLibrary);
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
        var node = NewTwoGroupNode(TestFlag.On, group => group == "g" && _cutOver, flagInterval: SlowPoll);
        await Settled(node);

        // The first failure keeps the first delay, each one after it doubles it: 1 s, 2 s, then 4 s.
        foreach (var delay in (TimeSpan[])[StartRetry, TimeSpan.FromSeconds(2)])
        {
            await node.Time.WaitForDelayAsync(delay, Ct);
            Clock.Advance(delay);
        }

        var backedOff = TimeSpan.FromSeconds(4);
        await node.Time.WaitForDelayAsync(backedOff, Ct);
        _factoryCalls.Should().Be(3);

        _cutOver = false;
        node.EvaluateCutovers();
        Clock.Advance(backedOff);
        await node.Time.WaitForTimerAsync(delay => delay == StartRetry || delay == backedOff, Ct);

        _failStarts = false;
        _cutOver = true;
        node.EvaluateCutovers();
        Clock.Advance(StartRetry);

        await node.Core.LibraryStartedOnce.WaitAsync(TimeSpan.FromSeconds(3), Ct);
        _factoryCalls.Should().Be(4);
    }

    [Fact]
    public async Task A_start_failure_from_before_a_withdrawn_cutover_is_not_reported_when_the_cutover_applies_again()
    {
        _cutOver = true;
        _failStarts = true;
        var node = NewTwoGroupNode(TestFlag.On, group => group == "g" && _cutOver, flagInterval: SlowPoll);
        await Settled(node);
        node.Core.LastStartFailure.Should().NotBeNull("the start failed while the cutover applied");

        _cutOver = false;
        node.EvaluateCutovers();
        node.Core.LastStartFailure.Should().BeNull("no start is tried while the flag keeps the library off");
        await node.Time.WaitForDelayAsync(StartRetry, Ct);
        Clock.Advance(StartRetry);
        await node.Time.WaitForDelayAsync(StartRetry, Ct);

        _cutOver = true;
        node.EvaluateCutovers();

        node.Core.LastStartFailure.Should().BeNull("no start has been tried since the cutover applied again");
        _factoryCalls.Should().Be(1);
    }

    private static async Task Settled(TestNode node)
    {
        node.EvaluateCutovers();
        (await node.Core.Cutovers!.RefreshAsync(Ct)).Should().BeTrue();
    }

    // The coordinator's poll and the flag's poll get due times of their own, so a wait for a start retry cannot match their timers.
    private TestNode NewTwoGroupNode(Func<CancellationToken, ValueTask<bool>> bypass, Func<string, bool> cutoverWhen, TimeSpan? flagInterval = null)
    {
        var node = Own(TestNode.Create(Bus, Clock, Store, CacheName, useLibrary: _ => true, bypass: bypass, bypassInterval: flagInterval, cutoverWhen: cutoverWhen, cutoverStore: _store, lazyLibraryAsync: _ => StartLibrary(), buildCache: BuildCaches, cutoverPollInterval: TimeSpan.FromMilliseconds(700)));
        node.Router.ModeChanged += (_, _) => Changes.Pulse();
        return node;
    }

    private Task<LibraryParts> StartLibrary()
    {
        Interlocked.Increment(ref _factoryCalls);
        return _failStarts ? Task.FromException<LibraryParts>(new InvalidOperationException("no library")) : Task.FromResult(Parts(_library));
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
