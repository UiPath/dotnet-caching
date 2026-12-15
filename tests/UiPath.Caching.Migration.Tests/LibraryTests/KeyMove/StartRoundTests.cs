using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class StartRoundTests
{
    private static readonly TimeSpan Reuse = InventoryMoverStatus.ReuseFor;

    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);

    [Fact]
    public void A_count_past_its_own_window_is_held_while_the_next_count_begun_after_it_runs()
    {
        var member = Finished(began: 0, took: 10);
        var next = Running(began: 11);
        _time.Advance(Reuse * 3);

        StartRound.Holds(member, next, nextHeld: false, _time).Should().BeTrue();
    }

    [Fact]
    public void Once_the_round_ended_more_than_the_window_ago_nothing_is_held()
    {
        var member = Finished(began: 0, took: 10);
        var next = Finished(began: 11, took: 50);
        _time.Advance(TimeSpan.FromSeconds(61) + Reuse - TimeSpan.FromTicks(1));
        StartRound.Holds(member, next, nextHeld: false, _time).Should().BeTrue("the next count is fresh");

        _time.Advance(TimeSpan.FromTicks(1));

        StartRound.Holds(member, next, nextHeld: false, _time).Should().BeFalse("the round's latest end is a window old");
        StartRound.Holds(member, next, nextHeld: true, _time).Should().BeTrue("a later count still carries the round on");
    }

    [Fact]
    public void A_next_count_begun_a_window_after_the_end_or_before_it_holds_nothing()
    {
        var member = Finished(began: 100, took: 10);

        StartRound.Holds(member, RunningAt(At(110) + Ticks(Reuse)), nextHeld: false, _time).Should().BeFalse("a count restarted after the member aged out starts a new round");
        StartRound.Holds(member, Running(began: 105), nextHeld: false, _time).Should().BeFalse("a count begun before the member ended does not follow it");
        StartRound.Holds(member, Running(began: 110), nextHeld: false, _time).Should().BeTrue();
    }

    [Fact]
    public void An_instance_chain_holds_the_standard_and_set_counts_while_its_gate_scans_run()
    {
        var standard = Finished(began: 0, took: 90);
        var sets = Finished(began: 91, took: 44);
        var scans = Running(began: 136);
        var straightToScans = Running(began: 91);
        _time.Advance(TimeSpan.FromSeconds(400));

        StartRound.Chain(standard, sets, hasSets: true, scans, _time).Should().Be((true, true));
        StartRound.Chain(standard, null, hasSets: false, straightToScans, _time).Should().Be((true, false), "without set caches the scans follow the standard count");
        StartRound.Chain(standard, sets, hasSets: true, null, _time).Should().Be((false, false), "with nothing after the set count the round is stale");
        StartRound.Chain(standard, null, hasSets: true, straightToScans, _time).Should().Be((false, false), "a set count not yet begun carries nothing");
    }

    [Fact]
    public void A_running_member_or_a_missing_next_count_holds_nothing()
    {
        StartRound.Holds(Running(began: 0), Running(began: 1), nextHeld: false, _time).Should().BeFalse();
        StartRound.Holds(Finished(began: 0, took: 1), null, nextHeld: true, _time).Should().BeFalse();
        StartRound.Holds(null, Running(began: 1), nextHeld: false, _time).Should().BeFalse();
    }

    [Fact]
    public void A_chain_whose_scans_changed_servers_after_a_count_began_holds_nothing()
    {
        var standard = Finished(began: 0, took: 90);
        var sets = Finished(began: 91, took: 44);
        var scans = Running(began: 136);
        var (beforeRound, duringSets, duringStandard) = (At(-1), At(95), At(50));
        _time.Advance(TimeSpan.FromSeconds(400));

        StartRound.Chain(standard, sets, hasSets: true, scans with { Changed = beforeRound }, _time).Should().Be((true, true), "the change came before the round");
        StartRound.Chain(standard, sets, hasSets: true, scans with { Changed = duringSets }, _time).Should().Be((false, false), "the set count began before the change");
        StartRound.Chain(standard, null, hasSets: false, Running(began: 91) with { Changed = duringStandard }, _time).Should().Be((false, false), "the standard count began before the change");
    }

    [Theory]
    [InlineData(40, 100)]
    [InlineData(100, 40)]
    public void Two_side_scans_that_ran_together_hold_the_one_that_ended_first_while_the_other_is_fresh(int srcTakes, int dstTakes)
    {
        var src = Finished(began: 0, took: srcTakes);
        var dst = Finished(began: 0, took: dstTakes);
        var later = Math.Max(srcTakes, dstTakes);
        var earlierHeld = (srcTakes < dstTakes, dstTakes < srcTakes);
        _time.Advance(TimeSpan.FromSeconds(later) + Reuse - TimeSpan.FromTicks(1));
        StartRound.Pair(src, dst, _time).Should().Be(earlierHeld);

        _time.Advance(TimeSpan.FromTicks(1));

        StartRound.Pair(src, dst, _time).Should().Be((false, false), "the pair is fresh for the window from its later end");
    }

    [Fact]
    public void A_side_scan_is_held_while_the_other_side_begun_within_the_window_of_its_end_runs()
    {
        var src = Finished(began: 0, took: 40);
        var dst = Running(began: 69);
        var late = RunningAt(At(40) + Ticks(Reuse));
        _time.Advance(TimeSpan.FromSeconds(400));

        StartRound.Pair(src, dst, _time).Should().Be((true, false));
        StartRound.Pair(src, late, _time).Should().Be((false, false), "a scan begun a window after the end does not carry it");
        StartRound.Pair(src, dst with { Changed = dst.Began }, _time).Should().Be((false, false), "a change after the held side began voids it");
        StartRound.Pair(src with { Changed = src.Began }, dst, _time).Should().Be((true, false), "a change before the held side began does not");
        StartRound.Pair(src, null, _time).Should().Be((false, false));
    }

    private static ScanSpan RunningAt(long began) => new(began, null);

    private long Ticks(TimeSpan span) => (long)(span.TotalSeconds * _time.TimestampFrequency);

    private long At(int seconds) => _time.GetTimestamp() + (seconds * _time.TimestampFrequency);

    private ScanSpan Finished(int began, int took) => new(At(began), At(began + took));

    private ScanSpan Running(int began) => new(At(began), null);
}
