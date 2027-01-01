using System.Text.RegularExpressions;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A node list that has not stayed the same long enough says how long it has, over the window it needs, so an operator need not guess the window.
public sealed class NodeListReasonTests
{
    private static readonly NodeAdvert[] Fleet = [PlannerKit.Advert("n1")];

    [Theory]
    [InlineData(120, null, 0, null, "view_changed:stable=0s/240s")]
    [InlineData(120, null, 37, "src", "view_changed:src:stable=37s/240s")]
    [InlineData(120, null, 239.9, "dst", "view_changed:dst:stable=239s/240s")]
    [InlineData(6, null, 11, null, "view_changed:stable=11s/12s")]
    [InlineData(120, 5.0, 4, null, "view_changed:stable=4s/5s")]
    [InlineData(120, 0.5, 0.25, null, "view_changed:stable=0s/1s")]
    [InlineData(120, null, -3, null, "view_changed:stable=0s/240s")]
    [InlineData(120, null, 240, "src", null)]
    [InlineData(120, 5.0, 5, null, null)]
    public void The_reason_shows_the_stable_time_over_the_window_and_the_side_of_a_side_view(double freshSeconds, double? windowSeconds, double stableSeconds, string? side, string? expected)
    {
        var options = new StageDriverOptions
        {
            AdvertFresh = TimeSpan.FromSeconds(freshSeconds),
            NodeListStableWindow = windowSeconds is { } window ? TimeSpan.FromSeconds(window) : null,
        };

        StartGates.NodeListReason(Fleet, TimeSpan.FromSeconds(stableSeconds), options, side).Should().Be(expected);
    }

    [Theory]
    [InlineData("start.node_list:view_changed:src:stable=37s/240s", "start.node_list:view_changed:src")]
    [InlineData("instance.drain_readiness:dst:view_changed:stable=0s/12s", "instance.drain_readiness:dst:view_changed")]
    [InlineData("close.node_readiness:view_changed:stable=3s/12s", "close.node_readiness:view_changed")]
    [InlineData("start.allowed_key:src:cache_pattern:view_changed:stable=1s/2s", "start.allowed_key:src:cache_pattern:view_changed:stable=1s/2s")]
    [InlineData("start.allowed_key:src:start.node_list:view_changed:stable=1s/2s", "start.allowed_key:src:start.node_list:view_changed:stable=1s/2s")]
    [InlineData("start.node_list:stale:n2", "start.node_list:stale:n2")]
    [InlineData("start.allowed_key:src:cache_pattern:orders:stable=1s/2s", "start.allowed_key:src:cache_pattern:orders:stable=1s/2s")]
    [InlineData("start.allowed_key:dst:cache_pattern:k:stable=1s/2s,start.node_list:view_changed:dst:stable=1s/12s", "start.allowed_key:dst:cache_pattern:k:stable=1s/2s,start.node_list:view_changed:dst")]
    [InlineData("start.standard_empty:standard_keys:7/10,start.node_list:view_changed:stable=1s/12s", "start.standard_empty:standard_keys:7/10,start.node_list:view_changed")]
    [InlineData("start.node_list:view_changed:src:stable=1s/12s,start.node_list:view_changed:dst:stable=2s/12s", "start.node_list:view_changed:src,start.node_list:view_changed:dst")]
    public void The_elapsed_time_is_left_out_of_what_a_wait_is_known_by(string detail, string expected) =>
        StartGates.WithoutTiming(detail).Should().Be(expected);

    // A time limit runs on real time, so a process that stalls in a match would fail the step of the leader.
    [Fact]
    public void The_match_of_a_timed_reason_has_no_time_limit() =>
        StartGates.StableTiming.MatchTimeout.Should().Be(Regex.InfiniteMatchTimeout);

    [Theory]
    [InlineData("start.node_list:view_changed:stable=1s/12s", true)]
    [InlineData("start.node_list:view_changed:src:stable=1s/12s", true)]
    [InlineData("start.node_list:view_changed", false)]
    [InlineData("start.allowed_key:src:view_changed:stable=1s/2s", false)]
    [InlineData("start.allowed_key:src:key:stable=1s/2s", false)]
    public void Only_a_view_changed_reason_with_its_time_is_timed(string detail, bool timed) =>
        StartGates.IsTimed(detail).Should().Be(timed);

    [Theory]
    [InlineData(KeyMoveStates.Done, true, true)]
    [InlineData(KeyMoveStates.Done, false, false)]
    [InlineData(KeyMoveStates.Off, true, false)]
    [InlineData(KeyMoveStates.Copied, true, false)]
    public void Only_a_durable_done_state_reads_no_side_views(string stage, bool durable, bool none) =>
        StageDriver.ReadsNoSideViews(PlannerKit.State(stage, durable: durable)).Should().Be(none, "an interrupted close, a done state that is not durable, runs its gate again");

    [Theory]
    [InlineData("src", "differs_from_dst", "view_changed:src:differs_from_dst")]
    [InlineData(null, "differs_from_dst", "view_changed:differs_from_dst")]
    [InlineData("dst", "changed_since_read", "view_changed:dst:changed_since_read")]
    public void A_view_that_holds_other_nodes_than_the_one_it_is_judged_against_says_so_and_not_that_it_keeps_changing(string? side, string differs, string expected)
    {
        var options = new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) };

        StartGates.NodeListReason(Fleet, TimeSpan.Zero, options, side, differs).Should().Be(expected);
        StartGates.NodeListReason(Fleet, TimeSpan.FromDays(1), options, side, differs).Should().Be(expected, "the time it was stable does not count");
    }

    [Fact]
    public void A_list_that_is_empty_or_stale_names_that_before_the_stable_time()
    {
        var options = new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) };

        StartGates.NodeListReason([], TimeSpan.Zero, options, "src").Should().Be("no_fresh_advert");
        StartGates.NodeListReason([PlannerKit.Advert("n1") with { Age = TimeSpan.FromSeconds(121) }], TimeSpan.Zero, options, "src").Should().Be("stale:n1");
    }
}
