using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceDecommissionTests
{
    private const string Group = "g";
    private static readonly TimeSpan Soak = InstanceDecommission.DefaultRetireSoak;

    private readonly ManualTimeProvider _time = new();

    [Fact]
    public void The_src_is_retired_once_every_fresh_advert_showed_sx_for_the_whole_soak_with_a_clean_inventory_and_no_dependency()
    {
        var report = New();

        report.Observe(Released(), [Retired("a"), Retired("b")], Inventory(), []).Should().BeEquivalentTo(Reading(false, TimeSpan.Zero, InstanceDecommission.Soaking), options => options.WithStrictOrdering());
        _time.Advance(Soak - TimeSpan.FromTicks(1));
        report.Observe(Released(), [Retired("a"), Retired("b")], Inventory(), []).Waiting.Should().Equal(InstanceDecommission.Soaking);
        _time.Advance(TimeSpan.FromTicks(1));

        report.Observe(Released(), [Retired("a"), Retired("b")], Inventory(), []).Should().BeEquivalentTo(Reading(true, Soak));
    }

    [Theory]
    [InlineData("lapse")]
    [InlineData("none")]
    [InlineData("new_id")]
    public void A_fresh_advert_without_sx_no_fresh_advert_or_a_new_state_starts_the_soak_again(string interruption)
    {
        var report = New();
        report.Observe(Released(), [Retired("a")], Inventory(), []);
        _time.Advance(Soak - TimeSpan.FromMinutes(1));

        var interrupted = interruption switch
        {
            "lapse" => report.Observe(Released(), [Retired("a"), new NodeAdvert("late", TimeSpan.Zero, ["km"])], Inventory(), []),
            "none" => report.Observe(Released(), [], Inventory(), []),
            _ => report.Observe(Released("id-2"), [Retired("a")], Inventory(), []),
        };

        interrupted.SrcRetired.Should().BeFalse();
        _time.Advance(TimeSpan.FromMinutes(2));
        var after = report.Observe(Released(interruption == "new_id" ? "id-2" : "id-1"), [Retired("a")], Inventory(), []);
        after.SrcRetired.Should().BeFalse("the soak counts again from the reading after the interruption");
        after.Soaked.Should().BeLessThan(Soak);
    }

    [Fact]
    public void Each_missing_condition_is_reported_and_holds_the_stop_back()
    {
        var report = New();
        var swept = Released() with { Release = string.Empty };

        report.Observe(null, [], Inventory(sets: 1, streams: 2), ["orders-consumer"]).Waiting.Should().Equal(
            InstanceDecommission.NotSwept,
            InstanceDecommission.NotReleased,
            InstanceDecommission.NoFreshAdvert,
            InstanceDecommission.SetsLeft,
            InstanceDecommission.StreamsLeft,
            InstanceDecommission.DependencyPrefix + "orders-consumer");
        report.Observe(swept, [Retired("a"), new NodeAdvert("b", TimeSpan.Zero, ["km"])], Inventory(), []).Waiting.Should().Equal(
            InstanceDecommission.NotReleased, InstanceDecommission.NotRetiredPrefix + "b");
        report.Observe(Released() with { Swept = string.Empty }, [Retired("a")], Inventory(), []).Waiting.Should().Equal(InstanceDecommission.NotSwept);
        report.Observe(Released() with { Direction = MoverPasses.Reverse }, [Retired("a")], Inventory(), []).Waiting.Should().Equal(InstanceDecommission.NotSwept);
    }

    [Fact]
    public void An_inventory_or_dependency_that_appears_after_the_soak_withdraws_the_report_and_keeps_the_soak()
    {
        var report = New();
        report.Observe(Released(), [Retired("a")], Inventory(), []);
        _time.Advance(Soak);
        report.Observe(Released(), [Retired("a")], Inventory(), []).SrcRetired.Should().BeTrue();

        report.Observe(Released(), [Retired("a")], Inventory(sets: 1), []).Waiting.Should().Equal(InstanceDecommission.SetsLeft);
        report.Observe(Released(), [Retired("a")], Inventory(), ["client-1"]).Waiting.Should().Equal(InstanceDecommission.DependencyPrefix + "client-1");
        report.Observe(Released(), [Retired("a")], Inventory(), []).Should().BeEquivalentTo(Reading(true, Soak));
    }

    [Fact]
    public void An_sx_token_of_another_group_does_not_retire_this_one()
    {
        var report = New();

        report.Observe(Released(), [new NodeAdvert("a", TimeSpan.Zero, [NodeAdvert.SourceRetired("g2")])], Inventory(), []).Waiting.Should().Equal(InstanceDecommission.NotRetiredPrefix + "a");
    }

    [Fact]
    public void Readings_further_apart_than_the_observe_gap_start_the_soak_again()
    {
        var gap = InstanceDecommission.DefaultObserveGap;
        var report = new InstanceDecommission(Group, Soak, _time);
        report.Observe(Released(), [Retired("a")], Inventory(), []);
        _time.Advance(Soak);

        report.Observe(Released(), [Retired("a")], Inventory(), []).Should().BeEquivalentTo(Reading(false, TimeSpan.Zero, InstanceDecommission.Soaking), options => options.WithStrictOrdering());
        for (var read = TimeSpan.Zero; read < Soak; read += gap)
        {
            _time.Advance(gap);
            report.Observe(Released(), [Retired("a")], Inventory(), []);
        }

        report.Observe(Released(), [Retired("a")], Inventory(), []).Should().BeEquivalentTo(Reading(true, Soak));
    }

    [Fact]
    public void A_soak_or_observe_gap_that_is_not_positive_is_refused()
    {
        FluentActions.Invoking(() => new InstanceDecommission(Group, TimeSpan.Zero, _time)).Should().Throw<ArgumentOutOfRangeException>();
        FluentActions.Invoking(() => new InstanceDecommission(Group, Soak, _time, TimeSpan.Zero)).Should().Throw<ArgumentOutOfRangeException>();
    }

    private static StateRecord Released(string id = "id-1") =>
        new(KeyMoveStates.Done, MoverPasses.Forward, 5, id, true, 1, string.Empty, 7, string.Empty, string.Empty, id, Swept: id, Claim: string.Empty, Release: "released");

    private static NodeAdvert Retired(string node) => new(node, TimeSpan.Zero, ["km", NodeAdvert.SourceRetired(Group)]);

    private static InstanceInventory Inventory(long sets = 0, long streams = 0) =>
        new(0, 0, [], new Dictionary<int, long>(), []) { Sets = sets, Streams = streams };

    private static InstanceDecommissionReport Reading(bool retired, TimeSpan soaked, params string[] waiting) =>
        new(Group, retired, soaked, waiting);

    // The soak spans readings up to one soak apart, so a test can step over it at once.
    private InstanceDecommission New() => new(Group, Soak, _time, Soak);
}
