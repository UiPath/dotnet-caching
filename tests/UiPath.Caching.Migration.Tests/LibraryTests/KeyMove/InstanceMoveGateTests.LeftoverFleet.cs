using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A fresh start refuses when the nodes disagree on the leftover caps; a start that already holds its record keeps the caps it was approved under.
public sealed partial class InstanceMoveGateTests
{
    [Fact]
    public async Task A_start_whose_nodes_advertise_different_leftover_caps_is_refused_with_that_failure_alone()
    {
        var refusal = new GateFailure(KeyMoveGateIds.InstanceFleet, "leftover_caps_differ:ik0/ip0/uk1/up0/rx1*1|none*1");

        (await CheckAsync(Ready() with { LeftoverFleetRefusal = refusal })).Should().Equal(refusal);
        (await CheckAsync(Ready())).Should().NotContain(failure => failure.Gate == KeyMoveGateIds.InstanceFleet);
    }

    [Fact]
    public async Task A_new_leader_recovering_a_pending_start_does_not_ask_the_fleet_again()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, pending) = PendingStart(Record(StoredSource, StoredDestination), requests);
        input = input with { LeftoverFleetRefusal = new GateFailure(KeyMoveGateIds.InstanceFleet, "leftover_caps_differ:x*1|none*1"), CompareLeftoverCaps = true, Settings = input.Settings with { MaxInPlaceKeys = 1 } };

        var decision = await RecoverAsync(input, pending);

        decision.Failures.Should().NotContain(failure => failure.Gate == KeyMoveGateIds.InstanceFleet);
    }

    [Fact]
    public async Task A_node_that_restarted_with_other_caps_after_the_first_look_is_caught_on_the_views_the_start_reads_last()
    {
        var settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxUnclaimedKeys = 1 };
        var ready = Ready();
        var agreeing = Advertising(ready.Start.Advertised, settings.AdvertisedLeftoverCaps);
        var input = ready with { Settings = settings, CompareLeftoverCaps = true, Start = ready.Start with { Advertised = agreeing, Fresh = agreeing } };

        (await CheckAsync(input)).Should().NotContain(failure => failure.Gate == KeyMoveGateIds.InstanceFleet, "the initial adverts and both views agree");

        var restarted = Advertising(ready.Start.Advertised, (settings with { MaxUnclaimedKeys = 2 }).AdvertisedLeftoverCaps);
        Task<InstanceSideView> Changed(string group, CancellationToken cancellationToken) => Task.FromResult(new InstanceSideView(input.Start.State, restarted, input.Start.ViewStable));
        var failures = await CheckAsync(input with { Source = input.Source with { ReadView = Changed }, Destination = input.Destination with { ReadView = Changed } });

        failures.Should().ContainSingle(failure => failure.Gate == KeyMoveGateIds.InstanceFleet, "both views show the same difference, which is reported once")
            .Which.Reason.Should().Be("leftover_caps_differ:ik0/ip0/uk1/up0/rx1|ik0/ip0/uk2/up0/rx1*1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task One_view_that_shows_another_cap_is_enough_and_a_start_that_does_not_ask_the_fleet_ignores_the_tokens(bool compare)
    {
        var settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxInPlaceKeys = 1 };
        var ready = Ready();
        var agreeing = Advertising(ready.Start.Advertised, settings.AdvertisedLeftoverCaps);
        var input = ready with { Settings = settings, CompareLeftoverCaps = compare, Start = ready.Start with { Advertised = agreeing, Fresh = agreeing } };
        var older = Advertising(ready.Start.Advertised, null);

        var failures = await CheckAsync(input with { Destination = input.Destination with { ReadView = (_, _) => Task.FromResult(new InstanceSideView(input.Start.State, older, input.Start.ViewStable)) } });

        failures.Any(failure => failure.Gate == KeyMoveGateIds.InstanceFleet && failure.Reason == "leftover_caps_differ:ik1/ip0/uk0/up0/rx1|none*1").Should().Be(compare);
    }

    private static NodeAdvert[] Advertising(IReadOnlyList<NodeAdvert> adverts, string? caps) =>
        [.. adverts.Select(advert => advert with { Tokens = [.. advert.Tokens.Where(token => !token.StartsWith(NodeAdvert.LeftoverCapsPrefix, StringComparison.Ordinal)), .. caps is null ? [] : new[] { NodeAdvert.LeftoverCapsPrefix + caps }] })];
}