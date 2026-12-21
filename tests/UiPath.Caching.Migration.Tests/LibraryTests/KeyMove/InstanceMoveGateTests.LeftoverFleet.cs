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
        input = input with { LeftoverFleetRefusal = new GateFailure(KeyMoveGateIds.InstanceFleet, "leftover_caps_differ:x*1|none*1") };

        var decision = await RecoverAsync(input, pending);

        decision.Failures.Should().NotContain(failure => failure.Gate == KeyMoveGateIds.InstanceFleet);
    }
}
