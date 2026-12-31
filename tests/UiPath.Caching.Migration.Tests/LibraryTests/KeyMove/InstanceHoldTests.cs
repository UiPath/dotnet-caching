using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class InstanceHoldTests
{
    [Theory]
    [InlineData(MoverPasses.Forward, "", "", false)]
    [InlineData(MoverPasses.Forward, "operator", "", true)]
    [InlineData(MoverPasses.Forward, "claim_conflict", "", true)]
    [InlineData(MoverPasses.Forward, "", "failure:src:failover", true)]
    [InlineData(MoverPasses.Reverse, "", "", false)]
    [InlineData(MoverPasses.Reverse, "operator", "", false)]
    [InlineData(MoverPasses.Reverse, "reassert", "", false)]
    [InlineData(MoverPasses.Reverse, "recreated", "", false)]
    [InlineData(MoverPasses.Reverse, "state_rebuilt:op:reason", "", false)]
    [InlineData(MoverPasses.Reverse, "claim_conflict", "", true)]
    [InlineData(MoverPasses.Reverse, "witness-repair-quarantined", "", true)]
    [InlineData(MoverPasses.Reverse, "", "failure:src:failover", true)]
    [InlineData(MoverPasses.Reverse, "operator", "failure:src:failover", true)]
    public void An_operators_hold_stops_only_the_forward_direction_and_the_other_holds_stop_both(string direction, string operatorHold, string automaticHold, bool stops) =>
        InstanceHold.Stops(PlannerKit.State(KeyMoveStates.Copying, direction, holdOp: operatorHold, holdAuto: automaticHold)).Should().Be(stops);
}
