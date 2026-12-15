using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceGateAlertTests
{
    private static readonly GateFailure Pending = new("instance.inventory", InstanceInventoryCache.Pending);
    private static readonly GateFailure Capacity = new("instance.capacity", "capacity_unavailable");

    [Fact]
    public void A_gate_that_only_waits_for_its_inventory_scans_is_pending() =>
        StageDriver.GateAlert(new InstanceGateDecision([Pending, Pending with { Gate = "instance.destination" }])).Should().Be("stage_pending");

    [Fact]
    public void A_gate_with_a_real_refusal_beside_a_pending_scan_is_refused()
    {
        StageDriver.GateAlert(new InstanceGateDecision([Pending, Capacity])).Should().Be("instance_gate_refused");
        StageDriver.GateAlert(new InstanceGateDecision([Capacity])).Should().Be("instance_gate_refused");
        StageDriver.GateAlert(new InstanceGateDecision([])).Should().Be("instance_gate_refused", "no failure and no approval is an unavailable gate");
    }
}
