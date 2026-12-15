using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceAdmissionTests
{
    private const string Group = "g1";
    private const string Id = "id1";
    private const long Ep = 5;

    [Fact]
    public void A_unit_of_a_moving_state_is_admitted_under_the_identity_of_that_state_and_drains_when_it_ends()
    {
        var gate = new EpochGate();
        gate.Switch(Group, Ep, Id);

        var admission = InstanceAdmission.Enter(gate, _ => State(KeyMoveStates.Copying), Group)!;
        gate.Switch(Group, Ep + 1, "next");

        gate.OlderUnits(Group).Should().Be(1);
        admission.State.State.Should().Be(KeyMoveStates.Copying);
        admission.Dispose();
        gate.OlderUnits(Group).Should().Be(0);
    }

    [Fact]
    public void An_operation_in_off_is_counted_as_idle_so_a_move_that_starts_afterwards_waits_for_it()
    {
        var gate = new EpochGate();

        using var admission = InstanceAdmission.Enter(gate, _ => State(KeyMoveStates.Off), Group);
        gate.Switch(Group, Ep, Id);

        admission.Should().NotBeNull();
        gate.OlderUnits(Group).Should().Be(1);
    }

    [Fact]
    public void A_node_with_no_identity_or_no_state_admits_nothing_in_a_moving_state()
    {
        var withoutIdentity = InstanceAdmission.Enter(new EpochGate(), _ => State(KeyMoveStates.Copying), Group);
        var gate = new EpochGate();
        gate.Switch(Group, Ep, Id);
        var withoutState = InstanceAdmission.Enter(gate, _ => null, Group);

        withoutIdentity.Should().BeNull();
        withoutState.Should().BeNull();
    }

    [Fact]
    public void A_gate_that_holds_another_identity_than_the_state_admits_nothing_and_counts_no_unit()
    {
        var gate = new EpochGate();
        gate.Switch(Group, Ep + 1, "next");
        gate.Switch(Group, Ep + 2, "later");

        var admission = InstanceAdmission.Enter(gate, _ => State(KeyMoveStates.Copying), Group);

        admission.Should().BeNull();
        gate.Switch(Group, Ep + 3, "after");
        gate.OlderUnits(Group).Should().Be(0);
    }

    [Fact]
    public void A_state_that_changes_between_the_two_reads_is_admitted_again_and_the_first_unit_is_given_back()
    {
        var gate = new EpochGate();
        gate.Switch(Group, Ep, Id);
        var reads = new Queue<StateRecord>([State(KeyMoveStates.Off), State(KeyMoveStates.Copying)]);
        var last = State(KeyMoveStates.Copying);

        using var admission = InstanceAdmission.Enter(gate, _ => reads.TryDequeue(out var next) ? next : last, Group);
        gate.Switch(Group, Ep + 1, "next");

        admission!.State.State.Should().Be(KeyMoveStates.Copying);
        gate.OlderUnits(Group).Should().Be(1, "only the unit of the second attempt is still held");
    }

    [Fact]
    public void A_state_that_returns_to_off_between_the_two_reads_is_admitted_again_as_an_idle_operation()
    {
        var gate = new EpochGate();
        gate.Switch(Group, Ep, Id);
        var reads = new Queue<StateRecord>([State(KeyMoveStates.Copying), State(KeyMoveStates.Off)]);
        var last = State(KeyMoveStates.Off);

        using var admission = InstanceAdmission.Enter(gate, _ => reads.TryDequeue(out var next) ? next : last, Group);

        admission!.State.State.Should().Be(KeyMoveStates.Off);
        gate.OlderUnits(Group).Should().Be(1, "an idle operation is counted apart from the identity in force, so the next move waits for it");
    }

    private static StateRecord State(string state) =>
        new(state, MoverPasses.Forward, Ep, Id, true, 1, string.Empty, null, "items", StateRecord.HashOfCaches("items"), string.Empty, string.Empty, string.Empty, string.Empty);
}
