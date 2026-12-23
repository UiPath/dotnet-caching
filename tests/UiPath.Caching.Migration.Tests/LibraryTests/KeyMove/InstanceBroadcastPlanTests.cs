using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceBroadcastPlanTests
{
    // State, direction, publishes on the source, publishes on the destination, listens on the destination.
    public static TheoryData<string, string, bool, bool, bool> Plan => new()
    {
        { KeyMoveStates.Off, "none", true, false, false },
        { KeyMoveStates.Preparing, MoverPasses.Forward, true, true, false },
        { KeyMoveStates.Switching, MoverPasses.Forward, true, true, false },
        { KeyMoveStates.Copying, MoverPasses.Forward, true, true, true },
        { KeyMoveStates.Copied, MoverPasses.Forward, true, true, true },
        { KeyMoveStates.Done, MoverPasses.Forward, false, true, true },
        { KeyMoveStates.Preparing, MoverPasses.Reverse, true, true, false },
        { KeyMoveStates.Copying, MoverPasses.Reverse, true, true, false },
        { KeyMoveStates.Copied, MoverPasses.Reverse, true, false, false },
    };

    // The way back retires the destination's streams at copied; a node that still published there would keep them growing under a steady write load.
    [Fact]
    public void The_way_back_at_copied_publishes_nothing_on_the_destination_it_retires()
    {
        var copiedBack = FakeStateReader.Record(KeyMoveStates.Copied, 3, direction: MoverPasses.Reverse);

        InstanceBroadcastPlan.Publishes(copiedBack, RecordSide.Dst).Should().BeFalse();
        InstanceBroadcastPlan.Publishes(copiedBack, RecordSide.Src).Should().BeTrue();
    }

    // From copying-back on, the nodes acknowledged returning, so each listens on the source, and so does any state that follows.
    [Theory]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Reverse)]
    [InlineData(KeyMoveStates.Copied, MoverPasses.Reverse)]
    [InlineData(KeyMoveStates.Off, "none")]
    public void No_node_listens_on_the_destination_once_the_way_back_has_left_returning(string state, string direction)
    {
        var record = FakeStateReader.Record(state, 3, direction: direction);

        InstanceBroadcastPlan.Listens(record).Should().Be(RecordSide.Src);
    }

    [Theory]
    [MemberData(nameof(Plan))]
    public void Each_state_publishes_and_listens_where_the_plan_says(string state, string direction, bool source, bool destination, bool listensOnDestination)
    {
        var record = FakeStateReader.Record(state, 3, direction: direction);

        InstanceBroadcastPlan.Publishes(record, RecordSide.Src).Should().Be(source);
        InstanceBroadcastPlan.Publishes(record, RecordSide.Dst).Should().Be(destination);
        InstanceBroadcastPlan.Listens(record).Should().Be(listensOnDestination ? RecordSide.Dst : RecordSide.Src);
    }

    // Each transition whose gate needs every node to acknowledge the state it leaves: every node listens on a side every node of either state publishes on.
    [Theory]
    [InlineData(KeyMoveStates.Preparing, MoverPasses.Forward, KeyMoveStates.Copying, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Switching, MoverPasses.Forward, KeyMoveStates.Copying, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Copied, MoverPasses.Forward, KeyMoveStates.Done, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Preparing, MoverPasses.Reverse, KeyMoveStates.Copying, MoverPasses.Reverse)]
    [InlineData(KeyMoveStates.Copied, MoverPasses.Reverse, KeyMoveStates.Off, "none")]
    [InlineData(KeyMoveStates.Preparing, MoverPasses.Forward, KeyMoveStates.Off, "none")]
    public void An_acknowledged_transition_leaves_no_listener_without_a_publisher(string from, string fromDirection, string to, string toDirection)
    {
        var before = FakeStateReader.Record(from, 3, direction: fromDirection);
        var after = FakeStateReader.Record(to, 4, direction: toDirection);

        foreach (var listener in new[] { before, after })
        {
            var side = InstanceBroadcastPlan.Listens(listener);
            InstanceBroadcastPlan.Publishes(before, side).Should().BeTrue();
            InstanceBroadcastPlan.Publishes(after, side).Should().BeTrue();
        }
    }

    // Any two states one step apart where no acknowledgement is needed: the writers of both still reach the listeners of both.
    [Theory]
    [InlineData(KeyMoveStates.Off, "none", KeyMoveStates.Preparing, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Forward, KeyMoveStates.Copied, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Copied, MoverPasses.Forward, KeyMoveStates.Copying, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Forward, KeyMoveStates.Preparing, MoverPasses.Reverse)]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Reverse, KeyMoveStates.Copied, MoverPasses.Reverse)]
    public void Neighbouring_states_reach_each_others_listeners(string from, string fromDirection, string to, string toDirection)
    {
        var before = FakeStateReader.Record(from, 3, direction: fromDirection);
        var after = FakeStateReader.Record(to, 4, direction: toDirection);

        InstanceBroadcastPlan.Publishes(before, InstanceBroadcastPlan.Listens(after)).Should().BeTrue();
        InstanceBroadcastPlan.Publishes(after, InstanceBroadcastPlan.Listens(before)).Should().BeTrue();
    }
}
