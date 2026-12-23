using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceBroadcastPlanTests
{
    // State, direction, publishes on the source, publishes on the destination, takes the source, takes the destination.
    public static TheoryData<string, string, bool, bool, bool, bool> Plan => new()
    {
        { KeyMoveStates.Off, "none", true, false, true, false },
        { KeyMoveStates.Preparing, MoverPasses.Forward, true, true, true, false },
        { KeyMoveStates.Switching, MoverPasses.Forward, true, true, true, false },
        { KeyMoveStates.Copying, MoverPasses.Forward, true, true, true, true },
        { KeyMoveStates.Copied, MoverPasses.Forward, true, true, true, true },
        { KeyMoveStates.Done, MoverPasses.Forward, false, true, false, true },
        { KeyMoveStates.Preparing, MoverPasses.Reverse, true, true, true, false },
        { KeyMoveStates.Copying, MoverPasses.Reverse, true, true, true, false },
        { KeyMoveStates.Copied, MoverPasses.Reverse, true, true, true, false },
    };

    // A turn back leaves out of its acknowledgements a node whose advert went stale: it may stay in any forward state a turn back starts from, or
    // one before it, while the rest walk the way back to off.
    public static TheoryData<string, string> LeftBehind => new()
    {
        { KeyMoveStates.Preparing, MoverPasses.Forward },
        { KeyMoveStates.Switching, MoverPasses.Forward },
        { KeyMoveStates.Copying, MoverPasses.Forward },
        { KeyMoveStates.Copied, MoverPasses.Forward },
    };

    // The way back retires the destination's streams at copied; a node that still published there would keep them growing under a steady write load.
    [Fact]
    public void The_way_back_at_copied_publishes_nothing_on_the_destination_it_retires_once_its_leader_stamped_it()
    {
        var copiedBack = Stamped(FakeStateReader.Record(KeyMoveStates.Copied, 3, direction: MoverPasses.Reverse));

        InstanceBroadcastPlan.Publishes(copiedBack, RecordSide.Dst).Should().BeFalse();
        InstanceBroadcastPlan.Publishes(copiedBack, RecordSide.Src).Should().BeTrue();
    }

    // Until its leader found no node of an older build left behind, or under a stamp of another identity, the way back at copied publishes on both
    // instances: such a node takes the destination alone in forward copying and copied.
    [Fact]
    public void The_way_back_at_copied_keeps_the_destination_until_its_own_identity_is_stamped()
    {
        var copiedBack = FakeStateReader.Record(KeyMoveStates.Copied, 3, direction: MoverPasses.Reverse);
        var olderBuild = ListenSides.Dst;

        InstanceBroadcastPlan.Publishes(copiedBack, RecordSide.Dst).Should().BeTrue();
        InstanceBroadcastPlan.Reaches(copiedBack, olderBuild).Should().BeTrue();
        InstanceBroadcastPlan.Publishes(copiedBack.With((StateFields.WayBackSourceOnly, "another")), RecordSide.Dst).Should().BeTrue();
        InstanceBroadcastPlan.Reaches(Stamped(copiedBack), olderBuild).Should().BeFalse();
    }

    // From copying-back on, the nodes acknowledged returning, so each listens on the source alone, and so does any state that follows.
    [Theory]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Reverse)]
    [InlineData(KeyMoveStates.Copied, MoverPasses.Reverse)]
    [InlineData(KeyMoveStates.Off, "none")]
    public void No_node_listens_on_the_destination_once_the_way_back_has_left_returning(string state, string direction)
    {
        var record = FakeStateReader.Record(state, 3, direction: direction);

        InstanceBroadcastPlan.Listens(record).Should().Be(ListenSides.Src);
    }

    // A node still on a forward state with a warm local tier hears every write of the way back, however far the others got, until it reads a newer state.
    [Theory]
    [MemberData(nameof(LeftBehind))]
    public void A_node_left_behind_by_a_turn_back_hears_every_state_of_the_way_back(string state, string direction)
    {
        var behind = InstanceBroadcastPlan.Listens(FakeStateReader.Record(state, 3, direction: direction));

        foreach (var (wayBack, wayBackDirection) in new[] { (KeyMoveStates.Preparing, MoverPasses.Reverse), (KeyMoveStates.Copying, MoverPasses.Reverse), (KeyMoveStates.Copied, MoverPasses.Reverse), (KeyMoveStates.Off, "none") })
        {
            InstanceBroadcastPlan.Reaches(Stamped(FakeStateReader.Record(wayBack, 4, direction: wayBackDirection)), behind).Should().BeTrue($"a node in {state} must hear {wayBack} {wayBackDirection}");
        }
    }

    [Theory]
    [MemberData(nameof(Plan))]
    public void Each_state_publishes_and_listens_where_the_plan_says(string state, string direction, bool source, bool destination, bool takesSource, bool takesDestination)
    {
        var record = FakeStateReader.Record(state, 3, direction: direction);

        InstanceBroadcastPlan.Publishes(record, RecordSide.Src).Should().Be(source);
        InstanceBroadcastPlan.Publishes(record, RecordSide.Dst).Should().Be(destination);
        var listens = InstanceBroadcastPlan.Listens(record);
        InstanceBroadcastPlan.Takes(listens, RecordSide.Src).Should().Be(takesSource);
        InstanceBroadcastPlan.Takes(listens, RecordSide.Dst).Should().Be(takesDestination);
    }

    // Each transition whose gate needs every node to acknowledge the state it leaves: every node of either state hears every node of either state.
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
            var sides = InstanceBroadcastPlan.Listens(listener);
            InstanceBroadcastPlan.Reaches(before, sides).Should().BeTrue();
            InstanceBroadcastPlan.Reaches(after, sides).Should().BeTrue();
        }
    }

    // Any two states one step apart where no acknowledgement is needed: the writers of both still reach the listeners of both.
    [Theory]
    [InlineData(KeyMoveStates.Off, "none", KeyMoveStates.Preparing, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Forward, KeyMoveStates.Copied, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Copied, MoverPasses.Forward, KeyMoveStates.Copying, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Forward, KeyMoveStates.Preparing, MoverPasses.Reverse)]
    [InlineData(KeyMoveStates.Copied, MoverPasses.Forward, KeyMoveStates.Preparing, MoverPasses.Reverse)]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Reverse, KeyMoveStates.Copied, MoverPasses.Reverse)]
    public void Neighbouring_states_reach_each_others_listeners(string from, string fromDirection, string to, string toDirection)
    {
        var before = FakeStateReader.Record(from, 3, direction: fromDirection);
        var after = FakeStateReader.Record(to, 4, direction: toDirection);

        InstanceBroadcastPlan.Reaches(before, InstanceBroadcastPlan.Listens(after)).Should().BeTrue();
        InstanceBroadcastPlan.Reaches(after, InstanceBroadcastPlan.Listens(before)).Should().BeTrue();
    }

    private static StateRecord Stamped(StateRecord state) => state.With((StateFields.WayBackSourceOnly, state.Id));
}
