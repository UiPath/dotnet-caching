using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class StreamDrainGateTests(TwoServerFixture fixture)
{
    private const string Stream = "orders";
    private const string MoveId = "7";
    private const string Operator = "op";
    private const string LiveNode = "urn:live-node";
    private const string GoneNode = "urn:gone-node";
    private const string NewNode = "urn:new-node";
    private const string OtherIdentity = "9:other";

    private static readonly TimeSpan Fresh = TimeSpan.FromMinutes(2);
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(5);

    [Fact]
    public async Task Retire_refuses_unread_and_pending_entries_then_retires_and_marks_the_old_side()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the entry is unread");
        var read = await db.StreamReadGroupAsync(Stream, "a", "c", ">");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the entry is pending");
        (await kit.RawDst.HashExistsAsync(kit.StateKey, Mark())).Should().BeFalse("no mark without a retire");

        await db.StreamAcknowledgeAsync(Stream, "a", read[0].Id);
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await db.KeyExistsAsync(Stream)).Should().BeFalse();
        (await kit.RawDst.HashGetAsync(kit.StateKey, Mark())).ToString().Should().Be($"{MoveId}:fwd:{DrainSides.Old}:0", "the mark carries the side");
        StreamDrainGate.IsDrained(await kit.ReadStateAsync() ?? state, Stream).Should().BeTrue();
    }

    [Fact]
    public async Task Retire_passes_when_the_unread_tail_was_trimmed_and_refuses_entries_with_no_group()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        var first = await db.StreamAddAsync(Stream, "f", "1");
        var second = await db.StreamAddAsync(Stream, "f", "2");

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "entries with no group");
        await db.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");
        var read = await db.StreamReadGroupAsync(Stream, "a", "c", ">", count: 1);
        await db.StreamAcknowledgeAsync(Stream, "a", read[0].Id);
        read[0].Id.Should().Be(first);
        await db.StreamDeleteAsync(Stream, [second]);

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired, "the tail was trimmed unread");
    }

    // Every node publishes on the source too at forward copied, so under a steady write load the groups never all stand at the newest entry at one moment.
    // What came after the first look is on the destination as well, which every node takes there.
    [Fact]
    public async Task A_stream_that_keeps_growing_retires_once_every_group_passed_the_entry_that_was_last_at_the_first_look()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");
        await db.StreamCreateConsumerGroupAsync(Stream, "b", "0-0");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "no group has read the entry that is last now");

        await AddReadByAsync(db, Stream, "a");
        await db.StreamAddAsync(Stream, "f", "2");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the second group has not read the entry that was last");
        await ReadAsync(db, "b", count: 1);
        await db.StreamAddAsync(Stream, "f", "3");

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired, "both groups passed it, and both are behind the newest entry");
        (await db.KeyExistsAsync(Stream)).Should().BeFalse();
        StreamDrainGate.IsDrained((await kit.ReadStateAsync())!, Stream).Should().BeTrue();
    }

    [Fact]
    public async Task Only_a_pending_entry_that_was_there_at_the_first_look_holds_the_retire()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");
        var first = await db.StreamReadGroupAsync(Stream, "a", "c", ">");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the entry is pending");

        await db.StreamAddAsync(Stream, "f", "2");
        await db.StreamReadGroupAsync(Stream, "a", "c", ">");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the first entry is still pending");

        await db.StreamAcknowledgeAsync(Stream, "a", first[0].Id);
        (await db.StreamGroupInfoAsync(Stream))[0].PendingMessageCount.Should().Be(1, "the later entry is pending");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
    }

    // The nodes stop publishing on the destination there once the leader stamped the way back, and one of an earlier build may not take the source.
    [Fact]
    public async Task On_the_way_back_every_group_must_reach_the_newest_entry()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse);
        try
        {
            await kit.RawDst.StreamAddAsync(stream, "f", "1");
            await kit.RawDst.StreamCreateConsumerGroupAsync(stream, "a", "0-0");
            (await gate.RetireAsync(kit.Group, state, stream, TestContext.Current.CancellationToken)).Should().Be(StreamRetireOutcome.NotDrained);
            await AddReadByAsync(kit.RawDst, stream, "a");
            await kit.RawDst.StreamAddAsync(stream, "f", "2");

            (await gate.RetireAsync(kit.Group, state, stream, TestContext.Current.CancellationToken)).Should().Be(StreamRetireOutcome.NotDrained);
            (await kit.RawDst.KeyExistsAsync(stream)).Should().BeTrue();
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync(stream);
        }
    }

    [Fact]
    public async Task The_entry_to_pass_is_looked_up_again_for_another_identity_and_after_the_move_was_forgotten()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);
        await AddReadByAsync(db, Stream, "a");
        await db.StreamAddAsync(Stream, "f", "2");

        gate.Forget(kit.Group);
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the group has not read the entry that is last at this first look");

        await ReadAsync(db, "a", count: 1);
        await db.StreamAddAsync(Stream, "f", "3");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
    }

    [Fact]
    public async Task The_alert_leaves_out_the_groups_that_passed_the_entry_and_are_behind_the_newest_one()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await AddReadByAsync(db, Stream, "passed");
        await db.StreamCreateConsumerGroupAsync(Stream, "stuck", "0-0");
        await Retire(gate, kit, state);
        await db.StreamAddAsync(Stream, "f", "2");
        await db.StreamReadGroupAsync(Stream, "passed", "c", ">");
        await db.StreamAddAsync(Stream, "f", "3");

        kit.Time.Advance(TimeSpan.FromMinutes(6));
        await Retire(gate, kit, state);

        kit.Reports.Should().ContainSingle().Which.Detail.Should().StartWith($"{Stream} held by stuck (pending 0").And.NotContain("passed");
    }

    [Fact]
    public async Task The_alert_leaves_out_a_group_whose_unread_entries_up_to_the_first_look_were_trimmed()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await AddReadByAsync(db, Stream, "stuck");
        var pending = await db.StreamAddAsync(Stream, "f", "2");
        await db.StreamReadGroupAsync(Stream, "stuck", "c", ">");
        await db.StreamCreateConsumerGroupAsync(Stream, "trimmed", pending);
        var unread = await db.StreamAddAsync(Stream, "f", "3");
        await Retire(gate, kit, state);
        await db.StreamDeleteAsync(Stream, [unread]);
        await db.StreamAddAsync(Stream, "f", "4");

        kit.Time.Advance(TimeSpan.FromMinutes(6));
        await Retire(gate, kit, state);

        kit.Reports.Should().ContainSingle().Which.Detail.Should().StartWith($"{Stream} held by stuck (pending 1").And.NotContain("trimmed");
    }

    // Its group no longer holds the retire, so it is not removed: with no group left the later entries would need a discard.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_node_that_goes_after_its_group_passed_the_entry_leaves_a_stream_that_retires(bool departed)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (_, state) = await ReadyAsync(kit);
        var nodes = Absent(GoneNode);
        var gate = GateOf(kit, () => nodes);
        var db = kit.RawSrc;
        await HeldByAsync(db, GoneNode);
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the node is there and has not read the entry");
        await ReadAsync(db, GoneNode, count: 1);
        await db.StreamAddAsync(Stream, "f", "2");
        await db.StreamReadGroupAsync(Stream, GoneNode, "c", ">");
        await db.StreamAddAsync(Stream, "f", "3");

        nodes = departed ? Absent() with { Departed = new HashSet<string>(StringComparer.Ordinal) { GoneNode } } : Absent();

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await db.KeyExistsAsync(Stream)).Should().BeFalse();
    }

    // It holds the retire by its pending entry alone. Before Redis 7.2 only what it has not read, up to the newest entry, says that it stands still.
    [Fact]
    public async Task A_group_of_an_absent_node_with_a_pending_entry_is_judged_by_the_entries_it_has_not_read()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (_, state) = await ReadyAsync(kit);
        var nodes = Absent(GoneNode);
        var gate = GateOf(kit, () => nodes);
        var db = kit.RawSrc;
        await AddReadByAsync(db, Stream, LiveNode);
        await db.StreamCreateConsumerGroupAsync(Stream, GoneNode, "0-0");
        await db.StreamReadGroupAsync(Stream, GoneNode, "c", ">");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the node is there and has not acknowledged the entry");
        await db.StreamAddAsync(Stream, "f", "2");

        nodes = Absent();

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await db.KeyExistsAsync(Stream)).Should().BeFalse();
    }

    [Fact]
    public async Task An_absent_stream_retires_and_the_mark_is_written_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await kit.RawDst.HashDeleteAsync(kit.StateKey, Mark())).Should().BeTrue();
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired, "a second mark is already set");
        (await kit.RawDst.HashExistsAsync(kit.StateKey, Mark())).Should().BeTrue();
    }

    [Fact]
    public async Task A_discard_is_reported_once_however_often_the_retire_runs()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");
        await db.StreamReadGroupAsync(Stream, "a", "c", ">");
        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);

        kit.Reports.Should().ContainSingle().Which.Should().Be((StreamDrainGate.DrainDiscardedAlert, Stream));
    }

    [Fact]
    public async Task An_approved_abandoned_group_no_longer_blocks_the_retire()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, abandonIdle: TimeSpan.Zero);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "dead", "0-0");
        await db.StreamReadGroupAsync(Stream, "dead", "c", ">");
        await db.StreamCreateConsumerGroupAsync(Stream, "live", "0-0");
        var live = await db.StreamReadGroupAsync(Stream, "live", "c", ">");
        await db.StreamAcknowledgeAsync(Stream, "live", live[0].Id);

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);
        await FluentActions.Awaiting(() => gate.ApproveAbandonAsync(kit.Group, state, Stream, "dead", "wrong", Operator, TestContext.Current.CancellationToken)).Should().ThrowAsync<ArgumentException>();
        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "dead", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;

        (await gate.InspectAsync(state, Stream)).Should().Be(new StreamDrainCounts(1, 0), "an abandoned group is not counted");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await kit.RawDst.HashGetAsync(kit.StateKey, Mark())).ToString().Should().EndWith(":1", "one group was skipped");
    }

    [Fact]
    public async Task An_abandon_is_refused_for_a_missing_group_and_for_a_group_with_a_live_consumer()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, abandonIdle: TimeSpan.FromHours(1));
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "busy", "0-0");
        await db.StreamReadGroupAsync(Stream, "busy", "c", ">");

        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "busy", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.NotApplicable, "its consumer read just now");
        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "nobody", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.NotApplicable, "no such group");
        (await gate.ApproveAbandonAsync(kit.Group, state with { AllAck = string.Empty }, Stream, "busy", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.NotApplicable);
    }

    [Fact]
    public async Task A_wrong_confirm_text_is_refused_before_anything_is_read()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);

        await FluentActions.Awaiting(() => gate.ApproveAbandonAsync(kit.Group, state, Stream, "nobody", "wrong", Operator, TestContext.Current.CancellationToken)).Should().ThrowAsync<ArgumentException>("the text is checked before the group is looked up");
        await FluentActions.Awaiting(() => gate.ApproveDiscardAsync(kit.Group, state with { AllAck = string.Empty }, Stream, "wrong", Operator, TestContext.Current.CancellationToken)).Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task An_abandon_no_longer_counts_once_the_group_moved_after_the_approval()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, abandonIdle: TimeSpan.Zero);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamAddAsync(Stream, "f", "2");
        await db.StreamCreateConsumerGroupAsync(Stream, "slow", "0-0");
        await db.StreamCreateConsumerGroupAsync(Stream, "live", "0-0");
        var live = await db.StreamReadGroupAsync(Stream, "live", "c", ">");
        await db.StreamAcknowledgeAsync(Stream, "live", [.. live.Select(e => e.Id)]);
        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "slow", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;
        (await gate.InspectAsync(state, Stream)).Should().Be(new StreamDrainCounts(2, 0), "the group is skipped while it stays where it was");

        await db.StreamReadGroupAsync(Stream, "slow", "c", ">", count: 1);

        (await gate.InspectAsync(state, Stream)).Should().Be(new StreamDrainCounts(2, 1), "the group moved, so its approval no longer skips it");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);
        (await db.KeyExistsAsync(Stream)).Should().BeTrue();
    }

    [Fact]
    public async Task A_group_of_a_departed_node_is_destroyed_at_the_retire_and_the_stream_retires()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, departed: [GoneNode]);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, LiveNode, "0-0");
        var read = await db.StreamReadGroupAsync(Stream, LiveNode, "c", ">");
        await db.StreamAcknowledgeAsync(Stream, LiveNode, read[0].Id);
        await db.StreamCreateConsumerGroupAsync(Stream, GoneNode, "0-0");
        await db.StreamReadGroupAsync(Stream, GoneNode, "c", ">");

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired, "the departed node's pending entry no longer blocks");
        (await db.KeyExistsAsync(Stream)).Should().BeFalse();
    }

    [Fact]
    public async Task A_group_with_no_node_entry_is_kept_and_blocks_the_retire()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, departed: [GoneNode]);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, GoneNode, "0-0");
        await db.StreamCreateConsumerGroupAsync(Stream, NewNode, "0-0");
        await db.StreamReadGroupAsync(Stream, NewNode, "c", ">");

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);
        (await db.StreamGroupInfoAsync(Stream)).Select(g => g.Name).Should().Equal(NewNode);
    }

    [Fact]
    public async Task A_group_of_a_node_with_no_entry_holds_the_retire_until_it_has_stood_still_for_the_window()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var hold = new StreamMoveHold();
        var (gate, state) = await ReadyAsync(kit, entries: [LiveNode], hold: hold);
        hold.Update(kit.Group, state, [Stream, "other"]);
        var db = kit.RawSrc;
        await AddReadByAsync(db, Stream, LiveNode);
        await db.StreamCreateConsumerGroupAsync(Stream, GoneNode, "0-0");

        for (var minute = 0; minute < 5; minute++)
        {
            (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);
            hold.Holds(Stream, GoneNode).Should().BeTrue();
            kit.Time.Advance(TimeSpan.FromMinutes(1));
        }

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        hold.Holds(Stream, GoneNode).Should().BeTrue("only the drain acts on a judgement");
        hold.Holds("other", GoneNode).Should().BeTrue("the node may still read the streams it was not judged on");
    }

    [Fact]
    public async Task A_live_nodes_group_with_undelivered_entries_holds_the_retire_however_long_it_stands()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, entries: [LiveNode]);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, LiveNode, "0-0");

        for (var minute = 0; minute < 12; minute++)
        {
            (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);
            kit.Time.Advance(TimeSpan.FromMinutes(1));
        }

        (await db.StreamGroupInfoAsync(Stream)).Should().ContainSingle();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Idle_consumers_count_only_where_an_empty_read_resets_the_idle_time(bool countsAttempts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);

        // Below zero, so that a consumer that has just read is already past it.
        var (gate, state) = await ReadyAsync(kit, entries: [LiveNode], gone: TimeSpan.FromMilliseconds(-1), countsAttempts: countsAttempts);
        var db = kit.RawSrc;
        await AddReadByAsync(db, Stream, LiveNode);
        await db.StreamAddAsync(Stream, "f", "2");
        await db.StreamCreateConsumerGroupAsync(Stream, GoneNode, "0-0");
        await db.StreamReadGroupAsync(Stream, GoneNode, "c", ">");
        await db.StreamReadGroupAsync(Stream, LiveNode, "c", ">", noAck: true);

        (await Retire(gate, kit, state)).Should().Be(countsAttempts ? StreamRetireOutcome.Retired : StreamRetireOutcome.NotDrained, "pending entries alone judge nothing before 7.2");
    }

    [Theory]
    [InlineData("left or stale")]
    [InlineData("absent")]
    public async Task A_stream_whose_only_group_was_departed_keeps_its_entries_until_a_discard_is_approved(string departure)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = departure == "absent" ? await ReadyAsync(kit, entries: [LiveNode]) : await ReadyAsync(kit, departed: [GoneNode]);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, GoneNode, "0-0");

        for (var minute = 0; minute < 7; minute++)
        {
            (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);
            kit.Time.Advance(TimeSpan.FromMinutes(1));
        }

        (await db.StreamGroupInfoAsync(Stream)).Should().BeEmpty("the group was destroyed");
        (await db.StreamLengthAsync(Stream)).Should().Be(1, "entries that no group read are not deleted on the drain's own word");
        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        (await Retire(gate, kit, (await kit.ReadStateAsync())!)).Should().Be(StreamRetireOutcome.Retired);
    }

    [Fact]
    public async Task The_alert_names_at_most_five_groups_that_hold_the_stream()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        foreach (var name in new[] { "g1", "g2", "g3", "g4", "g5", "g6" })
        {
            await db.StreamCreateConsumerGroupAsync(Stream, name, "0-0");
        }

        await db.StreamReadGroupAsync(Stream, "g1", "c", ">");
        await Retire(gate, kit, state);
        kit.Time.Advance(TimeSpan.FromMinutes(6));
        await Retire(gate, kit, state);

        var detail = kit.Reports.Should().ContainSingle().Which.Detail;
        detail.Should().StartWith($"{Stream} held by g1 (pending 1").And.Contain("g5 (pending 0").And.NotContain("g6");
    }

    [Fact]
    public async Task The_alert_leaves_out_the_groups_that_have_caught_up()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        foreach (var name in new[] { "g1", "g2", "g3", "g4", "g5" })
        {
            await AddReadByAsync(db, Stream, name);
        }

        await db.StreamCreateConsumerGroupAsync(Stream, "stuck", "0-0");
        foreach (var name in new[] { "g1", "g2", "g3", "g4" })
        {
            await AddReadByAsync(db, Stream, name);
        }

        await AddReadByAsync(db, Stream, "g5");
        foreach (var name in new[] { "g1", "g2", "g3", "g4" })
        {
            await AddReadByAsync(db, Stream, name);
            await AddReadByAsync(db, Stream, "g5");
        }

        foreach (var name in new[] { "g1", "g2", "g3", "g4", "g5" })
        {
            foreach (var entry in await db.StreamReadGroupAsync(Stream, name, "c", ">"))
            {
                await db.StreamAcknowledgeAsync(Stream, name, entry.Id);
            }
        }

        var detail = await AlertAsync(gate, kit, state);

        detail.Should().StartWith($"{Stream} held by stuck (pending 0").And.NotContain("g1");
    }

    [Fact]
    public async Task The_alert_says_when_no_group_is_left_to_read_the_entries()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        await kit.RawSrc.StreamAddAsync(Stream, "f", "1");

        (await AlertAsync(gate, kit, state)).Should().Be($"{Stream} held by no consumer group: only a discard removes its entries");
    }

    [Fact]
    public async Task No_group_is_destroyed_and_the_hold_is_reset_while_the_node_list_cannot_be_judged()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var hold = new StreamMoveHold();
        var (gate, state) = await ReadyAsync(kit, departed: null, listed: true, hold: hold);
        hold.Update(kit.Group, state, [Stream]);
        hold.UpdateDeparted([GoneNode]);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, GoneNode, "0-0");
        await db.StreamReadGroupAsync(Stream, GoneNode, "c", ">");

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);
        (await db.StreamGroupInfoAsync(Stream)).Should().ContainSingle();
        hold.Holds(Stream, GoneNode).Should().BeTrue("an unjudged list holds every group");
    }

    [Fact]
    public async Task A_move_that_ended_resets_the_node_list_of_the_hold()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var hold = new StreamMoveHold();
        var (gate, state) = await ReadyAsync(kit, departed: [GoneNode], hold: hold);
        hold.Update(kit.Group, state, [Stream]);
        await Retire(gate, kit, state);
        hold.Holds(Stream, GoneNode).Should().BeFalse();

        gate.Forget(kit.Group);

        hold.Holds(Stream, GoneNode).Should().BeTrue();
    }

    [Fact]
    public async Task A_second_retire_keeps_the_mark_of_the_first_and_an_expired_stream_reports_no_discard()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, abandonIdle: TimeSpan.Zero);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "dead", "0-0");
        await db.StreamReadGroupAsync(Stream, "dead", "c", ">");
        await db.StreamCreateConsumerGroupAsync(Stream, "live", "0-0");
        var live = await db.StreamReadGroupAsync(Stream, "live", "c", ">");
        await db.StreamAcknowledgeAsync(Stream, "live", live[0].Id);
        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "dead", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);

        (await kit.RawDst.HashGetAsync(kit.StateKey, Mark())).ToString().Should().EndWith(":1", "the second retire finds no group and must not write a smaller count");
    }

    [Fact]
    public async Task A_stream_that_expired_before_the_retire_reports_no_discard()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");
        await db.StreamReadGroupAsync(Stream, "a", "c", ">");
        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;
        await db.KeyDeleteAsync(Stream);

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);

        kit.Reports.Should().BeEmpty("this run deleted nothing");
    }

    [Fact]
    public async Task An_overlong_stream_name_fails_before_anything_is_deleted()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var stream = new string('s', 700);
        await kit.RawSrc.StreamAddAsync(stream, "f", "1");
        await kit.RawSrc.StreamCreateConsumerGroupAsync(stream, "a", "0-0");
        var read = await kit.RawSrc.StreamReadGroupAsync(stream, "a", "c", ">");
        await kit.RawSrc.StreamAcknowledgeAsync(stream, "a", read[0].Id);

        await FluentActions.Awaiting(() => gate.RetireAsync(kit.Group, state, stream, TestContext.Current.CancellationToken)).Should().ThrowAsync<ArgumentOutOfRangeException>();

        (await kit.RawSrc.KeyExistsAsync(stream)).Should().BeTrue("the check ran before the delete");
    }

    [Fact]
    public async Task The_abandon_of_one_stream_is_not_the_abandon_of_a_group_of_another_with_a_longer_name()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, abandonIdle: TimeSpan.Zero);
        var db = kit.RawSrc;
        await db.StreamAddAsync("orders/b", "f", "1");
        await db.StreamCreateConsumerGroupAsync("orders/b", "g", "0-0");
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "b/g", "0-0");
        (await gate.ApproveAbandonAsync(kit.Group, state, "orders/b", "g", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the group b/g of orders is unread and was never approved");
        (await gate.RetireAsync(kit.Group, state, "orders/b", TestContext.Current.CancellationToken)).Should().Be(StreamRetireOutcome.NotDrained, "no live group is left on orders/b");
    }

    [Fact]
    public async Task A_discard_approval_deletes_the_stream_and_is_void_when_its_counts_changed()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");
        await db.StreamReadGroupAsync(Stream, "a", "c", ">");

        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;
        await db.StreamAddAsync(Stream, "f", "2");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.DiscardVoid);
        (await db.KeyExistsAsync(Stream)).Should().BeTrue();

        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await db.KeyExistsAsync(Stream)).Should().BeFalse();
        kit.Reports.Should().Contain((StreamDrainGate.DrainDiscardedAlert, Stream));
    }

    [Fact]
    public async Task A_stream_that_drained_after_its_discard_was_approved_retires_with_no_discard_report()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        for (var i = 0; i < 5; i++)
        {
            await db.StreamAddAsync(Stream, "f", i);
        }

        await db.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");
        var read = await db.StreamReadGroupAsync(Stream, "a", "c", ">", count: 2);
        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;
        (await gate.InspectAsync(state, Stream)).Should().Be(new StreamDrainCounts(5, 2));

        var rest = await db.StreamReadGroupAsync(Stream, "a", "c", ">");
        await db.StreamAcknowledgeAsync(Stream, "a", [.. read.Concat(rest).Select(e => e.Id)]);

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        (await db.KeyExistsAsync(Stream)).Should().BeFalse();
        kit.Reports.Should().BeEmpty("nothing was discarded");
    }

    [Fact]
    public async Task An_approval_of_another_identity_is_not_used()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "dead", "0-0");
        await db.StreamReadGroupAsync(Stream, "dead", "c", ">");
        var group = (await db.StreamGroupInfoAsync(Stream)).Single();
        var discard = new Approval(ApprovalKinds.StreamDrainDiscard, OtherIdentity, "1:1", Operator, StreamDrainGate.DiscardConfirmation);
        var abandon = new Approval(ApprovalKinds.StreamGroupAbandon, OtherIdentity, group.LastDeliveredId ?? string.Empty, Operator, StreamDrainGate.AbandonConfirmation);
        HashEntry[] approvals =
        [
            new($"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamDrainDiscard}:{Stream}", discard.Encode()),
            new($"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamGroupAbandon}:{Stream.Length}:{Stream}/dead", abandon.Encode()),
        ];
        await kit.RawDst.HashSetAsync(kit.StateKey, approvals);
        state = (await kit.ReadStateAsync())!;

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);
        (await db.KeyExistsAsync(Stream)).Should().BeTrue();
        kit.Reports.Should().BeEmpty();
    }

    [Fact]
    public async Task A_discard_of_nothing_is_not_applicable_and_a_state_that_is_not_ready_is_not_retired()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);

        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.NotApplicable);
        (await Retire(gate, kit, state with { State = KeyMoveStates.Copying })).Should().Be(StreamRetireOutcome.NotReady);
        (await Retire(gate, kit, state with { AllAck = string.Empty })).Should().Be(StreamRetireOutcome.NotReady, "a node may still listen on the stream");
        (await Retire(gate, kit, state with { NPop = 0 })).Should().Be(StreamRetireOutcome.NotReady);
        (await Retire(gate, kit, state with { Durable = false })).Should().Be(StreamRetireOutcome.NotReady);
        (await Retire(gate, kit, state with { MoveId = null })).Should().Be(StreamRetireOutcome.NotReady);
    }

    [Fact]
    public async Task The_script_refusals_reach_the_caller_with_their_alerts()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);

        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Durable, "0");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDurable);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Durable, "1");

        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.RecordNPop, "0");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.SideMismatch);
        kit.Reports.Should().Contain((StreamDrainGate.SideMismatchAlert, Stream));
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.RecordNPop, "1");

        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, "another");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.StateMoved);
    }

    [Fact]
    public async Task A_refused_mark_is_a_moved_state_after_the_stream_was_retired()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        await kit.RawSrc.StreamAddAsync(Stream, "f", "1");
        await kit.RawSrc.StreamCreateConsumerGroupAsync(Stream, "a", "0-0");
        var read = await kit.RawSrc.StreamReadGroupAsync(Stream, "a", "c", ">");
        await kit.RawSrc.StreamAcknowledgeAsync(Stream, "a", read[0].Id);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.MoveId, "8");

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.StateMoved);
        (await kit.RawSrc.KeyExistsAsync(Stream)).Should().BeFalse("the retire ran before the mark was refused");
        (await kit.RawDst.HashExistsAsync(kit.StateKey, Mark())).Should().BeFalse();
    }

    [Fact]
    public async Task A_cancelled_step_does_not_run()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        await FluentActions.Awaiting(() => gate.RetireAsync(kit.Group, state, Stream, cancelled.Token)).Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task A_group_that_moved_after_the_look_is_not_destroyed()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (gate, state) = await ReadyAsync(kit, entries: [LiveNode], gone: TimeSpan.Zero, countsAttempts: false);
        var db = kit.RawSrc;
        await AddReadByAsync(db, Stream, LiveNode);
        await db.StreamCreateConsumerGroupAsync(Stream, GoneNode, "0-0");
        kit.BeforeScript = (_, script) =>
        {
            if (script == MoveScripts.StreamGroupsDestroyScript)
            {
                db.StreamReadGroup(Stream, GoneNode, "c", ">");
            }
        };

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);

        (await db.StreamGroupInfoAsync(Stream)).Select(g => g.Name).Should().Contain(GoneNode);
    }

    [Fact]
    public async Task The_look_stops_at_the_first_stream_that_is_unavailable()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (gate, state) = await ReadyAsync(kit, entries: [LiveNode]);
        var drain = new InstanceStreamDrain(gate, _ => [Stream, "other"]);
        var reads = 0;
        kit.BeforeScript = (_, _) =>
        {
            reads++;
            throw new TimeoutException();
        };

        var list = new DrainNodeList(null, new HashSet<string>(), Fresh, Window);

        await drain.LookAsync(kit.Group, state, () => Task.FromResult<DrainNodeList?>(list), TestContext.Current.CancellationToken);

        reads.Should().Be(1);
    }

    [Fact]
    public async Task A_look_of_a_stopping_host_sends_no_command()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (gate, state) = await ReadyAsync(kit, entries: [LiveNode]);
        var drain = new InstanceStreamDrain(gate, _ => [Stream]);
        var reads = 0;
        kit.BeforeScript = (_, _) => reads++;
        using var stopped = new CancellationTokenSource();
        await stopped.CancelAsync();

        await FluentActions.Awaiting(() => drain.LookAsync(kit.Group, state, () => Task.FromResult<DrainNodeList?>(null), stopped.Token)).Should().ThrowAsync<OperationCanceledException>();

        reads.Should().Be(0);
    }

    [Fact]
    public async Task The_alert_prints_only_the_stream_when_the_groups_caught_up_before_it_was_read()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, "slow", "0-0");
        kit.BeforeScript = (_, script) =>
        {
            if (script == MoveScripts.StreamSnapshotScript)
            {
                db.StreamReadGroup(Stream, "slow", "c", ">", noAck: true);
            }
        };

        (await AlertAsync(gate, kit, state)).Should().Be(Stream);
    }

    [Fact]
    public async Task The_alert_is_raised_again_when_other_groups_hold_the_stream()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, abandonIdle: TimeSpan.Zero);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        string[] named = ["g1", "g2", "g3", "g4", "g5"];
        foreach (var name in named.Append("g6"))
        {
            await db.StreamCreateConsumerGroupAsync(Stream, name, "0-0");
        }

        await AlertAsync(gate, kit, state);
        kit.Time.Advance(TimeSpan.FromMinutes(2));
        await Retire(gate, kit, state);
        kit.Reports.Should().ContainSingle("the same groups hold the stream");

        foreach (var name in named)
        {
            (await gate.ApproveAbandonAsync(kit.Group, state, Stream, name, StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        }

        state = (await kit.ReadStateAsync())!;
        await Retire(gate, kit, state);
        kit.Reports.Should().ContainSingle("the alert waits for its interval");
        kit.Time.Advance(TimeSpan.FromMinutes(1));
        await Retire(gate, kit, state);

        kit.Reports.Should().HaveCount(2);
        kit.Reports[1].Detail.Should().StartWith($"{Stream} held by g6 (pending 0");
    }

    [Theory]
    [InlineData("absent")]
    [InlineData("left")]
    public async Task A_group_that_holds_nothing_is_kept_and_the_stream_retires_without_an_approval(string gone)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (gate, state) = gone == "left"
            ? await ReadyAsync(kit, departed: [GoneNode])
            : await ReadyAsync(kit, entries: [LiveNode], gone: TimeSpan.FromMilliseconds(-1));
        var db = kit.RawSrc;
        await AddReadByAsync(db, Stream, GoneNode);
        var destroys = 0;
        kit.BeforeScript = (_, script) => destroys += script == MoveScripts.StreamGroupsDestroyScript ? 1 : 0;

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);

        destroys.Should().Be(0);
    }

    [Theory]
    [InlineData("listed again")]
    [InlineData("unreadable")]
    public async Task An_absent_group_is_kept_when_the_node_list_read_before_the_delete_says(string second)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (_, state) = await ReadyAsync(kit);
        var reads = 0;
        var gate = GateOf(kit, () => ++reads == 1 ? Absent() : second == "unreadable" ? null : Absent(GoneNode));
        await HeldByAsync(kit.RawSrc, GoneNode);

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);

        (await kit.RawSrc.StreamGroupInfoAsync(Stream)).Should().ContainSingle();
        reads.Should().Be(2);
    }

    [Fact]
    public async Task A_pass_with_no_group_to_remove_reads_the_node_list_once()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (_, state) = await ReadyAsync(kit);
        var reads = 0;
        var gate = GateOf(kit, () =>
        {
            reads++;
            return Absent(GoneNode);
        });
        await HeldByAsync(kit.RawSrc, GoneNode);

        await Retire(gate, kit, state);

        reads.Should().Be(1);
    }

    [Theory]
    [InlineData(2L)]
    [InlineData(null)]
    public async Task An_absent_group_is_kept_when_the_lease_was_lost_or_taken_again_during_the_pass(long? after)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (_, state) = await ReadyAsync(kit);
        var reads = 0;
        long? term = 1;
        var gate = GateOf(
            kit,
            () =>
            {
                term = ++reads == 1 ? 1 : after;
                return Absent();
            },
            _ => term);
        await HeldByAsync(kit.RawSrc, GoneNode);

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained);

        (await kit.RawSrc.StreamGroupInfoAsync(Stream)).Should().ContainSingle();
    }

    [Fact]
    public async Task A_group_made_again_after_its_removal_waits_the_whole_window_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, entries: [LiveNode]);
        var db = kit.RawSrc;
        await HeldByAsync(db, GoneNode);
        await db.StreamCreateConsumerGroupAsync(Stream, LiveNode, "0-0");
        for (var minute = 0; minute <= 5; minute++)
        {
            await Retire(gate, kit, state);
            kit.Time.Advance(TimeSpan.FromMinutes(1));
        }

        (await db.StreamGroupInfoAsync(Stream)).Select(g => g.Name).Should().Equal(LiveNode);
        await db.StreamCreateConsumerGroupAsync(Stream, GoneNode, "0-0");

        await Retire(gate, kit, state);

        (await db.StreamGroupInfoAsync(Stream)).Should().HaveCount(2);
    }

    [Fact]
    public async Task More_departed_groups_than_one_call_takes_are_all_removed()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var names = Enumerable.Range(0, MoveScripts.MaxDrainMembers + 1).Select(i => $"urn:gone-{i}").ToArray();
        var (gate, state) = await ReadyAsync(kit, departed: names);
        var db = kit.RawSrc;
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, LiveNode, "0-0");
        await Task.WhenAll(names.Select(name => db.StreamCreateConsumerGroupAsync(Stream, name, "0-0")));

        await Retire(gate, kit, state);

        (await db.StreamGroupInfoAsync(Stream)).Select(g => g.Name).Should().Equal(LiveNode);
    }

    [Theory]
    [InlineData("NOPERM this user has no permissions to run the 'xinfo|consumers' command")]
    [InlineData("ERR Unknown subcommand or wrong number of arguments for 'CONSUMERS'")]
    [InlineData("ERR unknown command 'XINFO'")]
    public async Task A_denied_consumer_read_leaves_the_judgement_to_the_position(string refusal)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (gate, state) = await ReadyAsync(kit, entries: [LiveNode], gone: TimeSpan.Zero);
        await HeldByAsync(kit.RawSrc, GoneNode);
        kit.ConsumerReadFault = new RedisServerException(RedisErrorKind.None, CommandFlags.None, refusal);

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.NotDrained, "the only group is gone, so the entries wait for a discard");

        (await kit.RawSrc.StreamGroupInfoAsync(Stream)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_usable_discard_retires_the_stream_before_any_group_is_removed()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, entries: [LiveNode], gone: TimeSpan.Zero, countsAttempts: false);
        var db = kit.RawSrc;
        await HeldByAsync(db, GoneNode);
        await db.StreamAddAsync(Stream, "f", "2");
        await db.StreamReadGroupAsync(Stream, GoneNode, "c", ">", count: 1);
        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;

        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);

        (await db.KeyExistsAsync(Stream)).Should().BeFalse();
    }

    [Fact]
    public async Task The_alert_is_raised_again_when_the_last_group_is_gone()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (gate, state) = await ReadyAsync(kit);
        var db = kit.RawSrc;
        await HeldByAsync(db, "slow");
        kit.BeforeScript = (_, script) =>
        {
            if (script == MoveScripts.StreamSnapshotScript)
            {
                db.StreamReadGroup(Stream, "slow", "c", ">", noAck: true);
            }
        };
        (await AlertAsync(gate, kit, state)).Should().Be(Stream);
        kit.BeforeScript = null;
        await db.StreamDeleteConsumerGroupAsync(Stream, "slow");
        kit.Time.Advance(TimeSpan.FromMinutes(1));

        await Retire(gate, kit, state);

        kit.Reports.Should().HaveCount(2);
        kit.Reports[1].Detail.Should().Contain("only a discard");
    }

    [Fact]
    public async Task A_stream_left_undrained_alerts_once_after_the_wait()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        await kit.RawSrc.StreamAddAsync(Stream, "f", "1");

        await Retire(gate, kit, state);
        kit.Time.Advance(TimeSpan.FromMinutes(4));
        await Retire(gate, kit, state);
        kit.Reports.Should().BeEmpty();
        kit.Time.Advance(TimeSpan.FromMinutes(2));
        await Retire(gate, kit, state);
        await Retire(gate, kit, state);

        kit.Reports.Should().ContainSingle().Which.Should().Be((StreamDrainGate.DrainPendingAlert, $"{Stream} held by no consumer group: only a discard removes its entries"));
    }

    [Fact]
    public async Task A_wait_that_ended_with_the_move_does_not_count_towards_the_next_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        await kit.RawSrc.StreamAddAsync(Stream, "f", "1");

        await Retire(gate, kit, state);
        kit.Time.Advance(TimeSpan.FromMinutes(4));
        gate.Forget(kit.Group);
        kit.Time.Advance(TimeSpan.FromMinutes(2));
        await Retire(gate, kit, state);

        kit.Reports.Should().BeEmpty("the wait began again after the move ended");
    }

    [Fact]
    public void The_stream_approvals_have_confirm_texts_of_their_own()
    {
        ApprovalKinds.ConfirmTexts[ApprovalKinds.StreamGroupAbandon].Should().Be(StreamDrainGate.AbandonConfirmation);
        ApprovalKinds.ConfirmTexts[ApprovalKinds.StreamDrainDiscard].Should().Be(StreamDrainGate.DiscardConfirmation);
    }

    [Fact]
    public async Task A_mark_of_an_earlier_move_is_not_a_drain_of_this_one()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        await kit.RawDst.HashSetAsync(kit.StateKey, Mark(), $"6:fwd:{DrainSides.Old}:0");
        state = (await kit.ReadStateAsync())!;

        StreamDrainGate.IsDrained(state, Stream).Should().BeFalse("the mark is of move 6");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.Retired);
        StreamDrainGate.IsDrained((await kit.ReadStateAsync())!, Stream).Should().BeTrue();
    }

    [Fact]
    public async Task The_way_back_retires_the_stream_on_the_dst_and_marks_the_new_side()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse);
        await kit.RawDst.StreamAddAsync(stream, "f", "1");

        try
        {
            (await gate.RetireAsync(kit.Group, state, stream, TestContext.Current.CancellationToken)).Should().Be(StreamRetireOutcome.NotDrained, "no group has read it");
            await kit.RawDst.StreamCreateConsumerGroupAsync(stream, "a", StreamConstants.StreamStart);
            await kit.RawDst.StreamReadGroupAsync(stream, "a", "c", ">");
            await kit.RawDst.StreamAcknowledgeAsync(stream, "a", (await kit.RawDst.StreamRangeAsync(stream))[0].Id);

            (await gate.RetireAsync(kit.Group, state, stream, TestContext.Current.CancellationToken)).Should().Be(StreamRetireOutcome.Retired);
            (await kit.RawDst.HashGetAsync(kit.StateKey, $"sd:{stream}:{DrainSides.New}")).ToString().Should().Be($"{MoveId}:rev:{DrainSides.New}:0");
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync(stream);
        }
    }

    // A node that had not read the stamp of the way back at copied, or one of an earlier build, can write a retired stream again; it is drained again
    // before the step leaves, while a mark of the forward close still stands.
    [Fact]
    public async Task On_the_way_back_a_marked_stream_written_again_is_not_skipped_until_it_is_drained_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse);
        var drain = new InstanceStreamDrain(gate, _ => [stream]);

        try
        {
            (await drain.LeftAsync(kit.Group, state, TestContext.Current.CancellationToken)).Should().BeNull("an absent stream retires at once");
            var marked = (await kit.ReadStateAsync())!;
            StreamDrainGate.IsDrained(marked, stream).Should().BeTrue();

            await kit.RawDst.StreamAddAsync(stream, "f", "1");
            (await drain.LeftAsync(kit.Group, marked, TestContext.Current.CancellationToken)).Should().Be($"{stream}={StreamRetireOutcome.NotDrained}");

            await kit.RawDst.StreamCreateConsumerGroupAsync(stream, "a", StreamConstants.StreamStart);
            await kit.RawDst.StreamReadGroupAsync(stream, "a", "c", ">");
            await kit.RawDst.StreamAcknowledgeAsync(stream, "a", (await kit.RawDst.StreamRangeAsync(stream))[0].Id);
            (await drain.LeftAsync(kit.Group, marked, TestContext.Current.CancellationToken)).Should().BeNull();
            (await kit.RawDst.KeyExistsAsync(stream)).Should().BeFalse();
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync(stream);
        }
    }

    // An abandonment names a group by its position, and a subscriber can make a group of the same name again at 0-0 on a stream written again after
    // its retire: that group is live, so an approval of the earlier stream does not skip it, and none is taken for a stream already marked.
    [Fact]
    public async Task An_abandonment_approved_before_a_retire_does_not_skip_a_group_made_again_on_the_stream_written_after_it()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse);
        var drain = new InstanceStreamDrain(gate, _ => [stream]);
        var db = kit.RawDst;
        await AddReadByAsync(db, stream, "live");
        await db.StreamCreateConsumerGroupAsync(stream, "dead", "0-0");

        try
        {
            (await gate.ApproveAbandonAsync(kit.Group, state, stream, "dead", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
            (await drain.LeftAsync(kit.Group, (await kit.ReadStateAsync())!, TestContext.Current.CancellationToken)).Should().BeNull();
            (await db.KeyExistsAsync(stream)).Should().BeFalse();

            await db.StreamCreateConsumerGroupAsync(stream, "dead", "0-0", createStream: true);
            await AddReadByAsync(db, stream, "live");
            var marked = (await kit.ReadStateAsync())!;

            (await drain.LeftAsync(kit.Group, marked, TestContext.Current.CancellationToken)).Should().Be($"{stream}={StreamRetireOutcome.NotDrained}");
            (await db.StreamLengthAsync(stream)).Should().Be(1, "the group made again has not read the entry");
            (await gate.ApproveAbandonAsync(kit.Group, marked, stream, "dead", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.NotApplicable);
        }
        finally
        {
            await db.KeyDeleteAsync(stream);
        }
    }

    // A discard approval reads the counts and the last entry in one script: a stream deleted and written again in between cannot give it the
    // counts of one and the last entry of the other.
    [Fact]
    public async Task A_discard_approval_describes_one_stream_while_it_is_deleted_and_written_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"snap{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit);
        var field = $"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamDrainDiscard}:{stream}";
        const string Recreate = """
            redis.call('DEL', KEYS[1])
            for i = 1, tonumber(ARGV[1]) do redis.call('XADD', KEYS[1], ARGV[1] .. '-' .. i, 'f', 'v') end
            return 1
            """;
        await kit.RawSrc.ScriptEvaluateAsync(Recreate, [stream], [1]);
        using var stop = new CancellationTokenSource();
        async Task ChurnAsync()
        {
            for (var k = 0; !stop.IsCancellationRequested; k++)
            {
                await kit.RawSrc.ScriptEvaluateAsync(Recreate, [stream], [(k % 5) + 1]);
            }
        }

        var churn = Task.Run(ChurnAsync, TestContext.Current.CancellationToken);

        try
        {
            for (var n = 0; n < 300; n++)
            {
                (await gate.ApproveDiscardAsync(kit.Group, state, stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
                var parts = Approval.TryParse(ApprovalKinds.StreamDrainDiscard, (await kit.RawDst.HashGetAsync(kit.StateKey, field)).ToString())!.Evidence.Split(':');
                parts[2].Should().Be($"{parts[0]}-{parts[0]}", "the length and the last entry come from the same stream");
            }
        }
        finally
        {
            await stop.CancelAsync();
            await churn;
            await kit.RawSrc.KeyDeleteAsync(stream);
        }
    }

    // On Pub/Sub or with broadcast off a group has no stream key, and the leader gets no stream check, so the way back waits on nothing it cannot drain.
    [Fact]
    public async Task A_group_with_no_stream_key_gets_no_stream_check()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse);

        new InstanceStreamDrain(gate, _ => []).For(kit.Group, state, TestContext.Current.CancellationToken).Should().BeNull();
        new InstanceStreamDrain(gate, _ => [Stream]).For(kit.Group, state, TestContext.Current.CancellationToken).Should().NotBeNull();
    }

    // A subscriber that makes its consumer group again after a retire leaves an empty stream: deleting it on every pass would only send each node a
    // missed-event notice that clears its local tier.
    [Fact]
    public async Task On_the_way_back_a_marked_stream_made_again_empty_is_left_alone()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse);
        var drain = new InstanceStreamDrain(gate, _ => [stream]);

        try
        {
            (await drain.LeftAsync(kit.Group, state, TestContext.Current.CancellationToken)).Should().BeNull();
            var marked = (await kit.ReadStateAsync())!;
            await kit.RawDst.StreamCreateConsumerGroupAsync(stream, "a", "$", createStream: true);

            (await drain.LeftAsync(kit.Group, marked, TestContext.Current.CancellationToken)).Should().BeNull();
            (await kit.RawDst.KeyExistsAsync(stream)).Should().BeTrue("an empty stream holds nothing to drain");
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync(stream);
        }
    }

    // A discard is bound to the stream it inspected: one that is deleted and written again with the same counts needs consent of its own.
    [Fact]
    public async Task An_approved_discard_does_not_delete_a_stream_written_again_after_it()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse);
        var drain = new InstanceStreamDrain(gate, _ => [stream]);
        await kit.RawDst.StreamAddAsync(stream, "f", "1");

        try
        {
            (await gate.ApproveDiscardAsync(kit.Group, state, stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
            var approved = (await kit.ReadStateAsync())!;
            (await drain.LeftAsync(kit.Group, approved, TestContext.Current.CancellationToken)).Should().BeNull();
            (await kit.RawDst.KeyExistsAsync(stream)).Should().BeFalse();

            await kit.RawDst.StreamAddAsync(stream, "f", "2");
            var again = (await kit.ReadStateAsync())!;
            (await drain.LeftAsync(kit.Group, again, TestContext.Current.CancellationToken)).Should().Be($"{stream}={StreamRetireOutcome.NotDrained}", "the retire used the consent up");
            (await kit.RawDst.StreamLengthAsync(stream)).Should().Be(1, "the new entry is not read and has no consent");
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync(stream);
        }
    }
    [Fact]
    public async Task A_mark_of_the_forward_close_still_skips_its_stream()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"fwd{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit);
        var drain = new InstanceStreamDrain(gate, _ => [stream]);

        try
        {
            (await drain.LeftAsync(kit.Group, state, TestContext.Current.CancellationToken)).Should().BeNull();
            await kit.RawSrc.StreamAddAsync(stream, "f", "1");
            (await drain.LeftAsync(kit.Group, (await kit.ReadStateAsync())!, TestContext.Current.CancellationToken)).Should().BeNull("the forward close is unchanged");
        }
        finally
        {
            await kit.RawSrc.KeyDeleteAsync(stream);
        }
    }

    // The retire needs the stored acknowledgement of every node, so a pass held by a journal outage keeps it, with the stamp or on a later pass.
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task A_way_back_whose_acknowledgement_came_in_a_journal_outage_still_retires_its_streams_and_finishes(bool stamped, bool returns)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, _) = await ReadyAsync(kit, MoverPasses.Reverse);
        var drain = new InstanceStreamDrain(gate, _ => [stream]);
        await AddReadByAsync(kit.RawDst, stream, "live");
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.AllAck);
        var id = (await kit.ReadStateAsync())!.Id;
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ResidueId, id);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ResiduePrefix + "c1", 0);
        if (stamped)
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.WayBackSourceOnly, id);
        }

        try
        {
            var first = await PassAsync(outage: true);
            first.Kind.Should().Be(StepKind.None, "the outage holds the step");
            var second = await PassAsync(outage: !returns);
            (second.Spec?.Code).Should().Be("X10", string.Join(";", second.AlertList));
            (await kit.RawDst.KeyExistsAsync(stream)).Should().BeFalse();
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync(stream);
        }

        // One pass of the leader: the plan of the state as it is stored, and the side effects the driver writes for it.
        async Task<StepPlan> PassAsync(bool outage)
        {
            var state = (await kit.ReadStateAsync())! with { ContractJournalUnavailable = outage };
            IReadOnlyList<NodeAdvert> nodes = [PlannerKit.Advert("n1", ca: "c1", acks: state, group: kit.Group)];
            var mover = new FakeMoverStatus { Report = FakeMoverStatus.Drained(0, ("c1", 0)), Inventory = new Dictionary<string, long> { ["c1"] = 0 } };
            var input = PlannerKit.Input(state, nodes, mover: mover) with
            {
                Group = kit.Group,
                Facts = new FakeGroupFacts { OnInstances = true },
                SourceAdvertised = nodes,
                StreamsLeft = drain.For(kit.Group, state, TestContext.Current.CancellationToken),
            };
            var plan = await StepPlanner.DecideAsync(input, PlannerKit.Defaults);
            var scripts = kit.Placement.WitnessScripts(RecordSide.Dst);
            if (plan.AllAck)
            {
                await scripts.AllAckAsync(kit.StateKey, state.Id);
            }

            if (plan.FieldList.Count > 0)
            {
                await scripts.FieldsAsync(kit.StateKey, state.Id, plan.FieldList, []);
            }

            return plan;
        }
    }

    // Trimmed entries leave their deliveries pending: such a stream has no entry, but a consumer may still handle what it read.
    [Fact]
    public async Task On_the_way_back_a_marked_stream_with_no_entry_waits_for_its_pending_deliveries()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse);
        var drain = new InstanceStreamDrain(gate, _ => [stream]);

        try
        {
            (await drain.LeftAsync(kit.Group, state, TestContext.Current.CancellationToken)).Should().BeNull();
            var marked = (await kit.ReadStateAsync())!;
            var id = await kit.RawDst.StreamAddAsync(stream, "f", "1");
            await kit.RawDst.StreamCreateConsumerGroupAsync(stream, "a", "0-0");
            await kit.RawDst.StreamReadGroupAsync(stream, "a", "c", ">");
            await kit.RawDst.StreamTrimAsync(stream, 0);
            (await kit.RawDst.StreamLengthAsync(stream)).Should().Be(0);

            (await drain.LeftAsync(kit.Group, marked, TestContext.Current.CancellationToken)).Should().Be($"{stream}={StreamRetireOutcome.NotDrained}");

            await kit.RawDst.StreamAcknowledgeAsync(stream, "a", id);
            (await drain.LeftAsync(kit.Group, marked, TestContext.Current.CancellationToken)).Should().BeNull();
            (await kit.RawDst.KeyExistsAsync(stream)).Should().BeTrue("a stream with nothing left is not deleted on every pass");

            await kit.RawDst.KeyDeleteAsync(stream);
            await kit.RawDst.StringSetAsync(stream, "x");
            (await drain.LeftAsync(kit.Group, marked, TestContext.Current.CancellationToken)).Should().Be($"{stream}={InstanceStreamDrain.Unavailable}", "an unreadable stream waits");
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync(stream);
        }
    }

    // The last entry id does not tell two streams apart when the writer picks the ids, or adds both in one millisecond. The approval is used up by the
    // retire, also when the leader stops between the delete and its mark, and when the stream drained and needed no discard.
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task An_approved_discard_does_not_cover_a_stream_made_again_with_the_same_entry_id_and_counts(bool markLost, bool drained)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse);
        var drain = new InstanceStreamDrain(gate, _ => [stream]);
        async Task WriteAsync()
        {
            await kit.RawDst.StreamAddAsync(stream, "f", "v", messageId: "5-1");
            await kit.RawDst.StreamCreateConsumerGroupAsync(stream, "a", "0-0");
        }

        await WriteAsync();

        try
        {
            (await gate.ApproveDiscardAsync(kit.Group, state, stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);

            // A pass that read the state before the approval was stored retires a drained stream without it.
            var read = drained ? state : (await kit.ReadStateAsync())!;
            if (drained)
            {
                await kit.RawDst.StreamReadGroupAsync(stream, "a", "c", ">");
                await kit.RawDst.StreamAcknowledgeAsync(stream, "a", "5-1");
            }

            if (markLost)
            {
                await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.MoveId, "8");
            }

            (await drain.LeftAsync(kit.Group, read, TestContext.Current.CancellationToken)).Should().Be(markLost ? $"{stream}={StreamRetireOutcome.StateMoved}" : null);
            (await kit.RawDst.KeyExistsAsync(stream)).Should().BeFalse();
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.MoveId, MoveId);

            await WriteAsync();
            var again = (await kit.ReadStateAsync())!;
            StreamDrainGate.IsDrained(again, stream).Should().Be(!markLost);
            (await drain.LeftAsync(kit.Group, again, TestContext.Current.CancellationToken)).Should().Be($"{stream}={(markLost ? StreamRetireOutcome.DiscardVoid : StreamRetireOutcome.NotDrained)}");
            (await kit.RawDst.StreamLengthAsync(stream)).Should().Be(1, "the new entry is not read and has no consent");

            (await gate.ApproveDiscardAsync(kit.Group, again, stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
            (await drain.LeftAsync(kit.Group, (await kit.ReadStateAsync())!, TestContext.Current.CancellationToken)).Should().BeNull("a new consent covers the new stream");
        }
        finally
        {
            await kit.RawDst.KeyDeleteAsync(stream);
        }
    }

    // What an operator inspects is what the approval stores, also for a stream written again after its retire, where no abandonment counts.
    [Fact]
    public async Task An_inspection_of_a_stream_written_again_shows_the_pending_count_a_discard_approves()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var stream = $"back{Guid.NewGuid():N}";
        var (gate, state) = await ReadyAsync(kit, MoverPasses.Reverse, abandonIdle: TimeSpan.Zero);
        var drain = new InstanceStreamDrain(gate, _ => [stream]);
        var db = kit.RawDst;
        async Task DeliverAsync()
        {
            await db.StreamAddAsync(stream, "f", "v", messageId: "5-1");
            await db.StreamCreateConsumerGroupAsync(stream, "dead", "0-0");
            await db.StreamReadGroupAsync(stream, "dead", "c", ">");
        }

        await DeliverAsync();
        await db.StreamCreateConsumerGroupAsync(stream, "live", "0-0");
        await db.StreamReadGroupAsync(stream, "live", "c", ">");

        try
        {
            (await gate.ApproveAbandonAsync(kit.Group, state, stream, "dead", StreamDrainGate.AbandonConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
            var approved = (await kit.ReadStateAsync())!;
            await db.StreamAcknowledgeAsync(stream, "live", "5-1");
            (await drain.LeftAsync(kit.Group, approved, TestContext.Current.CancellationToken)).Should().BeNull();

            await DeliverAsync();
            var marked = (await kit.ReadStateAsync())!;
            var shown = await gate.InspectAsync(marked, stream);
            shown.Should().Be(new StreamDrainCounts(1, 1));

            (await gate.ApproveDiscardAsync(kit.Group, marked, stream, StreamDrainGate.DiscardConfirmation, Operator, TestContext.Current.CancellationToken)).Should().Be(ApproveResult.Stored);
            var field = $"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamDrainDiscard}:{stream}";
            Approval.TryParse(ApprovalKinds.StreamDrainDiscard, (await db.HashGetAsync(kit.StateKey, field)).ToString())!.Evidence.Should().Be($"{shown.Length}:{shown.Pending}:5-1");
        }
        finally
        {
            await db.KeyDeleteAsync(stream);
        }
    }

    // An entry the consumer group reads and acknowledges, made with the group when it does not exist yet.
    private static DrainNodeList Absent(params string[] listed) => new(null, listed.Append(LiveNode).ToHashSet(StringComparer.Ordinal), Fresh, TimeSpan.Zero);

    // A gate that judges by position only, with a window of zero.
    private static StreamDrainGate GateOf(TwoServerKit kit, Func<DrainNodeList?> nodes, Func<string, long?>? term = null) =>
        new(kit.Placement, kit.Time, nodeList: _ => Task.FromResult(nodes()), countsAttempts: _ => false, leaderTerm: term);

    // One entry, and a group that was not given it.
    private static async Task HeldByAsync(IDatabase db, string consumerGroup)
    {
        await db.StreamAddAsync(Stream, "f", "1");
        await db.StreamCreateConsumerGroupAsync(Stream, consumerGroup, "0-0");
    }

    private static async Task AddReadByAsync(IDatabase db, string stream, string consumerGroup)
    {
        await db.StreamAddAsync(stream, "f", "1");
        if (!(await db.StreamGroupInfoAsync(stream)).Any(g => g.Name == consumerGroup))
        {
            await db.StreamCreateConsumerGroupAsync(stream, consumerGroup, "0-0");
        }

        foreach (var entry in await db.StreamReadGroupAsync(stream, consumerGroup, "c", ">"))
        {
            await db.StreamAcknowledgeAsync(stream, consumerGroup, entry.Id);
        }
    }

    // The group reads the next entries and acknowledges them.
    private static async Task ReadAsync(IDatabase db, string consumerGroup, int count)
    {
        foreach (var entry in await db.StreamReadGroupAsync(Stream, consumerGroup, "c", ">", count: count))
        {
            await db.StreamAcknowledgeAsync(Stream, consumerGroup, entry.Id);
        }
    }

    // The detail of the alert that a stream left undrained raises after the wait.
    private static async Task<string> AlertAsync(StreamDrainGate gate, TwoServerKit kit, StateRecord state)
    {
        await Retire(gate, kit, state);
        kit.Time.Advance(TimeSpan.FromMinutes(6));
        await Retire(gate, kit, state);
        return kit.Reports.Should().ContainSingle().Which.Detail;
    }

    private static Task<StreamRetireOutcome> Retire(StreamDrainGate gate, TwoServerKit kit, StateRecord state) =>
        gate.RetireAsync(kit.Group, state, Stream, TestContext.Current.CancellationToken);

    private static string Mark() => $"sd:{Stream}:{DrainSides.Old}";

    // A copied move with every node acknowledged: the state on the Dst and the control record of the drained side, with one identity.
    private static async Task<(StreamDrainGate Gate, StateRecord State)> ReadyAsync(TwoServerKit kit, string direction = MoverPasses.Forward, TimeSpan? abandonIdle = null, string[]? departed = null, bool listed = false, StreamMoveHold? hold = null, string[]? entries = null, TimeSpan? gone = null, bool countsAttempts = true)
    {
        var seeded = await kit.SeedAsync();
        HashEntry[] state =
        [
            new(StateFields.State, KeyMoveStates.Copied),
            new(StateFields.Direction, direction),
            new(StateFields.NPop, 1),
            new(StateFields.MoveId, MoveId),
            new(StateFields.AllAck, seeded.Id),
        ];
        await kit.RawDst.HashSetAsync(kit.StateKey, state);
        var side = direction == MoverPasses.Forward ? RecordSide.Src : RecordSide.Dst;
        var database = side == RecordSide.Src ? kit.RawSrc : kit.RawDst;
        HashEntry[] control = [new(StateFields.Id, seeded.Id), new(StateFields.Durable, "1"), new(StateFields.RecordNPop, "1"), new(StateFields.Direction, direction), new(StateFields.State, KeyMoveStates.Copied)];
        await database.HashSetAsync(side == RecordSide.Src ? kit.SrcRecord : kit.DstRecord, control);
        var gate = new StreamDrainGate(kit.Placement, kit.Time, (code, detail) => kit.Reports.Add((code, detail)), abandonIdle: abandonIdle, nodeList: departed is null && !listed && entries is null ? null : _ => Task.FromResult<DrainNodeList?>(new DrainNodeList(departed, entries?.ToHashSet(StringComparer.Ordinal), Fresh, gone ?? Window)), hold: hold, countsAttempts: _ => countsAttempts);
        return (gate, (await kit.ReadStateAsync())!);
    }
}
