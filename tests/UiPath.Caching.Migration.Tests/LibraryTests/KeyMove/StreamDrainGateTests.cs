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
        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator)).Should().Be(ApproveResult.Stored);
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
        await FluentActions.Awaiting(() => gate.ApproveAbandonAsync(kit.Group, state, Stream, "dead", "wrong", Operator)).Should().ThrowAsync<ArgumentException>();
        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "dead", StreamDrainGate.AbandonConfirmation, Operator)).Should().Be(ApproveResult.Stored);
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

        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "busy", StreamDrainGate.AbandonConfirmation, Operator)).Should().Be(ApproveResult.NotApplicable, "its consumer read just now");
        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "nobody", StreamDrainGate.AbandonConfirmation, Operator)).Should().Be(ApproveResult.NotApplicable, "no such group");
        (await gate.ApproveAbandonAsync(kit.Group, state with { AllAck = string.Empty }, Stream, "busy", StreamDrainGate.AbandonConfirmation, Operator)).Should().Be(ApproveResult.NotApplicable);
    }

    [Fact]
    public async Task A_wrong_confirm_text_is_refused_before_anything_is_read()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);

        await FluentActions.Awaiting(() => gate.ApproveAbandonAsync(kit.Group, state, Stream, "nobody", "wrong", Operator)).Should().ThrowAsync<ArgumentException>("the text is checked before the group is looked up");
        await FluentActions.Awaiting(() => gate.ApproveDiscardAsync(kit.Group, state with { AllAck = string.Empty }, Stream, "wrong", Operator)).Should().ThrowAsync<ArgumentException>();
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
        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "slow", StreamDrainGate.AbandonConfirmation, Operator)).Should().Be(ApproveResult.Stored);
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

    [Theory]
    [InlineData(KeyMoveStates.Off)]
    [InlineData(KeyMoveStates.Done)]
    public async Task A_move_that_ended_resets_the_node_list_of_the_hold(string ended)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var hold = new StreamMoveHold();
        var (gate, state) = await ReadyAsync(kit, departed: [GoneNode], hold: hold);
        hold.Update(kit.Group, state, [Stream]);
        hold.UpdateDeparted([GoneNode]);

        (await Retire(gate, kit, state with { State = ended })).Should().Be(StreamRetireOutcome.NotReady);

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
        (await gate.ApproveAbandonAsync(kit.Group, state, Stream, "dead", StreamDrainGate.AbandonConfirmation, Operator)).Should().Be(ApproveResult.Stored);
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
        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator)).Should().Be(ApproveResult.Stored);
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
        (await gate.ApproveAbandonAsync(kit.Group, state, "orders/b", "g", StreamDrainGate.AbandonConfirmation, Operator)).Should().Be(ApproveResult.Stored);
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

        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator)).Should().Be(ApproveResult.Stored);
        state = (await kit.ReadStateAsync())!;
        await db.StreamAddAsync(Stream, "f", "2");
        (await Retire(gate, kit, state)).Should().Be(StreamRetireOutcome.DiscardVoid);
        (await db.KeyExistsAsync(Stream)).Should().BeTrue();

        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator)).Should().Be(ApproveResult.Stored);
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
        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator)).Should().Be(ApproveResult.Stored);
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

        (await gate.ApproveDiscardAsync(kit.Group, state, Stream, StreamDrainGate.DiscardConfirmation, Operator)).Should().Be(ApproveResult.NotApplicable);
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

        kit.Reports.Should().ContainSingle().Which.Should().Be((StreamDrainGate.DrainPendingAlert, Stream));
    }

    [Fact]
    public async Task A_wait_that_ended_with_the_move_does_not_count_towards_the_next_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (gate, state) = await ReadyAsync(kit);
        await kit.RawSrc.StreamAddAsync(Stream, "f", "1");

        await Retire(gate, kit, state);
        kit.Time.Advance(TimeSpan.FromMinutes(4));
        await Retire(gate, kit, state with { State = KeyMoveStates.Done });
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
            (await gate.ApproveAbandonAsync(kit.Group, state, stream, "dead", StreamDrainGate.AbandonConfirmation, Operator)).Should().Be(ApproveResult.Stored);
            (await drain.LeftAsync(kit.Group, (await kit.ReadStateAsync())!, TestContext.Current.CancellationToken)).Should().BeNull();
            (await db.KeyExistsAsync(stream)).Should().BeFalse();

            await db.StreamCreateConsumerGroupAsync(stream, "dead", "0-0", createStream: true);
            await AddReadByAsync(db, stream, "live");
            var marked = (await kit.ReadStateAsync())!;

            (await drain.LeftAsync(kit.Group, marked, TestContext.Current.CancellationToken)).Should().Be($"{stream}={StreamRetireOutcome.NotDrained}");
            (await db.StreamLengthAsync(stream)).Should().Be(1, "the group made again has not read the entry");
            (await gate.ApproveAbandonAsync(kit.Group, marked, stream, "dead", StreamDrainGate.AbandonConfirmation, Operator)).Should().Be(ApproveResult.NotApplicable);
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
                (await gate.ApproveDiscardAsync(kit.Group, state, stream, StreamDrainGate.DiscardConfirmation, Operator)).Should().Be(ApproveResult.Stored);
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
            (await gate.ApproveDiscardAsync(kit.Group, state, stream, StreamDrainGate.DiscardConfirmation, Operator)).Should().Be(ApproveResult.Stored);
            var approved = (await kit.ReadStateAsync())!;
            (await drain.LeftAsync(kit.Group, approved, TestContext.Current.CancellationToken)).Should().BeNull();
            (await kit.RawDst.KeyExistsAsync(stream)).Should().BeFalse();

            await kit.RawDst.StreamAddAsync(stream, "f", "2");
            var again = (await kit.ReadStateAsync())!;
            (await drain.LeftAsync(kit.Group, again, TestContext.Current.CancellationToken)).Should().Be($"{stream}={StreamRetireOutcome.DiscardVoid}");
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
    // An entry the consumer group reads and acknowledges, made with the group when it does not exist yet.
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

    private static Task<StreamRetireOutcome> Retire(StreamDrainGate gate, TwoServerKit kit, StateRecord state) =>
        gate.RetireAsync(kit.Group, state, Stream, TestContext.Current.CancellationToken);

    private static string Mark() => $"sd:{Stream}:{DrainSides.Old}";

    // A copied move with every node acknowledged: the state on the Dst and the control record of the drained side, with one identity.
    private static async Task<(StreamDrainGate Gate, StateRecord State)> ReadyAsync(TwoServerKit kit, string direction = MoverPasses.Forward, TimeSpan? abandonIdle = null, string[]? departed = null, bool listed = false, StreamMoveHold? hold = null)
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
        var gate = new StreamDrainGate(kit.Placement, kit.Time, (code, detail) => kit.Reports.Add((code, detail)), abandonIdle: abandonIdle, departedNodes: departed is null && !listed ? null : _ => Task.FromResult<IReadOnlyCollection<string>?>(departed), hold: hold);
        return (gate, (await kit.ReadStateAsync())!);
    }
}
