using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

/// <summary>The recorded state of a group's key move as an input of its cutover: anything but off keeps the group on the library path, whatever the settings say.</summary>
public sealed class CutoverKeyMoveTests : RouterTestBase
{
    private static readonly TimeSpan RefreshInterval = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan AlertAfter = TimeSpan.FromSeconds(60);

    private readonly FakeCutoverStore _store = new();
    private readonly FakeMoveRecord _move = new();
    private readonly ConcurrentQueue<KeyMoveAlert> _alerts = new();
    private bool _cutOver;
    private long _epoch;

    public static TheoryData<string, string> StagesOfAMove => new()
    {
        { KeyMoveStates.Preparing, "fwd" },
        { KeyMoveStates.Switching, "fwd" },
        { KeyMoveStates.Copying, "fwd" },
        { KeyMoveStates.Copied, "fwd" },
        { KeyMoveStates.Done, "fwd" },
        { KeyMoveStates.Preparing, "rev" },
        { KeyMoveStates.Copying, "rev" },
        { KeyMoveStates.Copied, "rev" },
    };

    [Theory]
    [MemberData(nameof(StagesOfAMove))]
    public async Task A_group_whose_key_move_is_not_at_off_never_takes_the_source_with_its_cutover_setting_off(string state, string direction)
    {
        _move.Record = Record(state, direction);
        var node = Node();
        await SettledAsync(node);

        await node.Cache.TryGetAsync("a", Ct);
        var write = await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        await node.Cache.RemoveAsync("a", Ct);

        write.Should().Be(WriteOutcome.Committed);
        AssertNoSourceCall(node);
        node.LibraryBackend.Writes.Should().Be(1);
    }

    [Fact]
    public async Task A_state_that_is_written_but_not_durable_yet_keeps_the_group_off_the_source()
    {
        _move.Record = Record(KeyMoveStates.Preparing) with { Durable = false };
        var node = Node();
        await SettledAsync(node);

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);

        AssertNoSourceCall(node);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_state_record_that_cannot_be_read_at_the_start_leaves_the_calls_unanswered(bool unparsable)
    {
        _move.Failure = unparsable ? new FormatException("The state hash holds no readable identity.") : new RedisException("down");
        var node = Node();
        node.EvaluateCutovers();

        (await node.Core.Cutovers!.RefreshAsync(Ct)).Should().BeFalse("the next pass tries again");

        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.NotSent);
        (await node.Cache.TryGetAsync("k", Ct)).Should().BeNull();
        AssertNoSourceCall(node);
        (node.LibraryBackend.Reads, node.LibraryBackend.Writes).Should().Be((0, 0), "the group may be at off, where the setting decides");
    }

    [Fact]
    public async Task A_state_record_that_stops_answering_keeps_what_the_group_had_until_the_last_read_is_too_old()
    {
        _move.Record = Record(KeyMoveStates.Off);
        var node = Node();
        await SettledAsync(node);
        _move.Failure = new RedisException("down");

        (await node.Core.Cutovers!.RefreshAsync(Ct)).Should().BeFalse();
        await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        node.SourceBackend.Writes.Should().Be(1, "the last read said off and is recent enough");

        Clock.Advance(node.Core.Cutovers.StateValidity + TimeSpan.FromSeconds(1));
        (await node.Core.Cutovers.RefreshAsync(Ct)).Should().BeFalse("the switch record still answers, and that is not enough");
        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.NotSent);
        node.SourceBackend.Writes.Should().Be(1);
    }

    [Fact]
    public async Task A_group_on_the_library_path_for_its_move_stays_there_while_the_record_does_not_answer()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var node = Node();
        await SettledAsync(node);
        _move.Failure = new FormatException("The state hash holds no readable identity.");
        Clock.Advance(node.Core.Cutovers!.StateValidity + TimeSpan.FromSeconds(1));

        (await node.Core.Cutovers.RefreshAsync(Ct)).Should().BeFalse();

        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.Committed);
        AssertNoSourceCall(node);
    }

    // The other nodes keep following the stage they last read, so a lost record is no way back to the source.
    [Fact]
    public async Task A_state_record_that_is_lost_does_not_open_the_source_of_a_group_that_was_held()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var node = Node();
        await SettledAsync(node);
        _move.Record = null;

        await node.Core.Cutovers!.RefreshAsync(Ct);
        await node.Core.Cutovers.RefreshAsync(Ct);

        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.Committed);
        AssertNoSourceCall(node);
    }

    // A Redis restored to an older copy shows an off that is long over; the key move itself refuses such a record.
    [Theory]
    [InlineData(1)]
    [InlineData(0)]
    public async Task A_state_record_older_than_the_one_already_seen_releases_nothing(long epochsBack)
    {
        var done = Record(KeyMoveStates.Done);
        _move.Record = done;
        var node = Node();
        await SettledAsync(node);

        _move.Record = Record(KeyMoveStates.Off, "none") with { Ep = done.Ep - epochsBack };
        (await node.Core.Cutovers!.RefreshAsync(Ct)).Should().BeFalse("such a record says nothing about the stage");
        (await node.Core.Cutovers.RefreshAsync(Ct)).Should().BeFalse();
        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.Committed);
        AssertNoSourceCall(node);

        // As a forced initialization writes it: at off, above every epoch a node acted on.
        _move.Record = Record(KeyMoveStates.Off, "none") with { Ep = done.Ep + 1000 };
        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        node.SourceBackend.Writes.Should().Be(1);
    }

    // The group is listed before its record is created, and the source serves it until the cutover.
    [Fact]
    public async Task A_listed_group_with_no_record_yet_and_its_setting_off_is_served_by_the_source_on_a_fresh_node()
    {
        _move.Record = null;
        var node = Node();
        await SettledAsync(node);

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);

        node.SourceBackend.Writes.Should().Be(1);
        _alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task Back_at_off_the_source_is_used_again_only_after_a_read_that_began_after_the_release()
    {
        _move.Record = Record(KeyMoveStates.Copied, "rev");
        var node = Node();
        await SettledAsync(node);
        CutoverTests.Tokens(node.Core.Cutovers!).Should().Contain("cut=g");
        _move.Record = Record(KeyMoveStates.Off, "none");

        await node.Core.Cutovers!.RefreshAsync(Ct);

        CutoverTests.Tokens(node.Core.Cutovers).Should().NotContain("cut=g", "the withdrawal is told at once");
        (await node.Cache.SetAsync("k", new Item("early"), default, Ct)).Should().Be(WriteOutcome.NotSent, "a peer may have recorded a switch on the acknowledgement");
        AssertNoSourceCall(node);

        await node.Core.Cutovers.RefreshAsync(Ct);

        await node.Cache.SetAsync("k", new Item("late"), default, Ct);
        node.SourceBackend.Writes.Should().Be(1, "at off the setting decides again");
        _store.Log.Where(entry => entry.StartsWith("publish", StringComparison.Ordinal)).Should().Equal(["publish:g:0"], "its setting was off all the time, so the node never agreed to a switch");
    }

    [Fact]
    public async Task A_release_wakes_the_pass_that_confirms_it()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var node = Node();
        await SettledAsync(node);
        node.Core.Cutovers!.Start();
        await PollAsync(node);
        _move.Record = Record(KeyMoveStates.Off, "none");
        await node.Core.Cutovers.RefreshAsync(Ct);

        await PollAsync(node);

        node.Core.CutoverFor("g")!.StateKnown(node.Core.Clock, node.Core.Cutovers.StateValidity).Should().BeTrue("one poll is enough, with no wait for the refresh interval");
    }

    // The group was never acknowledged, but the move held it as much as an acknowledged one.
    [Fact]
    public async Task A_release_waits_for_its_confirmation_also_while_an_old_call_to_the_source_still_runs()
    {
        _move.Record = Record(KeyMoveStates.Off);
        var node = Node();
        await SettledAsync(node);
        var release = new TaskCompletionSource();
        node.SourceBackend.InFlight = _ => release.Task;
        var inFlight = node.Cache.TryCreateAsync("k", new Item("created"), default, Ct).AsTask();
        await UntilAsync(() => node.SourceBackend.Creates == 1);
        node.SourceBackend.InFlight = null;
        _move.Record = Record(KeyMoveStates.Preparing);
        await node.Core.Cutovers!.RefreshAsync(Ct);
        var acked = node.Core.CutoverFor("g")!.Acked;

        _move.Record = Record(KeyMoveStates.Off, "none");
        await node.Core.Cutovers.RefreshAsync(Ct);
        var early = await node.Cache.SetAsync("other", new Item("early"), default, Ct);
        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Cache.SetAsync("other", new Item("late"), default, Ct);
        release.SetResult();
        await inFlight;

        acked.Should().BeFalse("the old call still ran");
        early.Should().Be(WriteOutcome.NotSent, "the read that found the release began before it");
        node.SourceBackend.Writes.Should().Be(1);
    }

    // A record that is gone does not say that the move is still at off.
    [Fact]
    public async Task A_release_is_not_confirmed_by_a_state_record_that_is_gone()
    {
        _move.Record = Record(KeyMoveStates.Copied, "rev");
        var node = Node();
        await SettledAsync(node);
        var off = Record(KeyMoveStates.Off, "none");
        _move.Record = off;
        await node.Core.Cutovers!.RefreshAsync(Ct);
        _move.Record = null;

        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Core.Cutovers.RefreshAsync(Ct);

        (await node.Cache.SetAsync("k", new Item("early"), default, Ct)).Should().Be(WriteOutcome.NotSent);
        AssertNoSourceCall(node);

        _move.Record = off;
        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Cache.SetAsync("k", new Item("late"), default, Ct);
        node.SourceBackend.Writes.Should().Be(1);

        _move.Record = null;
        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Cache.SetAsync("k", new Item("later"), default, Ct);
        node.SourceBackend.Writes.Should().Be(2, "a confirmed release stands when the record is lost after it");
    }

    // The state is written off before it is durable, and a failover can still undo it.
    [Fact]
    public async Task The_way_back_to_off_releases_the_group_only_once_it_is_durable()
    {
        var copiedBack = Record(KeyMoveStates.Copied, "rev");
        _move.Record = copiedBack;
        var node = Node();
        await SettledAsync(node);
        var off = Record(KeyMoveStates.Off, "none") with { Prev = StateRecord.FormatPrev(copiedBack.State, copiedBack.Direction, copiedBack.NPop, copiedBack.Ep, copiedBack.Id) };

        _move.Record = off with { Durable = false };
        await node.Core.Cutovers!.RefreshAsync(Ct);
        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        AssertNoSourceCall(node);

        _move.Record = off;
        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        node.SourceBackend.Writes.Should().Be(1);
    }

    [Fact]
    public async Task A_first_off_that_is_not_durable_yet_holds_no_group()
    {
        _move.Record = Record(KeyMoveStates.Off, "none") with { Durable = false, Prev = StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, 1, "id") };
        var node = Node();
        await SettledAsync(node);

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);

        node.SourceBackend.Writes.Should().Be(1);
    }

    [Fact]
    public async Task A_setting_that_is_turned_off_during_a_move_opens_no_source()
    {
        _cutOver = true;
        _move.Record = Record(KeyMoveStates.Copying);
        var node = Node();
        await SettledAsync(node);

        _cutOver = false;
        node.EvaluateCutovers();

        CutoverTests.Tokens(node.Core.Cutovers!).Should().Contain("cut=g", "the node still cannot reach the source");
        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.Committed);
        AssertNoSourceCall(node);
    }

    [Fact]
    public async Task A_setting_that_is_turned_off_before_the_node_saw_the_move_begin_opens_no_source_in_between()
    {
        _cutOver = true;
        _move.Record = Record(KeyMoveStates.Off);
        var node = Node();
        await SettledAsync(node);
        _move.Record = Record(KeyMoveStates.Preparing);

        _cutOver = false;
        node.EvaluateCutovers();
        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.NotSent);

        await node.Core.Cutovers!.RefreshAsync(Ct);
        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.Committed);
        AssertNoSourceCall(node);
    }

    // The state was read before the setting was turned off, so it cannot tell whether a move began on the acknowledgement since.
    [Fact]
    public async Task A_state_read_that_began_before_the_setting_was_turned_off_does_not_open_the_source()
    {
        _cutOver = true;
        _move.Record = Record(KeyMoveStates.Off);
        var node = Node();
        await SettledAsync(node);
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _move.Gate = answer.Task;
        var pass = node.Core.Cutovers!.RefreshAsync(Ct);
        pass.IsCompleted.Should().BeFalse("the pass waits for the state record");

        _cutOver = false;
        node.EvaluateCutovers();
        answer.SetResult();
        await pass;

        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.NotSent);
        await node.Core.Cutovers.RefreshAsync(Ct);
        await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        node.SourceBackend.Writes.Should().Be(1);
    }

    [Fact]
    public async Task A_call_that_took_the_source_before_the_move_was_seen_holds_the_acknowledgement_until_it_ends()
    {
        _move.Record = Record(KeyMoveStates.Off);
        var node = Node();
        await SettledAsync(node);
        var release = new TaskCompletionSource();
        node.SourceBackend.InFlight = _ => release.Task;
        var inFlight = node.Cache.TryCreateAsync("k", new Item("created"), default, Ct).AsTask();
        await UntilAsync(() => node.SourceBackend.Creates == 1);

        _move.Record = Record(KeyMoveStates.Preparing);
        await node.Core.Cutovers!.RefreshAsync(Ct);

        node.Core.CutoverFor("g")!.Applied.Should().BeTrue();
        CutoverTests.Tokens(node.Core.Cutovers).Should().NotContain("cut=g", "a create that started on the source is still running");

        node.SourceBackend.InFlight = null;
        release.SetResult();
        await inFlight;
        node.EvaluateCutovers();
        await node.Core.Cutovers.RefreshAsync(Ct);
        CutoverTests.Tokens(node.Core.Cutovers).Should().Contain("cut=g", "the node cannot reach the source any more, whatever its setting says");
    }

    [Fact]
    public async Task A_fill_whose_factory_ran_while_the_move_was_seen_goes_to_the_library()
    {
        _move.Record = Record(KeyMoveStates.Off);
        var node = Node();
        await SettledAsync(node);
        var entered = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        var fill = node.Cache.GetOrAddAsync("k", async _ => { entered.SetResult(); await release.Task; return new Item("made"); }, default, Ct).AsTask();
        await entered.Task.WaitAsync(Ct);

        _move.Record = Record(KeyMoveStates.Preparing);
        await node.Core.Cutovers!.RefreshAsync(Ct);
        release.SetResult();

        (await fill).Should().Be(new Item("made"));
        node.SourceBackend.Writes.Should().Be(0);
        node.LibraryBackend.Writes.Should().Be(1);
    }

    [Fact]
    public async Task The_bypass_setting_does_not_open_the_source_of_a_group_whose_move_is_done()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var node = Node(bypass: TestFlag.On);
        await SettledAsync(node);

        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.Committed);

        AssertNoSourceCall(node);
    }

    [Fact]
    public async Task A_node_that_starts_with_the_bypass_setting_on_still_starts_the_library_for_a_group_whose_move_is_done()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var node = NewNode(useLibrary: _ => false, bypass: TestFlag.On, cutoverWhen: _ => false, cutoverStore: _store, moves: Moves(), lazyLibrary: () => Parts(new FakeMigrationCache(Clock)));

        await UntilAsync(() => node.Core.LibraryStarted);

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        AssertNoSourceCall(node);
    }

    [Fact]
    public async Task A_move_records_no_switch_and_opens_no_format_gate()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var cutovers = Coordinator(format: _ => "messagepack");
        _store.Nodes.Add(CutoverTests.Router("n1", "cut=g", "ap=app"));
        var group = cutovers.GroupFor("g");
        cutovers.EvaluateCutovers();
        cutovers.Want(group, true);

        await cutovers.RefreshAsync(Ct);
        await cutovers.RefreshAsync(Ct);

        group.Acked.Should().BeTrue("the group is on the library path");
        (group.Switched, group.Durable).Should().Be((false, false));
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        cutovers.HoldFor(group).Should().Be("group_not_cut_over");

        _cutOver = true;
        TestSettings.Refresh(cutovers.CutoverSetting);
        cutovers.EvaluateCutovers();
        await cutovers.RefreshAsync(Ct);
        _store.StateOf("g").Should().Be(SwitchRead.Switched, "with the setting on the same group switches, so the setting is what held it");
    }

    // The switch cannot be undone, so a node whose setting is off must not count for it, though it cannot reach the source.
    [Fact]
    public async Task A_peer_records_no_switch_while_only_the_key_move_holds_a_node()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var held = Coordinator();
        var peer = Peer();

        await PassAsync(held);
        await peer.RefreshAsync(Ct);

        CutoverTests.Tokens(held).Should().Contain("cut=g", "the gates of the key move ask only whether the node can reach the source");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        peer.Hold().Should().Be("ack_not_recorded");

        Set(held, true);
        await held.RefreshAsync(Ct);
        await peer.RefreshAsync(Ct);
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
    }

    // With an earlier yes still in the store, of this process or of the one before it, the advertised group alone would let a peer switch.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_node_that_only_its_move_holds_stores_its_no_before_it_advertises_the_group(bool agreedItself)
    {
        _store.SetAck("g", "n1" + RouterAdvertisement.FieldSuffix, "earlier:1");
        _move.Record = Record(KeyMoveStates.Off);
        _cutOver = agreedItself;
        var held = Coordinator();
        await PassAsync(held);
        _cutOver = false;
        List<string> advertised = [];
        held.Changed += () => advertised = CutoverTests.Tokens(held);
        List<string>? before = null;
        _store.DuringStateRead = () => before = CutoverTests.Tokens(held);
        _move.Record = Record(KeyMoveStates.Preparing);

        await PassAsync(held);

        before.Should().NotBeNull().And.NotContain("cut=g");
        advertised.Should().Contain("cut=g", "the advertisement is written again once the record is in place");
    }

    // A failover to a replica that lags, or a restore, brings the earlier yes back, and the node still advertises the group.
    [Fact]
    public async Task An_agreement_that_comes_back_with_an_older_copy_of_redis_is_taken_back_again_during_a_move()
    {
        _cutOver = true;
        _move.Record = Record(KeyMoveStates.Done);
        var held = Coordinator();
        await PassAsync(held);
        var field = "n1" + RouterAdvertisement.FieldSuffix;
        var agreed = _store.AckOf("g", field)!;
        var peer = Peer();
        Set(held, false);
        await held.RefreshAsync(Ct);
        _store.AckOf("g", field).Should().NotBe(agreed);
        _store.SetAck("g", field, agreed);

        await held.RefreshAsync(Ct);
        await peer.RefreshAsync(Ct);

        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        peer.Hold().Should().Be("ack_not_recorded");
    }

    [Fact]
    public async Task A_group_at_off_needs_no_script_so_the_source_serves_it_where_redis_refuses_them()
    {
        _store.ScriptsRefused = true;
        _move.Record = Record(KeyMoveStates.Off);
        var node = Node();
        await SettledAsync(node);

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);

        node.SourceBackend.Writes.Should().Be(1);
    }

    // A node whose setting is missing may hold its agreement back for days, and a listing of the stream keys reads every key name.
    [Fact]
    public async Task No_stream_keys_are_listed_for_a_switch_that_a_node_does_not_agree_to()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var held = Coordinator();
        var streams = new FakeStreamReaders(Clock);
        var peer = Peer(streams);
        await PassAsync(held);

        for (var pass = 0; pass < 4; pass++)
        {
            streams.Read();
            await peer.RefreshAsync(Ct);
        }

        streams.KeyRequests.Should().Be(0);
        peer.Hold().Should().Be("ack_not_recorded");

        Set(held, true);
        await held.RefreshAsync(Ct);
        await peer.RefreshAsync(Ct);
        peer.Hold().Should().Be("stream_keys_pending");
        streams.Read();
        await peer.RefreshAsync(Ct);
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
    }

    [Fact]
    public async Task A_setting_that_goes_off_during_a_move_takes_the_agreement_back_and_one_that_returns_gives_it_again()
    {
        _cutOver = true;
        _move.Record = Record(KeyMoveStates.Done);
        var held = Coordinator();
        await PassAsync(held);
        var peer = Peer();

        Set(held, false).Should().BeTrue("the change asks for a pass, which tells the store");
        await held.RefreshAsync(Ct);
        await peer.RefreshAsync(Ct);

        held.GroupFor("g").Acked.Should().BeTrue("the move still keeps the node off the source");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);

        Set(held, true);
        await held.RefreshAsync(Ct);
        await peer.RefreshAsync(Ct);
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
    }

    // The node hash and the acknowledgements outlive a process, and the new one has the same field.
    [Fact]
    public async Task A_node_that_only_its_move_holds_replaces_the_agreement_of_the_process_before_it()
    {
        _store.SetAck("g", "n1" + RouterAdvertisement.FieldSuffix, "earlier:1");
        _move.Record = Record(KeyMoveStates.Done);
        var held = Coordinator();
        var peer = Peer();

        await PassAsync(held);
        await peer.RefreshAsync(Ct);

        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        peer.Hold().Should().Be("ack_not_recorded");
    }

    // The node stays on the library path while the move holds the group, so its own check is what stops a switch before the store is told.
    [Fact]
    public async Task A_setting_that_is_turned_off_while_the_acknowledgements_are_read_records_no_switch_for_a_group_in_a_move()
    {
        _cutOver = true;
        _move.Record = Record(KeyMoveStates.Done);
        var cutovers = Coordinator(format: _ => WriteFormats.MessagePack);
        _store.Nodes.Add(CutoverTests.Router("n1", "cut=g", "ap=app"));
        var group = cutovers.GroupFor("g");
        cutovers.EvaluateCutovers();
        cutovers.Want(group, true);
        _store.DuringAckRead = () => Set(cutovers, false);

        await cutovers.RefreshAsync(Ct);

        group.Acked.Should().BeTrue("the move keeps the group on the library path");
        _store.Log.Should().Contain("acks:g").And.NotContain("commit:g");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        cutovers.HoldFor(group).Should().Be("group_not_cut_over");
    }

    [Fact]
    public async Task A_setting_that_goes_off_and_on_during_a_move_makes_the_group_wait_for_a_new_listing_of_the_stream_keys()
    {
        _cutOver = true;
        _move.Record = Record(KeyMoveStates.Done);
        var streams = new FakeStreamReaders(Clock);
        streams.Read();
        var cutovers = Coordinator(format: _ => WriteFormats.MessagePack, streams: streams);
        _store.Nodes.Add(CutoverTests.Router("n1", "cut=g", "ap=app"));
        cutovers.EvaluateCutovers();
        cutovers.Want(cutovers.GroupFor("g"), true);
        await cutovers.RefreshAsync(Ct);
        streams.KeyRequests.Should().Be(1);

        Set(cutovers, false);
        Set(cutovers, true);
        streams.Read(answers: 1);
        await cutovers.RefreshAsync(Ct);

        _store.Log.Should().NotContain("commit:g", "the listing began before the setting came back");
        streams.KeyRequests.Should().Be(2);
        cutovers.Hold().Should().Be("stream_keys_pending");

        streams.Read();
        await cutovers.RefreshAsync(Ct);
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_group_that_is_already_switched_raises_no_alert_when_a_node_starts_with_its_setting_off(bool instanceMove)
    {
        var logger = new RecordingLogger();
        _store.Set("g", SwitchRead.Switched);
        _move.Record = Record(KeyMoveStates.Done);
        var cutovers = Coordinator(logger: logger, moves: Moves(instanceMove: instanceMove));

        cutovers.EvaluateCutovers();
        _store.DuringStateRead = () => cutovers.EvaluateCutovers();
        (await cutovers.RefreshAsync(Ct)).Should().BeTrue();
        cutovers.EvaluateCutovers();
        Clock.Advance(AlertAfter);
        cutovers.EvaluateCutovers();

        _alerts.Should().BeEmpty("the switch alone keeps the group there");
        Warnings(logger).Should().BeEmpty();
    }

    // The node last read the group as not switched, and the switch was recorded before its next pass sees the move.
    [Fact]
    public async Task A_group_that_was_switched_as_its_move_began_raises_no_alert_before_the_switch_is_read()
    {
        _move.Record = Record(KeyMoveStates.Off);
        var cutovers = Coordinator();
        await PassAsync(cutovers);
        _move.Record = Record(KeyMoveStates.Preparing);
        _store.Set("g", SwitchRead.Switched);

        _store.DuringStateRead = () =>
        {
            cutovers.EvaluateCutovers();
            Clock.Advance(AlertAfter);
            cutovers.EvaluateCutovers();
        };
        await PassAsync(cutovers);

        _alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_move_that_alone_holds_a_group_is_told_once_per_change_with_the_group_and_no_key()
    {
        var logger = new RecordingLogger();
        _move.Record = Record(KeyMoveStates.Off);
        var cutovers = Coordinator(logger: logger);
        await PassAsync(cutovers);
        _alerts.Should().BeEmpty("at off the setting decides");

        _move.Record = Record(KeyMoveStates.Copying);
        await PassAsync(cutovers);
        Clock.Advance(AlertAfter);
        await PassAsync(cutovers);
        await PassAsync(cutovers);
        _move.Record = Record(KeyMoveStates.Done);
        Clock.Advance(AlertAfter);
        await PassAsync(cutovers);

        var alert = _alerts.Should().ContainSingle().Subject;
        (alert.Group, alert.Code).Should().Be(("g", "cutover_setting_missing"));
        alert.Detail.Should().NotContain("id-", "the detail names no record").And.NotContain(":state");
        Warnings(logger).Should().ContainSingle().Which.Should().Contain("group g");

        _cutOver = true;
        await PassAsync(cutovers);
        _cutOver = false;
        await PassAsync(cutovers);
        Clock.Advance(AlertAfter);
        await PassAsync(cutovers);
        await PassAsync(cutovers);

        _alerts.Should().HaveCount(2, "the setting came and went again");
        Warnings(logger).Should().HaveCount(2);
    }

    // A node may answer no until it has read its own node list, so each start would raise the alert.
    [Fact]
    public async Task A_setting_that_says_yes_within_a_minute_of_the_start_raises_no_alert()
    {
        var logger = new RecordingLogger();
        _move.Record = Record(KeyMoveStates.Done);
        var cutovers = Coordinator(logger: logger);
        await PassAsync(cutovers);
        Clock.Advance(AlertAfter - TimeSpan.FromSeconds(1));
        await PassAsync(cutovers);
        cutovers.GroupFor("g").Applied.Should().BeTrue("the group is on the library path all the time");

        Set(cutovers, true);
        Clock.Advance(AlertAfter);
        await PassAsync(cutovers);

        _alerts.Should().BeEmpty();
        Warnings(logger).Should().BeEmpty();
    }

    [Fact]
    public async Task The_wait_for_the_alert_begins_again_after_a_yes_and_ends_at_a_minute()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var cutovers = Coordinator();
        await PassAsync(cutovers);
        Clock.Advance(AlertAfter - TimeSpan.FromSeconds(1));
        Set(cutovers, true);
        Set(cutovers, false);

        Clock.Advance(AlertAfter - TimeSpan.FromSeconds(1));
        cutovers.EvaluateCutovers();
        _alerts.Should().BeEmpty("the setting said yes in between");

        Clock.Advance(TimeSpan.FromSeconds(1));
        cutovers.EvaluateCutovers();
        _alerts.Should().ContainSingle();
    }

    [Fact]
    public async Task A_setting_that_says_yes_or_has_not_answered_yet_raises_no_alert_and_one_that_only_fails_does()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var fails = false;
        var setting = new PolledGroups<bool>(["g"], (_, _) => fails ? throw new InvalidOperationException("no such flag") : ValueTask.FromResult(true), TimeSpan.FromSeconds(2), Clock);
        var cutovers = Coordinator(setting: setting);
        cutovers.EvaluateCutovers();
        await cutovers.RefreshAsync(Ct);
        Clock.Advance(AlertAfter);
        cutovers.EvaluateCutovers();
        _alerts.Should().BeEmpty("the setting may still say yes");

        fails = true;
        await setting.RefreshAsync(Ct);
        cutovers.EvaluateCutovers();
        Clock.Advance(AlertAfter);
        cutovers.EvaluateCutovers();
        _alerts.Should().ContainSingle("a flag that does not exist fails every read");

        fails = false;
        await setting.RefreshAsync(Ct);
        cutovers.EvaluateCutovers();
        fails = true;
        await setting.RefreshAsync(Ct);
        cutovers.EvaluateCutovers();
        Clock.Advance(AlertAfter);
        cutovers.EvaluateCutovers();
        _alerts.Should().ContainSingle("a failed read keeps the yes before it");
    }

    [Fact]
    public async Task An_alert_handler_that_throws_stops_neither_the_start_nor_a_pass()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var cutovers = Coordinator(moves: new MoveRoutes([new GroupRegistration("g", false, true)], _move.ReadAsync, _ => throw new InvalidOperationException("handler")));

        cutovers.EvaluateCutovers();
        (await cutovers.RefreshAsync(Ct)).Should().BeTrue();
        Clock.Advance(AlertAfter);

        (await cutovers.RefreshAsync(Ct)).Should().BeTrue();
        cutovers.GroupFor("g").Applied.Should().BeTrue();
    }

    [Fact]
    public async Task A_group_of_an_instance_move_is_on_the_library_path_from_the_first_call_and_reads_no_state_record()
    {
        _move.Record = Record(KeyMoveStates.Off);
        var node = NewNode(useLibrary: _ => false, bypass: TestFlag.On, cutoverWhen: _ => false, cutoverStore: _store, moves: Moves(instanceMove: true));

        (await node.Cache.SetAsync("k", new Item("v"), default, Ct)).Should().Be(WriteOutcome.Committed, "no pass has run");
        await SettledAsync(node);
        await node.Core.Cutovers!.RefreshAsync(Ct);
        await node.Cache.TryGetAsync("other", Ct);
        Clock.Advance(AlertAfter);
        node.EvaluateCutovers();

        AssertNoSourceCall(node);
        _move.Reads.Should().BeEmpty();
        _alerts.Should().ContainSingle().Which.Code.Should().Be("cutover_setting_missing");
    }

    [Fact]
    public async Task A_group_with_no_key_move_takes_the_path_its_settings_say_and_reads_no_state_record()
    {
        _move.Record = Record(KeyMoveStates.Done);
        var node = NewNode(useLibrary: _ => false, cutoverWhen: _ => _cutOver, cutoverStore: _store, moves: Moves("other"));
        await SettledAsync(node);

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);

        node.SourceBackend.Writes.Should().Be(1);
        _move.Reads.Should().BeEmpty();
        _store.Log.Should().Equal("read:g", "nodes");
        Clock.Advance(AlertAfter);
        node.EvaluateCutovers();
        _alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_group_with_a_key_move_reads_the_state_record_once_per_pass_and_never_for_a_call()
    {
        _move.Record = Record(KeyMoveStates.Copying);
        var node = Node();
        await SettledAsync(node);
        for (var call = 0; call < 20; call++)
        {
            await node.Cache.TryGetAsync("k" + call, Ct);
        }

        _move.Reads.Should().Equal("g");
        await node.Core.Cutovers!.RefreshAsync(Ct);
        _move.Reads.Should().Equal("g", "g");
    }

    [Fact]
    public async Task A_state_record_that_does_not_answer_holds_back_no_group_without_a_key_move_and_ends_at_the_refresh_interval()
    {
        var time = new SignalingTimeProvider(Clock);
        _move.Gate = new TaskCompletionSource().Task;
        var cutovers = Coordinator(time: time);
        var plain = cutovers.GroupFor("other");
        cutovers.EvaluateCutovers();

        var pass = cutovers.RefreshAsync(Ct);

        plain.StateKnown(time, cutovers.StateValidity).Should().BeTrue("a group with no key move does not wait for the record of another");
        await time.WaitForTimerWhileRunningAsync(RefreshInterval, pass, Ct);
        Clock.Advance(RefreshInterval);
        (await pass.WaitAsync(Ct)).Should().BeFalse();
        cutovers.GroupFor("g").StateKnown(time, cutovers.StateValidity).Should().BeFalse();
    }

    [Fact]
    public async Task A_state_record_that_does_not_answer_holds_back_no_group_whose_record_was_read()
    {
        var time = new SignalingTimeProvider(Clock);
        _move.Record = Record(KeyMoveStates.Off);
        _move.GateOf = group => group == "g" ? new TaskCompletionSource().Task : null;
        var cutovers = Coordinator(time: time, moves: new MoveRoutes([new GroupRegistration("g", false, true), new GroupRegistration("h", false, true)], _move.ReadAsync, _alerts.Enqueue));
        var answered = cutovers.GroupFor("h");
        cutovers.EvaluateCutovers();

        var pass = cutovers.RefreshAsync(Ct);

        await UntilAsync(() => answered.StateKnown(time, cutovers.StateValidity));
        pass.IsCompleted.Should().BeFalse("the record of the other group is still awaited");
        Clock.Advance(RefreshInterval);
        (await pass.WaitAsync(Ct)).Should().BeFalse();
        cutovers.GroupFor("g").StateKnown(time, cutovers.StateValidity).Should().BeFalse();
    }

    // The record may have changed right after the server read it, however long the answer took.
    [Fact]
    public async Task The_age_of_a_stage_counts_from_the_start_of_its_read()
    {
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _move.Record = Record(KeyMoveStates.Off);
        _move.Gate = answer.Task;
        var cutovers = Coordinator();
        var group = cutovers.GroupFor("g");
        cutovers.EvaluateCutovers();
        var pass = cutovers.RefreshAsync(Ct);
        var slow = RefreshInterval - TimeSpan.FromSeconds(1);
        Clock.Advance(slow);
        answer.SetResult();
        (await pass.WaitAsync(Ct)).Should().BeTrue();

        Clock.Advance(cutovers.StateValidity - slow);
        group.StateKnown(Clock, cutovers.StateValidity).Should().BeTrue();
        Clock.Advance(TimeSpan.FromSeconds(1));
        group.StateKnown(Clock, cutovers.StateValidity).Should().BeFalse();
    }

    [Fact]
    public async Task A_state_record_that_does_not_answer_holds_the_start_no_longer_than_its_bound()
    {
        var time = new SignalingTimeProvider(Clock);
        var bound = TimeSpan.FromSeconds(5);
        _move.Gate = new TaskCompletionSource().Task;
        var cutovers = Coordinator(time: time);

        var starting = Task.Run(() => cutovers.Initialize(bound, time), Ct);
        await time.WaitForTimerWhileRunningAsync(bound + TimeSpan.FromSeconds(1), starting, Ct);
        time.Advance(bound + TimeSpan.FromSeconds(1));
        await starting.WaitAsync(Ct);

        var group = cutovers.GroupFor("g");
        (group.Applied, group.StateKnown(time, cutovers.StateValidity)).Should().Be((false, false), "the calls are unanswered until a read lands");
    }

    private static List<string> Warnings(RecordingLogger logger) =>
        [.. logger.Entries.Where(entry => entry.Level == LogLevel.Warning).Select(entry => entry.Message)];

    private static void AssertNoSourceCall(TestNode node) =>
        (node.SourceBackend.Reads, node.SourceBackend.Writes, node.SourceBackend.Creates, node.SourceBackend.Removes).Should().Be((0, 0, 0, 0));

    private static async Task SettledAsync(TestNode node)
    {
        node.EvaluateCutovers();
        (await node.Core.Cutovers!.RefreshAsync(Ct)).Should().BeTrue();
    }

    private static async Task PassAsync(CutoverCoordinator cutovers)
    {
        TestSettings.Refresh(cutovers.CutoverSetting);
        cutovers.EvaluateCutovers();
        (await cutovers.RefreshAsync(Ct)).Should().BeTrue();
    }

    // Each record is a later step of the move, so it has a later epoch.
    private StateRecord Record(string state, string direction = "fwd") =>
        new(state, direction, ++_epoch, "id-" + state + direction, true, 1, string.Empty, 7, "items", string.Empty, string.Empty, string.Empty, string.Empty, string.Empty);

    private bool Set(CutoverCoordinator cutovers, bool cutOver)
    {
        _cutOver = cutOver;
        TestSettings.Refresh(cutovers.CutoverSetting);
        return cutovers.EvaluateCutovers();
    }

    // A second node with its setting on that wants MessagePack; both nodes advertise that they cannot reach the source.
    private CutoverCoordinator Peer(IStreamReaders? streams = null)
    {
        _store.Nodes.Add(CutoverTests.Router("n1", "cut=g", "ap=app"));
        _store.Nodes.Add(CutoverTests.Router("n2", "cut=g", "ap=app"));
        var peer = Coordinator(format: _ => WriteFormats.MessagePack, setting: TestSettings.Of(_ => true), streams: streams, node: "n2");
        peer.EvaluateCutovers();
        peer.Want(peer.GroupFor("g"), true);
        return peer;
    }

    // One poll of the started coordinator, waited for until it has run.
    private async Task PollAsync(TestNode node)
    {
        var interval = node.Core.Cutovers!.PollInterval;
        await Clock.WaitForTimersAsync(() => Clock.HasTimerDueIn(interval));
        Clock.Advance(interval);
        await Clock.WaitForTimersAsync(() => Clock.HasTimerDueIn(interval));
    }

    private MoveRoutes Moves(string group = "g", bool instanceMove = false) =>
        new([new GroupRegistration(group, false, true, InstanceMove: instanceMove)], _move.ReadAsync, _alerts.Enqueue);

    // The settings say the source, so only the key move can take a call to the library.
    private TestNode Node(Func<CancellationToken, ValueTask<bool>>? bypass = null) =>
        NewNode(useLibrary: _ => false, bypass: bypass, cutoverWhen: _ => _cutOver, cutoverStore: _store, moves: Moves());

    private CutoverCoordinator Coordinator(ILogger? logger = null, Func<string, string?>? format = null, PolledGroups<bool>? setting = null, MoveRoutes? moves = null, TimeProvider? time = null, IStreamReaders? streams = null, string node = "n1")
    {
        var core = new RouterCore(time ?? Clock, TestSettings.Of(_ => false), NullLogger.Instance);
        var cutovers = new CutoverCoordinator(core, setting ?? TestSettings.Of(group => group == "g" && _cutOver), _store, "app", RefreshInterval, TimeSpan.FromMinutes(2), logger ?? NullLogger.Instance)
        {
            OwnField = node + RouterAdvertisement.FieldSuffix,
            WriteFormat = format is null ? null : TestSettings.Of(format),
            Moves = moves ?? Moves(),
            StreamReaders = streams,
        };
        core.Cutovers = cutovers;
        cutovers.GroupFor("g");
        return cutovers;
    }

    /// <summary>The state record of the group's key move, which a test changes, fails or holds back.</summary>
    private sealed class FakeMoveRecord
    {
        private readonly ConcurrentQueue<string> _reads = new();

        public StateRecord? Record { get; set; }

        public Exception? Failure { get; set; }

        /// <summary>What a read waits for before it answers; it does not end with the caller's token, as a stuck connection does not.</summary>
        public Task? Gate { get; set; }

        /// <summary>As <see cref="Gate"/>, for the groups it answers for.</summary>
        public Func<string, Task?>? GateOf { get; set; }

        /// <summary>The group of each read.</summary>
        public IReadOnlyCollection<string> Reads => _reads;

        public async Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            _reads.Enqueue(group);
            if ((GateOf?.Invoke(group) ?? Gate) is { } gate)
            {
                await gate;
            }

            return Failure is { } failure ? throw failure : Record;
        }
    }
}
