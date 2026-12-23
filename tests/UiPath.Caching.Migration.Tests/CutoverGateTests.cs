using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.FeatureFlags;

namespace UiPath.Caching.Migration.Tests;

public sealed class CutoverGateTests
{
    private static readonly TimeSpan Fresh = TimeSpan.FromSeconds(150);
    private static readonly TimeSpan MaxViewAge = TimeSpan.FromMinutes(2);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 11, 21, 12, 0, 0, TimeSpan.Zero));
    private readonly FakeCutoverStore _store = new();
    private readonly Dictionary<CutoverCoordinator, PolledGroups<bool>> _settings = [];
    private RouterCore? _core;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_gate_is_closed_until_asked_and_cutover_alone_never_records_a_switch()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Node("b", "cut=g", "ap=app")]);

        await cutovers.RefreshAsync(Ct);

        _store.StateOf("g").Should().Be(SwitchRead.Unswitched, "nobody has asked to write a format that needs the switch");
        _store.Log.Should().NotContain("commit:g");
        cutovers.Hold().Should().NotBeNull();
    }

    [Fact]
    public async Task The_gate_opens_when_every_node_has_the_cutover_and_the_switch_is_recorded_before_it_does()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Node("b", "cut=g", "ap=app")]);
        cutovers.Hold().Should().Be("no_view", "asking is what makes the switch wanted");

        await cutovers.RefreshAsync(Ct);

        _store.Log.Should().ContainInOrder("nodes", "commit:g");
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
        cutovers.Hold().Should().BeNull();

        // A refresh can discover a lost switch before it replaces the open gate snapshot.
        cutovers.GroupFor("g").SetDurable(false);
        cutovers.Hold().Should().Be("cutover_lost");
    }

    [Fact]
    public async Task A_closed_gate_logs_its_reason_at_debug_once_per_change_for_each_group()
    {
        var logger = new RecordingLogger();
        var cutovers = Coordinator("a", _ => true, logger: logger);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        IEnumerable<string> Holds() => logger.Entries.Where(entry => entry.Level == LogLevel.Debug).Select(entry => entry.Message);

        await cutovers.RefreshAsync(Ct);
        await cutovers.RefreshAsync(Ct);

        Holds().Should().Equal("The format gate is closed for group g: format_not_wanted.");

        _store.WritesDown = true;
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        await cutovers.RefreshAsync(Ct);

        Holds().Should().Equal("The format gate is closed for group g: format_not_wanted.", "The format gate is closed for group g: state_not_written.");
    }

    [Fact]
    public async Task A_reason_held_back_while_debug_is_off_is_logged_once_it_is_on()
    {
        var logger = new RecordingLogger { MinimumLevel = LogLevel.Information };
        var cutovers = Coordinator("a", _ => true, logger: logger);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        IEnumerable<string> Holds() => logger.Entries.Where(entry => entry.Level == LogLevel.Debug).Select(entry => entry.Message);

        await cutovers.RefreshAsync(Ct);
        Holds().Should().BeEmpty();

        logger.MinimumLevel = LogLevel.Debug;
        await cutovers.RefreshAsync(Ct);
        await cutovers.RefreshAsync(Ct);

        Holds().Should().Equal("The format gate is closed for group g: format_not_wanted.");
    }

    [Fact]
    public async Task A_switch_that_cannot_be_recorded_keeps_the_gate_closed()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        _store.WritesDown = true;
        cutovers.Hold();

        (await cutovers.RefreshAsync(Ct)).Should().BeFalse();

        cutovers.Hold().Should().Be("state_not_written");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        cutovers.GroupFor("g").Switched.Should().BeFalse("a commit the store did not take binds nobody");
    }

    [Fact]
    public async Task A_node_without_the_cutover_that_joins_closes_the_gate_at_the_next_read_and_is_not_forgiven_when_it_leaves_before_it_ends()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();

        _store.Nodes.Add(Node("late", "ap=app"));
        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("node_not_cut_over");
        _store.Nodes.RemoveAll(entry => entry.Field.StartsWith("late", StringComparison.Ordinal));
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull("with the node gone the list is complete again");
    }

    [Fact]
    public async Task A_node_that_is_leaving_or_past_its_liveness_does_not_hold_the_gate()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Entry("left", ["ap=app"], TimeSpan.Zero, left: true), Entry("old", ["ap=app"], Fresh + TimeSpan.FromSeconds(1), left: false)]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task A_library_advertisement_without_a_router_entry_of_its_node_holds_the_gate()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Library("orphan")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be(CutoverGateEvaluator.UnattributedNode);
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
    }

    [Fact]
    public async Task A_node_list_without_this_nodes_own_entry_holds_the_gate()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("b", "cut=g", "ap=app")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be(CutoverGateEvaluator.OwnEntryMissing);
    }

    [Theory]
    [InlineData("a+b")]
    [InlineData("a@b")]
    [InlineData("a=b")]
    [InlineData("a{b")]
    [InlineData("a}b")]
    public void A_group_name_that_cannot_be_a_token_cannot_cut_over(string group)
    {
        var core = new RouterCore(_clock, TestSettings.Of(_ => false), NullLogger.Instance);
        var cutovers = new CutoverCoordinator(core, TestSettings.Of(_ => true), _store, "app", TimeSpan.FromSeconds(15), MaxViewAge, NullLogger.Instance) { OwnField = "a#router" };

        var cutOver = () => cutovers.GroupFor(group);

        cutOver.Should().Throw<InvalidOperationException>().WithMessage("*'" + group + "'*", "a registration path that skips the builder's check still cannot put the name in a token");
    }

    [Fact]
    public async Task A_group_whose_old_path_calls_have_not_drained_is_not_acknowledged_and_holds_the_gate()
    {
        var core = new RouterCore(_clock, TestSettings.Of(_ => false), NullLogger.Instance);
        var cutovers = new CutoverCoordinator(core, TestSettings.Of(_ => true), _store, "app", TimeSpan.FromSeconds(15), MaxViewAge, NullLogger.Instance) { OwnField = "a#router" };
        core.Cutovers = cutovers;
        var cutover = cutovers.GroupFor("g");
        cutover.TryBeginSource().Should().BeTrue();
        cutovers.EvaluateCutovers();
        _store.Nodes.Add(Node("a", "cut=g", "ap=app"));
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("unacknowledged");
        cutover.EndSource();
        cutovers.EvaluateCutovers();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task An_unreadable_node_list_keeps_the_last_decision_until_it_is_too_old_and_then_closes_the_gate()
    {
        var logger = new RecordingLogger();
        var cutovers = Coordinator("a", _ => true, logger: logger);
        IEnumerable<string> Holds() => logger.Entries.Where(entry => entry.Level == LogLevel.Debug).Select(entry => entry.Message);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();

        _store.Down = true;
        (await cutovers.RefreshAsync(Ct)).Should().BeFalse();
        _clock.Advance(MaxViewAge - TimeSpan.FromSeconds(1));
        cutovers.Hold().Should().BeNull("Redis is down, and the last view is still young");
        await cutovers.RefreshAsync(Ct);
        Holds().Should().BeEmpty("the gate is still open");
        _clock.Advance(TimeSpan.FromSeconds(2));

        cutovers.Hold().Should().Be("view_stale");
        await cutovers.RefreshAsync(Ct);
        await cutovers.RefreshAsync(Ct);
        Holds().Should().Equal("The format gate is closed for group g: view_stale.");
        _store.Down = false;
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task Redis_down_before_the_first_view_leaves_the_gate_closed()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Down = true;
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().NotBeNull();
    }

    [Fact]
    public async Task A_lost_switch_state_that_cannot_be_written_again_closes_the_gate()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();

        _store.Lose("g");
        _store.WritesDown = true;
        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("state_not_written");
        _store.WritesDown = false;
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
    }

    [Fact]
    public async Task Two_applications_on_one_node_hash_do_not_admit_each_others_cutovers_or_nodes()
    {
        var mine = Coordinator("a", _ => true, scope: "app1");
        mine.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app1"), Node("other", "ap=app2"), Library("other"), Node("other2", "cut=g", "ap=app2")]);
        mine.Hold();

        await mine.RefreshAsync(Ct);

        mine.Hold().Should().BeNull("the other application's node has no cutover, and it is not ours to wait for");
    }

    [Fact]
    public async Task Another_applications_cutover_does_not_satisfy_this_one()
    {
        var mine = Coordinator("a", _ => true, scope: "app1");
        mine.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app1"), Node("mine2", "ap=app1"), Node("foreign", "cut=g", "ap=app2")]);
        mine.Hold();

        await mine.RefreshAsync(Ct);

        mine.Hold().Should().Be("node_not_cut_over");
    }

    [Fact]
    public async Task Another_applications_switch_report_does_not_restore_this_applications_state()
    {
        var mine = Coordinator("a", _ => false, scope: "app1");
        mine.EvaluateCutovers();
        _store.Nodes.AddRange([Node("foreign", "cut=g", "sw=g", "ap=app2")]);

        await mine.RefreshAsync(Ct);

        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        mine.GroupFor("g").Switched.Should().BeFalse();
    }

    [Fact]
    public void An_entry_that_names_no_application_cannot_be_attributed_and_holds_the_gate()
    {
        var nodes = new List<NodeEntry> { Node("a", "cut=g", "ap=app1"), Node("older") };

        var verdict = CutoverGateEvaluator.Evaluate(nodes, "app1", "a#router", ["g"], Fresh);

        verdict.Blocker.Should().Be(CutoverGateEvaluator.UnattributedNode, "an entry of a build that names no application may be ours");
        verdict.Satisfied.Should().BeEmpty();
    }

    [Fact]
    public void An_entry_that_names_no_application_never_approves_even_when_it_carries_the_cutover()
    {
        var nodes = new List<NodeEntry> { Node("a", "cut=g", "ap=app1"), Node("older", "cut=g") };

        var verdict = CutoverGateEvaluator.Evaluate(nodes, "app1", "a#router", ["g"], Fresh);

        verdict.Blocker.Should().Be(CutoverGateEvaluator.UnattributedNode);
        verdict.Satisfied.Should().BeEmpty();
    }

    [Fact]
    public void A_node_that_has_no_application_of_its_own_cannot_open_the_gate_either()
    {
        var nodes = new List<NodeEntry> { Node("a", "cut=g") };

        var verdict = CutoverGateEvaluator.Evaluate(nodes, null, "a#router", ["g"], Fresh);

        verdict.Blocker.Should().Be(CutoverGateEvaluator.UnattributedNode);
        verdict.Satisfied.Should().BeEmpty();
    }

    [Fact]
    public async Task An_unattributed_entry_with_the_cutover_holds_the_gate_through_the_coordinator()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Node("older", "cut=g")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be(CutoverGateEvaluator.UnattributedNode);
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
    }

    [Fact]
    public async Task The_gate_handed_to_the_stack_is_closed_until_the_router_attaches_and_then_follows_the_coordinator()
    {
        var gate = new CutoverFormatGate();
        gate.Hold().Should().Be("router_not_ready");
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        gate.Attach(cutovers);
        gate.Hold().Should().Be("no_view");

        await cutovers.RefreshAsync(Ct);

        gate.Hold().Should().BeNull("an attached coordinator that says open is open");
    }

    [Fact]
    public async Task One_group_that_has_cut_over_does_not_open_the_gate_while_another_group_of_the_router_can_still_write_through_the_serializer()
    {
        var cutovers = Coordinator("a", group => group == "g");
        cutovers.GroupFor("h");
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("group_not_cut_over");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched, "nothing is recorded for a gate that cannot open");
    }

    [Fact]
    public async Task The_gate_opens_once_every_group_of_the_router_has_cut_over_and_each_switch_is_recorded()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.GroupFor("h");
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "cut=h", "ap=app")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().BeNull();
        (_store.StateOf("g"), _store.StateOf("h")).Should().Be((SwitchRead.Switched, SwitchRead.Switched));
    }
    [Fact]
    public void A_library_advertisement_of_another_application_with_its_own_router_entry_is_ignored()
    {
        var nodes = new List<NodeEntry> { Node("a", "cut=g", "ap=app1"), Library("a"), Node("x", "ap=app2"), Library("x") };

        var verdict = CutoverGateEvaluator.Evaluate(nodes, "app1", "a#router", ["g"], Fresh);

        verdict.Blocker.Should().BeNull();
        verdict.Satisfied.Should().Equal("g");
    }

    [Fact]
    public void A_departing_library_advertisement_does_not_need_a_router_entry()
    {
        var nodes = new List<NodeEntry> { Node("a", "cut=g", "ap=app1"), new("gone", "lib=3;inst=x;vr=json;left=1", TimeSpan.Zero) };

        CutoverGateEvaluator.Evaluate(nodes, "app1", "a#router", ["g"], Fresh).Blocker.Should().BeNull();
    }

    [Fact]
    public void The_scope_token_is_the_lowercase_application_name_and_survives_the_entry_encoding()
    {
        var scope = ScopeTokens.For("My+App;x=1");
        var tokens = new List<string>();
        new ScopeTokens(scope).AddTo(tokens);
        var written = new RouterAdvertisement("n", "b", tokens);

        RouterAdvertisement.TryParse(written.Encode(), out var read).Should().BeTrue();

        read!.Scope.Should().Be(scope);
        scope.Should().NotContain("+").And.NotContain(";").And.NotContain("=");
        ScopeTokens.For(" ").Should().BeNull();
    }

    [Fact]
    public async Task A_peer_that_read_an_acknowledgement_cannot_record_the_switch_after_its_owner_withdrew_and_took_the_source_again()
    {
        var aCutOver = true;
        var a = Coordinator("a", _ => aCutOver);
        var b = Coordinator("b", _ => true);
        a.EvaluateCutovers();
        b.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Node("b", "cut=g", "ap=app")]);
        await a.RefreshAsync(Ct);
        b.Hold();
        _store.BeforeCommit = async () =>
        {
            aCutOver = false;
            TestSettings.Refresh(_settings[a]);
            a.EvaluateCutovers();
            (await a.RefreshAsync(Ct)).Should().BeTrue();
        };

        await b.RefreshAsync(Ct);

        var cutover = a.GroupFor("g");
        cutover.Applied.Should().BeFalse();
        cutover.StateKnown(_clock, a.StateValidity).Should().BeTrue("a read made after the withdrawal found no switch, so a uses the source again");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched, "b read the acknowledgement before it was withdrawn");
        _store.Log.Should().Contain("refused:g").And.NotContain("commit:g");
        b.Hold().Should().Be("ack_changed");
        b.GroupFor("g").Switched.Should().BeFalse();
    }

    [Fact]
    public async Task A_withdrawn_acknowledgement_in_the_store_keeps_the_gate_closed_and_the_switch_unrecorded()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Node("b", "cut=g", "ap=app")]);
        _store.SetAck("g", "b#router", "peer:2");
        cutovers.Hold();

        (await cutovers.RefreshAsync(Ct)).Should().BeFalse("a peer that has not recorded its acknowledgement yet is retried soon");

        cutovers.Hold().Should().Be("ack_not_recorded");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        _store.Log.Should().NotContain("commit:g");
    }

    [Fact]
    public async Task A_switch_whose_commit_was_refused_is_tried_again_against_the_acknowledgements_as_they_are_then()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Node("b", "cut=g", "ap=app")]);
        _store.BeforeCommit = () =>
        {
            _store.SetAck("g", "b#router", "peer:3");
            return Task.CompletedTask;
        };
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("ack_changed");
        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().BeNull();
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
    }

    [Fact]
    public async Task A_node_that_joins_between_the_list_read_and_the_commit_is_not_in_the_switch_and_closes_the_gate_at_the_next_view()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        _store.BeforeCommit = () =>
        {
            _store.Nodes.Add(Node("late", "ap=app"));
            return Task.CompletedTask;
        };
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        _store.Log.Should().Contain("commit:g", "the joiner was not in the list the switch was checked against");
        cutovers.Hold().Should().BeNull("this window is what UpgradeHold, validated at router build to outlast an advertisement, covers");
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("node_not_cut_over");
    }
    [Fact]
    public async Task A_live_stream_reader_with_no_router_entry_holds_the_gate_and_the_switch_is_not_recorded()
    {
        var streams = Streams("urn:orders-abc");
        var logger = new RecordingLogger();
        var cutovers = Coordinator("a", _ => true, streams: streams, logger: logger);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);
        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter);
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        _store.Log.Should().NotContain("commit:g");
        logger.Entries.Should().ContainSingle(entry => entry.Level == LogLevel.Warning && entry.Message.Contains("urn:orders-abc", StringComparison.Ordinal), "the same groups are logged once, not on every pass");
    }

    [Fact]
    public async Task The_stream_reader_group_is_logged_again_when_the_groups_change_or_the_log_interval_has_passed()
    {
        var streams = Streams("urn:one");
        var logger = new RecordingLogger();
        var cutovers = Coordinator("a", _ => true, streams: streams, logger: logger);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);
        streams.Groups.Add("urn:two");
        streams.Read();
        await cutovers.RefreshAsync(Ct);
        await cutovers.RefreshAsync(Ct);
        _clock.Advance(TimeSpan.FromMinutes(11));
        streams.Read();
        await cutovers.RefreshAsync(Ct);

        logger.Entries.Where(entry => entry.Level == LogLevel.Warning).Select(entry => entry.Message).Should().HaveCount(3);
    }

    [Fact]
    public async Task A_stream_reader_group_a_router_entry_names_with_as_no_longer_holds_the_gate()
    {
        var streams = Streams("urn:orders-abc");
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter);

        _store.Nodes.Clear();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app", As("URN:Orders-ABC"))]);
        await OpenAsync(cutovers, streams);

        cutovers.Hold().Should().BeNull("the group belongs to the node this router entry is of");
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
    }

    [Fact]
    public async Task A_group_of_a_named_stack_belongs_to_the_node_its_name_starts_with()
    {
        var streams = Streams("urn:host?stack=reports", "urn:old-host?stack=reports");
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app", As("urn:host"))]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter);
        CutoverGateEvaluator.Evaluate([.. _store.Nodes], "app", "a#router", ["g"], Fresh, Reads(streams.View!.SinceRead)).StreamReaders.Should().Equal("urn:old-host?stack=reports");
    }

    [Fact]
    public void A_group_of_a_named_stack_belongs_to_the_node_whose_source_has_a_query_and_the_nodes_own_group_keeps_it()
    {
        NodeEntry[] nodes = [Node("a", "cut=g", "ap=app", As("urn:host?zone=1"))];
        var groups = new Dictionary<string, TimeSpan>
        {
            ["urn:host?zone=1"] = TimeSpan.Zero,
            ["urn:host?stack=reports"] = TimeSpan.Zero,
            ["urn:host?zone=2"] = TimeSpan.Zero,
            ["urn:host"] = TimeSpan.Zero,
        };

        var verdict = CutoverGateEvaluator.Evaluate(nodes, "app", "a#router", ["g"], Fresh, Reads(groups));

        verdict.StreamReaders.Should().Equal(["urn:host", "urn:host?zone=2"], "a named stack drops the query from its source, and a node of another query or of none is another node");
    }

    [Fact]
    public async Task With_a_given_pattern_a_router_entry_of_another_application_or_a_router_identity_accounts_for_a_group_too()
    {
        var streams = Streams("urn:other-app", "b");
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Node("c", "ap=other", As("urn:other-app")), Node("b", "ap=other")]);
        cutovers.Hold();

        await OpenAsync(cutovers, streams);

        cutovers.Hold().Should().BeNull("the pattern may name the streams of other applications, whose nodes have routers of their own");
    }

    [Fact]
    public async Task On_the_applications_own_streams_a_router_entry_of_another_application_accounts_for_no_group_whoever_reads_the_other_streams()
    {
        // The first group reads a stream under the application's KeyNamespace, the second the stream of a topic with a key strategy of its own.
        var streams = Streams("urn:shared-host", "urn:their-host");
        streams.Own.Add("urn:shared-host");
        streams.Read();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Node("c", "ap=other", As("urn:shared-host")), Node("urn:shared-host", "ap=other"), Node("e", "ap=other", As("urn:their-host"))]);
        cutovers.Hold();

        await OpenAsync(cutovers, streams);

        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter, "an older node of this application on a host that another application's router also runs on is still unaccounted for");
        _store.Log.Should().NotContain("commit:g");
        streams.AccountedOwn.Should().BeEquivalentTo(["a"], "on the application's own streams only its own entries spare a lookup");
        streams.Accounted.Should().Contain(["urn:shared-host", "urn:their-host"]);

        _store.Nodes.Add(Node("d", "cut=g", "ap=app", As("urn:shared-host")));
        await OpenAsync(cutovers, streams);
        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task A_router_entry_that_has_left_accounts_for_its_group_until_it_ages_out()
    {
        var streams = Streams("urn:stopped");
        streams.SinceRead["urn:stopped"] = TimeSpan.FromSeconds(100);
        streams.Read();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Entry("x", ["ap=app", As("urn:stopped")], TimeSpan.FromSeconds(100), left: true)]);
        cutovers.Hold();

        await OpenAsync(cutovers, streams);
        cutovers.Hold().Should().BeNull("a node that stopped keeps its group for the liveness window, and a stop or a scale-in must not close the gate on every node");

        _store.Nodes[1] = Entry("x", ["ap=app", As("urn:stopped")], Fresh + TimeSpan.FromSeconds(1), left: true);
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter, "a group that is still read after the entry aged out is not that node's");
    }

    [Fact]
    public async Task A_read_later_than_a_departing_router_entry_is_not_accounted_for_by_it()
    {
        var streams = Streams("urn:restarted");
        streams.SinceRead["urn:restarted"] = TimeSpan.FromSeconds(10);
        streams.Read();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Entry("x", ["ap=app", As("urn:restarted")], TimeSpan.FromSeconds(100), left: true)]);
        cutovers.Hold();

        await OpenAsync(cutovers, streams);

        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter, "a node of an older build that started under the identity after the router left reads the group");
        _store.Log.Should().NotContain("commit:g");
    }

    [Theory]
    [InlineData(100, 70, 0, true)]
    [InlineData(100, 69, 0, false)]
    [InlineData(100, 60, 10, true)]
    [InlineData(100, 80, -11, false)]
    [InlineData(61, -60, 62, false)]
    public void A_departing_entry_accounts_for_a_read_up_to_two_refresh_intervals_after_it(int entryAge, int sinceRead, int listedBefore, bool accounted)
    {
        NodeEntry[] nodes = [Node("a", "cut=g", "ap=app"), Entry("x", ["ap=app", As("urn:stopped")], TimeSpan.FromSeconds(entryAge), left: true)];
        var reads = Reads(new Dictionary<string, TimeSpan> { ["urn:stopped"] = TimeSpan.FromSeconds(sinceRead) }) with { ListedBefore = TimeSpan.FromSeconds(listedBefore) };

        var verdict = CutoverGateEvaluator.Evaluate(nodes, "app", "a#router", ["g"], Fresh, reads);

        verdict.Blocker.Should().Be(accounted ? null : CutoverGateEvaluator.StreamReaderWithoutRouter);
    }

    [Fact]
    public void A_live_router_entry_accounts_for_a_group_whatever_a_departing_entry_of_the_same_node_says()
    {
        NodeEntry[] nodes =
        [
            Node("a", "cut=g", "ap=app"),
            Node("x-p2", "cut=g", "ap=app", As("urn:restarted")),
            Entry("x-p1", ["ap=app", As("urn:restarted")], TimeSpan.FromSeconds(100), left: true),
        ];

        var verdict = CutoverGateEvaluator.Evaluate(nodes, "app", "a#router", ["g"], Fresh, Reads(new Dictionary<string, TimeSpan> { ["urn:restarted"] = TimeSpan.Zero }));

        verdict.Blocker.Should().BeNull("the node started again with a router");
    }

    [Fact]
    public void A_read_on_a_stream_of_the_applications_own_needs_an_entry_of_the_application_and_one_on_another_stream_an_entry_of_any()
    {
        NodeEntry[] nodes = [Node("a", "cut=g", "ap=app"), Node("c", "ap=other", As("urn:shared-host")), Node("e", "ap=other", As("urn:their-host"))];
        var reads = Reads(new Dictionary<string, TimeSpan> { ["urn:shared-host"] = TimeSpan.Zero, ["urn:their-host"] = TimeSpan.Zero }) with
        {
            SinceOwnRead = new Dictionary<string, TimeSpan> { ["urn:shared-host"] = TimeSpan.Zero },
        };

        var verdict = CutoverGateEvaluator.Evaluate(nodes, "app", "a#router", ["g"], Fresh, reads);

        verdict.Blocker.Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter);
        verdict.StreamReaders.Should().Equal("urn:shared-host");
    }

    [Theory]
    [InlineData(100, true)]
    [InlineData(0, false)]
    public void A_group_that_reads_both_kinds_of_stream_is_judged_by_its_last_read_on_each(int sinceOwnRead, bool accounted)
    {
        // The application's node stopped with its router 100 s ago; a node of another application under the same identity reads a shared stream now.
        NodeEntry[] nodes = [Node("a", "cut=g", "ap=app"), Entry("x", ["ap=app", As("urn:host")], TimeSpan.FromSeconds(100), left: true), Node("c", "ap=other", As("urn:host"))];
        var reads = Reads(new Dictionary<string, TimeSpan> { ["urn:host"] = TimeSpan.Zero }) with
        {
            SinceOwnRead = new Dictionary<string, TimeSpan> { ["urn:host"] = TimeSpan.FromSeconds(sinceOwnRead) },
        };

        var verdict = CutoverGateEvaluator.Evaluate(nodes, "app", "a#router", ["g"], Fresh, reads);

        verdict.Blocker.Should().Be(accounted ? null : CutoverGateEvaluator.StreamReaderWithoutRouter);
    }

    [Fact]
    public async Task A_listing_made_before_the_node_list_was_read_is_that_much_older_against_a_departing_entry()
    {
        var streams = Streams("urn:stopped");
        streams.SinceRead["urn:stopped"] = TimeSpan.FromSeconds(60);
        streams.Read();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Entry("x", ["ap=app", As("urn:stopped")], TimeSpan.FromSeconds(100), left: true)]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter, "the read is 40 s later than the entry, past two refresh intervals");

        _clock.Advance(TimeSpan.FromSeconds(10));
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("stream_keys_pending", "the node list is 10 s newer than the listing, so its entry is 30 s older than the read");
    }

    [Fact]
    public async Task A_router_entry_that_is_stale_accounts_for_nothing()
    {
        var streams = Streams("urn:old");
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Entry("y", ["ap=app", As("urn:old")], Fresh + TimeSpan.FromSeconds(1), left: false)]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter);
    }

    [Fact]
    public async Task A_gate_with_no_stream_reader_source_does_not_look_for_readers()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task A_gate_with_no_stream_listing_yet_stays_closed_and_opens_once_one_is_made()
    {
        var streams = new FakeStreamReaders(_clock);
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();

        (await cutovers.RefreshAsync(Ct)).Should().BeFalse("the pass is retried with backoff");

        cutovers.Hold().Should().Be("stream_readers_unreadable", "what was not listed is not known to be absent");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        streams.Read();
        await OpenAsync(cutovers, streams);
        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task The_stream_keys_are_listed_again_before_a_switch_is_recorded_and_a_reader_found_then_holds_it()
    {
        var streams = Streams();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("stream_keys_pending", "the listing at hand may be older than a stream an older node created");
        streams.KeyRequests.Should().Be(1);
        _store.Log.Should().NotContain("commit:g");

        await cutovers.RefreshAsync(Ct);
        streams.KeyRequests.Should().Be(1, "the listing that was asked for is waited for, not asked for again");
        _store.Log.Should().NotContain("commit:g");

        streams.Groups.Add("urn:old-build");
        streams.Read();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter);
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);

        streams.Groups.Clear();
        streams.Read();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("stream_keys_pending", "the keys listed before the reader showed up are not the keys listed for this switch");
        streams.KeyRequests.Should().Be(2);

        streams.Read();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
    }

    [Fact]
    public async Task A_group_that_cuts_over_while_the_stream_keys_are_listed_waits_for_a_listing_that_began_after_it_did()
    {
        var streams = Streams();
        var cutOver = new HashSet<string> { "g" };
        var cutovers = Coordinator("a", cutOver.Contains, streams: streams, format: _ => WriteFormats.MessagePack);
        var later = cutovers.GroupFor("h");
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "cut=h", "ap=app")]);
        cutovers.Want(cutovers.GroupFor("g"), true);
        await cutovers.RefreshAsync(Ct);
        streams.KeyRequests.Should().Be(1);

        // The second group cuts over while the listing the first asked for is under way.
        cutOver.Add("h");
        TestSettings.Refresh(_settings[cutovers]);
        cutovers.EvaluateCutovers();
        cutovers.Want(later, true);
        await cutovers.RefreshAsync(Ct);
        streams.Read(answers: 1);
        await cutovers.RefreshAsync(Ct);

        _store.Log.Should().Contain("commit:g").And.NotContain("commit:h", "a stream created before the second group cut over may have been passed by the listing already");
        streams.KeyRequests.Should().Be(2);
        cutovers.Hold().Should().Be("stream_keys_pending");

        streams.Read();
        await cutovers.RefreshAsync(Ct);
        _store.Log.Should().Contain("commit:h");
        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task Groups_that_wait_together_are_recorded_on_one_listing_of_the_stream_keys()
    {
        var streams = Streams();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.GroupFor("h");
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "cut=h", "ap=app")]);
        cutovers.Hold();

        await OpenAsync(cutovers, streams);

        streams.KeyRequests.Should().Be(1);
        _store.Log.Should().Contain("commit:g").And.Contain("commit:h");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_group_that_withdraws_or_stops_asking_and_comes_back_while_the_stream_keys_are_listed_waits_for_a_listing_that_began_after_it_did(bool withdraws)
    {
        var streams = Streams();
        var cutOver = new HashSet<string> { "g", "h" };
        var cutovers = Coordinator("a", cutOver.Contains, streams: streams, format: _ => WriteFormats.MessagePack);
        var second = cutovers.GroupFor("h");
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "cut=h", "ap=app")]);
        cutovers.Want(cutovers.GroupFor("g"), true);
        cutovers.Want(second, true);
        await cutovers.RefreshAsync(Ct);
        streams.KeyRequests.Should().Be(1);

        // Between two passes, while the listing both groups wait for is under way.
        if (withdraws)
        {
            cutOver.Remove("h");
            TestSettings.Refresh(_settings[cutovers]);
            cutovers.EvaluateCutovers();
            cutOver.Add("h");
            TestSettings.Refresh(_settings[cutovers]);
            cutovers.EvaluateCutovers();
        }
        else
        {
            cutovers.Want(second, false);
            cutovers.Want(second, true);
        }

        streams.Read(answers: 1);
        await cutovers.RefreshAsync(Ct);

        _store.Log.Should().Contain("commit:g").And.NotContain("commit:h", "a stream created before the group came back may have been passed by the listing already");
        streams.KeyRequests.Should().Be(2);
        cutovers.Hold().Should().Be("stream_keys_pending");

        streams.Read();
        await cutovers.RefreshAsync(Ct);
        _store.Log.Should().Contain("commit:h");
        cutovers.Hold().Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_group_that_withdraws_or_stops_asking_and_comes_back_while_its_acknowledgements_are_read_is_not_recorded_on_the_listing_it_had(bool withdraws)
    {
        var streams = Streams();
        var cutOver = new HashSet<string> { "g" };
        var cutovers = Coordinator("a", cutOver.Contains, streams: streams, format: _ => WriteFormats.MessagePack);
        var group = cutovers.GroupFor("g");
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Want(group, true);
        await cutovers.RefreshAsync(Ct);
        streams.Read();

        // Inside the pass that records the switch, after the listing was found to answer the group's request.
        _store.DuringAckRead = () =>
        {
            _store.DuringAckRead = null;
            if (withdraws)
            {
                cutOver.Remove("g");
                TestSettings.Refresh(_settings[cutovers]);
                cutovers.EvaluateCutovers();
                cutOver.Add("g");
                TestSettings.Refresh(_settings[cutovers]);
                cutovers.EvaluateCutovers();
            }
            else
            {
                cutovers.Want(group, false);
                cutovers.Want(group, true);
            }
        };
        await cutovers.RefreshAsync(Ct);

        _store.Log.Should().Contain("acks:g").And.NotContain("commit:g", "a stream created before the group came back may have been passed by the listing already");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
        cutovers.Hold().Should().Be("stream_keys_pending");

        await cutovers.RefreshAsync(Ct);
        streams.KeyRequests.Should().Be(2, "the group asks for a listing of its own");
        _store.Log.Should().NotContain("commit:g");

        streams.Read();
        await cutovers.RefreshAsync(Ct);
        _store.Log.Should().Contain("commit:g");
        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task A_group_that_was_not_wanted_for_a_pass_while_the_stream_keys_are_listed_waits_for_a_listing_of_its_own()
    {
        var streams = Streams();
        var held = new HashSet<string>();
        var cutovers = Coordinator("a", _ => true, streams: streams, switchHold: held.Contains);
        cutovers.GroupFor("h");
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "cut=h", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        streams.KeyRequests.Should().Be(1);

        // A key move holds the second group's switch for one pass of the listing, and lets it go before the listing ends.
        held.Add("h");
        await cutovers.RefreshAsync(Ct);
        held.Clear();
        streams.Read(answers: 1);
        await cutovers.RefreshAsync(Ct);

        _store.Log.Should().Contain("commit:g").And.NotContain("commit:h", "the listing was not asked for by a group that is wanted now");
        streams.KeyRequests.Should().Be(2);

        streams.Read();
        await cutovers.RefreshAsync(Ct);
        _store.Log.Should().Contain("commit:h");
        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task A_switch_is_not_recorded_on_stream_keys_that_grew_as_old_as_the_upgrade_hold_while_the_acknowledgements_were_read()
    {
        var streams = Streams();
        streams.MaxKeyAge = TimeSpan.FromSeconds(60);
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);

        // The keys take 45 s to list, and the acknowledgements 20 s to read: 65 s, which a view may age and the keys of a 60 s hold may not.
        var keysAt = _clock.GetTimestamp();
        _clock.Advance(TimeSpan.FromSeconds(45));
        streams.Read(keysAt);
        _store.DuringAckRead = () => _clock.Advance(TimeSpan.FromSeconds(20));
        (await cutovers.RefreshAsync(Ct)).Should().BeFalse();

        cutovers.Hold().Should().Be("view_stale");
        _store.Log.Should().NotContain("commit:g");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
    }

    [Fact]
    public async Task A_switch_is_not_recorded_when_the_listing_of_the_stream_keys_and_the_reads_after_it_took_longer_than_a_view_may_age()
    {
        var streams = Streams();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);

        // The keys take 100 s to list, and the acknowledgements 60 s to read: a stream created as the listing began is 160 s unseen.
        var keysAt = _clock.GetTimestamp();
        _clock.Advance(TimeSpan.FromSeconds(100));
        streams.Read(keysAt);
        _store.DuringAckRead = () => _clock.Advance(TimeSpan.FromSeconds(60));
        (await cutovers.RefreshAsync(Ct)).Should().BeFalse();

        cutovers.Hold().Should().Be("view_stale");
        _store.Log.Should().NotContain("commit:g");
    }

    [Fact]
    public async Task Stream_keys_that_are_as_old_as_the_upgrade_hold_close_the_gate_whenever_the_last_pass_ran()
    {
        var streams = Streams();
        streams.MaxKeyAge = TimeSpan.FromSeconds(150);
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        var keysAt = _clock.GetTimestamp();
        streams.Read();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();

        // The groups are read on every interval, while no listing of the keys succeeds: the keys stay those of the switch.
        for (var elapsed = TimeSpan.Zero; elapsed < TimeSpan.FromSeconds(135); elapsed += TimeSpan.FromSeconds(15))
        {
            _clock.Advance(TimeSpan.FromSeconds(15));
            streams.Read(keysAt);
            await cutovers.RefreshAsync(Ct);
        }

        cutovers.Hold().Should().BeNull();
        _clock.Advance(TimeSpan.FromSeconds(15));
        cutovers.Hold().Should().Be("view_stale", "a stream created as the keys were listed must be found before the hold that began then ends");
        streams.Read(keysAt);
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("stream_readers_unreadable");
    }

    [Fact]
    public async Task The_gate_tells_the_listing_the_identities_a_young_live_router_entry_accounts_for_wanted_or_not()
    {
        var streams = Streams();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange(
        [
            Node("a", "cut=g", "ap=app", As("urn:host-a?zone=1")),
            Entry("left", ["ap=app", As("urn:left")], TimeSpan.Zero, left: true),
            Entry("quiet", ["ap=app", As("urn:quiet")], Fresh - TimeSpan.FromSeconds(44), left: false),
        ]);

        await cutovers.RefreshAsync(Ct);

        streams.Accounted.Should().BeEquivalentTo(["a", "urn:host-a?zone=1", "urn:host-a?stack="], "an entry that left, or that is within three intervals of stale, may be gone by the next listing");
        streams.Accounted!.Contains("URN:HOST-A?ZONE=1").Should().BeTrue();
    }

    [Fact]
    public async Task A_group_that_was_not_looked_up_is_not_taken_to_have_been_read_before_its_router_left()
    {
        var groups = new FakeStreamGroups();
        groups.Add("s1", "urn:x", TimeSpan.FromSeconds(100));
        var streams = new StreamReaders(_ => Task.FromResult<IReadOnlyList<StreamKey>>([new("s1", Own: false)]), groups, new FormatNegotiationOptions { MaxViewAge = MaxViewAge }, _clock, TimeSpan.FromSeconds(15), [], NullLogger.Instance);
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app"), Node("x", "cut=g", "ap=app", As("urn:x"))]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        await streams.ReadAsync(Ct);
        groups.Lookups.Should().Be(0, "a live router entry accounts for the group");

        // The router is found to have left 100 s ago, with the listing still the one that skipped the lookup.
        _store.Nodes[1] = Entry("x", ["ap=app", As("urn:x")], TimeSpan.FromSeconds(100), left: true);
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter, "a group that was not looked up counts as read when it was listed, which is after the router left");

        await streams.ReadAsync(Ct);
        groups.Lookups.Should().Be(1);
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("stream_keys_pending", "the lookup places the read 100 s back, which the departing entry accounts for");
    }

    [Fact]
    public async Task A_pass_that_took_long_to_fail_still_waits_for_its_backoff()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Down = true;
        _store.BeforeFailure = () => _clock.Advance(TimeSpan.FromSeconds(20));

        // No format is wanted, so a pass reads the group's state and nothing else: one failed call is one failed pass.
        cutovers.RequestRefresh();
        cutovers.Start();
        await PollAsync(cutovers);
        await PollAsync(cutovers);
        await PollAsync(cutovers);
        _store.Failures.Should().Be(3, "the pass that was asked for and its first two retries are due within a poll");

        // The third failure waits 2 s, counted from when it failed and not from when it began 20 s earlier.
        await PollAsync(cutovers);
        _store.Failures.Should().Be(3);
        await PollAsync(cutovers);
        _store.Failures.Should().Be(4);
        _core!.BeginStop();
    }

    [Fact]
    public async Task A_group_that_is_already_switched_needs_no_new_listing_of_the_stream_keys()
    {
        var streams = Streams();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        _store.Set("g", SwitchRead.Switched);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().BeNull();
        streams.KeyRequests.Should().Be(0);
    }

    [Fact]
    public async Task A_pass_never_waits_for_the_stream_listing_so_the_state_of_its_groups_stays_read()
    {
        var scan = new TaskCompletionSource<IReadOnlyList<StreamKey>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var streams = new StreamReaders(_ => scan.Task, new FakeStreamGroups(), new FormatNegotiationOptions { MaxViewAge = MaxViewAge }, _clock, TimeSpan.FromSeconds(15), [], NullLogger.Instance);
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        var listing = streams.ReadAsync(Ct);

        var pass = cutovers.RefreshAsync(Ct);

        pass.IsCompleted.Should().BeTrue("a listing of a large keyspace takes longer than a group's state stays valid");
        cutovers.GroupFor("g").StateKnown(_clock, cutovers.StateValidity).Should().BeTrue();
        cutovers.Hold().Should().Be("stream_readers_unreadable");
        scan.SetResult([]);
        await listing;
    }

    [Fact]
    public async Task A_started_coordinator_runs_the_stream_listing_and_a_listing_that_changed_wakes_a_pass()
    {
        var streams = Streams("urn:old-build");
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();

        cutovers.Start();
        await streams.Running.WaitAsync(Ct);
        await PollAsync(cutovers);
        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter, "the pass the first question asked for has run");

        streams.Groups.Clear();
        streams.Read();
        await PollAsync(cutovers);

        streams.KeyRequests.Should().Be(1, "a pass ran a poll after the listing, long before the refresh interval, and came to record the switch");
        _core!.BeginStop();
    }

    [Fact]
    public async Task A_node_without_the_cutover_that_joins_while_no_stream_listing_succeeds_closes_the_gate()
    {
        var streams = Streams();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await OpenAsync(cutovers, streams);
        cutovers.Hold().Should().BeNull();

        // No listing succeeds from here on, so the last one stands; the node list is still read.
        _clock.Advance(TimeSpan.FromSeconds(30));
        _store.Nodes.Add(Node("b", "ap=app"));
        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("node_not_cut_over");
    }

    [Fact]
    public async Task A_blocker_in_the_node_list_is_what_holds_the_gate_when_the_stream_listing_is_too_old_to_use()
    {
        var streams = Streams();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await OpenAsync(cutovers, streams);

        _clock.Advance(MaxViewAge + TimeSpan.FromSeconds(1));
        _store.Nodes.Add(Node("b", "ap=app"));
        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("node_not_cut_over", "the node list is judged first, so the last decision does not stand in for it");
    }

    [Fact]
    public async Task A_stream_listing_that_stops_being_made_keeps_an_open_gate_until_it_is_too_old_and_never_opens_a_closed_one()
    {
        var streams = Streams();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await OpenAsync(cutovers, streams);
        cutovers.Hold().Should().BeNull();

        _clock.Advance(MaxViewAge);
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull("the last listing stands until it is too old, as for an unreadable node list");

        _clock.Advance(TimeSpan.FromSeconds(1));
        cutovers.Hold().Should().Be("view_stale", "the view is as old as the listing it rests on, whenever the last pass ran");
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("stream_readers_unreadable");

        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("stream_readers_unreadable", "a closed gate is not opened by a listing that is too old to show who reads now");
    }

    [Fact]
    public async Task A_gate_that_a_stream_reader_holds_is_not_opened_by_listings_that_fail()
    {
        var streams = Streams("urn:old-build");
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter);

        _clock.Advance(MaxViewAge);
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be(CutoverGateEvaluator.StreamReaderWithoutRouter, "the last listing stands while it is not too old");

        _clock.Advance(TimeSpan.FromSeconds(1));
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("stream_readers_unreadable", "a reader that can no longer be seen is not a reader that left");
        _store.Log.Should().NotContain("commit:g");
    }

    [Fact]
    public async Task The_view_is_as_old_as_the_node_list_read_it_rests_on_and_a_switch_is_not_recorded_on_one_that_grew_too_old()
    {
        var streams = Streams();
        var cutovers = Coordinator("a", _ => true, streams: streams);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        streams.Read();

        // The pass is slow after it read the node list: a router that has not cut over joins meanwhile.
        _store.DuringAckRead = () =>
        {
            _clock.Advance(MaxViewAge + TimeSpan.FromSeconds(1));
            _store.Nodes.Add(Node("b", "ap=app"));
        };
        (await cutovers.RefreshAsync(Ct)).Should().BeFalse();

        cutovers.Hold().Should().Be("view_stale");
        _store.Log.Should().NotContain("commit:g");
        _store.StateOf("g").Should().Be(SwitchRead.Unswitched);
    }

    [Fact]
    public async Task An_open_gate_goes_stale_by_the_age_of_the_reads_not_by_the_end_of_the_pass()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        _store.DuringAckRead = () => _clock.Advance(TimeSpan.FromSeconds(100));

        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();

        _clock.Advance(TimeSpan.FromSeconds(21));
        cutovers.Hold().Should().Be("view_stale", "the node list was read 121 s ago");
    }

    [Fact]
    public async Task A_library_advertisement_that_a_router_entry_names_with_as_is_attributed()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app", As("urn:host")), Library("urn:host")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().BeNull("the router identity differs from the application's own source, which as names");
        _store.StateOf("g").Should().Be(SwitchRead.Switched);
    }

    [Fact]
    public async Task A_library_advertisement_that_no_as_names_and_that_has_no_router_identity_still_holds_the_gate()
    {
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app", As("urn:host")), Library("urn:other-host")]);
        cutovers.Hold();

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be(CutoverGateEvaluator.UnattributedNode);
    }

    // The pass that finds the gate ready asks for the stream keys to be listed again, and the one after the listing records the switch.
    private static async Task OpenAsync(CutoverCoordinator cutovers, FakeStreamReaders streams)
    {
        await cutovers.RefreshAsync(Ct);
        streams.Read();
        await cutovers.RefreshAsync(Ct);
    }

    private static StreamReads Reads(IReadOnlyDictionary<string, TimeSpan> sinceRead) =>
        new(sinceRead, new Dictionary<string, TimeSpan>(), TimeSpan.Zero, TimeSpan.FromSeconds(30));

    private static string As(string id)
    {
        var tokens = new List<string>();
        new ApplicationTokens(id).AddTo(tokens);
        return tokens.Single();
    }

    private static NodeEntry Node(string node, params string[] tokens) => Entry(node, tokens, TimeSpan.Zero, left: false);

    private static NodeEntry Entry(string node, string[] tokens, TimeSpan age, bool left) =>
        new(node + RouterAdvertisement.FieldSuffix, new RouterAdvertisement(node, "b", tokens, left).Encode(), age);

    private static NodeEntry Library(string node) => new(node, "lib=3.2.0;inst=x;vr=json", TimeSpan.Zero);

    private FakeStreamReaders Streams(params string[] groups)
    {
        var streams = new FakeStreamReaders(_clock);
        streams.Groups.AddRange(groups);
        streams.Read();
        return streams;
    }

    // One poll of the started coordinator, waited for until it has run.
    private async Task PollAsync(CutoverCoordinator cutovers)
    {
        await _clock.WaitForTimersAsync(() => _clock.HasTimerDueIn(cutovers.PollInterval));
        _clock.Advance(cutovers.PollInterval);
        await _clock.WaitForTimersAsync(() => _clock.HasTimerDueIn(cutovers.PollInterval));
    }

    private CutoverCoordinator Coordinator(string node, Func<string, bool> cutoverWhen, string scope = "app", IStreamReaders? streams = null, ILogger? logger = null, Func<string, string?>? format = null, Func<string, bool>? switchHold = null)
    {
        var core = new RouterCore(_clock, TestSettings.Of(_ => false), NullLogger.Instance);
        var setting = TestSettings.Of(cutoverWhen);
        var cutovers = new CutoverCoordinator(core, setting, _store, scope, TimeSpan.FromSeconds(15), MaxViewAge, logger ?? NullLogger.Instance) { OwnField = node + RouterAdvertisement.FieldSuffix, StreamReaders = streams, WriteFormat = format is null ? null : TestSettings.Of(format), SwitchHold = switchHold };
        _settings[cutovers] = setting;
        _core = core;
        core.Cutovers = cutovers;
        cutovers.GroupFor("g");
        return cutovers;
    }
}
