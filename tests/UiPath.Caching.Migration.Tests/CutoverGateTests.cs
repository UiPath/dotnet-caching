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
        var cutovers = Coordinator("a", _ => true);
        cutovers.EvaluateCutovers();
        _store.Nodes.AddRange([Node("a", "cut=g", "ap=app")]);
        cutovers.Hold();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();

        _store.Down = true;
        (await cutovers.RefreshAsync(Ct)).Should().BeFalse();
        _clock.Advance(MaxViewAge - TimeSpan.FromSeconds(1));
        cutovers.Hold().Should().BeNull("Redis is down, and the last view is still young");
        _clock.Advance(TimeSpan.FromSeconds(2));

        cutovers.Hold().Should().Be("view_stale");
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
    private static NodeEntry Node(string node, params string[] tokens) => Entry(node, tokens, TimeSpan.Zero, left: false);

    private static NodeEntry Entry(string node, string[] tokens, TimeSpan age, bool left) =>
        new(node + RouterAdvertisement.FieldSuffix, new RouterAdvertisement(node, "b", tokens, left).Encode(), age);

    private static NodeEntry Library(string node) => new(node, "lib=3.2.0;inst=x;vr=json", TimeSpan.Zero);

    private CutoverCoordinator Coordinator(string node, Func<string, bool> cutoverWhen, string scope = "app")
    {
        var core = new RouterCore(_clock, TestSettings.Of(_ => false), NullLogger.Instance);
        var setting = TestSettings.Of(cutoverWhen);
        var cutovers = new CutoverCoordinator(core, setting, _store, scope, TimeSpan.FromSeconds(15), MaxViewAge, NullLogger.Instance) { OwnField = node + RouterAdvertisement.FieldSuffix };
        _settings[cutovers] = setting;
        core.Cutovers = cutovers;
        cutovers.GroupFor("g");
        return cutovers;
    }
}
