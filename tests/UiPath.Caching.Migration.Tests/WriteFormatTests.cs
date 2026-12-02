using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

public sealed class WriteFormatTests
{
    private static readonly TimeSpan MaxViewAge = TimeSpan.FromMinutes(2);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 11, 21, 12, 0, 0, TimeSpan.Zero));
    private readonly FakeCutoverStore _store = new();
    private readonly Dictionary<string, string?> _format = [];
    private readonly Dictionary<string, bool> _cutOver = [];
    private PolledGroups<bool>? _cutoverSetting;
    private PolledGroups<string?>? _formatSetting;
    private bool _formatThrows;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true, false, false, false, null, "A wants it and nothing else does: a group that does not want it and has not cut over holds nothing")]
    [InlineData(true, false, true, false, null, "an unwanted group that has cut over but not acknowledged holds nothing either")]
    [InlineData(true, false, true, true, null, "an unwanted group that has cut over and acknowledged is not needed and not recorded")]
    [InlineData(true, true, false, false, "group_not_cut_over", "a wanted group that has not cut over holds every wanted group")]
    [InlineData(true, true, true, false, "unacknowledged", "a wanted group that has cut over but not acknowledged holds every wanted group")]
    [InlineData(true, true, true, true, null, "every wanted group has cut over and acknowledged")]
    [InlineData(false, true, true, true, null, "only B wanted: A needs nothing")]
    [InlineData(false, true, false, false, "group_not_cut_over", "only B wanted and it has not cut over")]
    [InlineData(false, false, true, true, "format_not_wanted", "no group wants it")]
    public async Task The_gate_is_over_the_wanted_groups_only(bool aWanted, bool bWanted, bool bCutOver, bool bAcked, string? hold, string because)
    {
        var cutovers = Coordinator("a");
        var a = cutovers.GroupFor("A");
        var b = cutovers.GroupFor("B");
        _cutOver["A"] = true;
        Poll();
        _cutOver["B"] = bCutOver;
        Poll();
        if (bCutOver && !bAcked)
        {
            // A call that started on the old path before the cutover applied is still running, so the group is applied and not yet acknowledged.
            b.TryBeginSource().Should().BeTrue();
        }

        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);
        cutovers.Want(a, aWanted);
        cutovers.Want(b, bWanted);

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be(hold, because);
        _store.StateOf("A").Should().Be(hold is null && aWanted ? SwitchRead.Switched : SwitchRead.Unswitched, "the switch is recorded only when the gate opens");
        _store.StateOf("B").Should().Be(hold is null && bWanted ? SwitchRead.Switched : SwitchRead.Unswitched, "an unwanted group is never recorded as switched");
    }

    [Fact]
    public async Task Nothing_wanted_keeps_the_gate_closed_and_records_nothing()
    {
        var cutovers = Coordinator("a");
        cutovers.GroupFor("A");
        _cutOver["A"] = true;
        Poll();
        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("format_not_wanted");
        _store.Log.Should().NotContain("commit:A");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_wanted_group_waits_to_switch_until_its_move_ends(bool writing)
    {
        var moving = false;
        var cutovers = ReadyCoordinator(out var group, _ => moving);
        _format[group.Group] = "messagepack";
        Poll();
        cutovers.Want(group, true);
        moving = true;
        if (writing)
        {
            group.EnterWriting();
        }

        try
        {
            await cutovers.RefreshAsync(Ct);

            group.Wanted.Should().BeFalse();
            group.Switched.Should().BeFalse();
            _store.Log.Should().NotContain("commit:A");
        }
        finally
        {
            if (writing)
            {
                group.ExitWriting();
            }
        }

        moving = false;
        cutovers.Want(group, true);
        await cutovers.RefreshAsync(Ct);

        _store.Log.Should().ContainSingle(entry => entry == "commit:A");
        group.Switched.Should().BeTrue();
    }

    [Fact]
    public async Task A_move_that_starts_during_the_acknowledgement_read_prevents_the_switch()
    {
        var moving = false;
        var cutovers = ReadyCoordinator(out var group, _ => moving);
        _format[group.Group] = "messagepack";
        Poll();
        cutovers.Want(group, true);
        _store.DuringAckRead = () => moving = true;

        await cutovers.RefreshAsync(Ct);

        _store.Log.Should().Contain("acks:A").And.NotContain("commit:A");
        group.Switched.Should().BeFalse();
        group.Wanted.Should().BeFalse();
    }

    [Fact]
    public async Task One_closed_wanted_group_holds_the_others_and_the_group_that_is_ready_writes_the_envelope()
    {
        var cutovers = Coordinator("a");
        var a = cutovers.GroupFor("A");
        var b = cutovers.GroupFor("B");
        _cutOver["A"] = true;
        Poll();
        _cutOver["B"] = false;
        Poll();
        _format["A"] = "messagepack";
        Poll();
        _format["B"] = "messagepack";
        Poll();
        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);
        var selector = new WriteFormatSelector(cutovers.WriteFormat!, cutovers, NullLogger.Instance);

        selector.PolicyFor(a);
        selector.PolicyFor(b);
        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("group_not_cut_over");
        selector.PolicyFor(a).Should().BeSameAs(WriteFormats.Envelope, "A is ready by itself, but the gate is one for every wanted group");
        _store.StateOf("A").Should().Be(SwitchRead.Unswitched);

        _cutOver["B"] = true;
        Poll();
        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);
        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().BeNull();
        selector.PolicyFor(a).Should().BeSameAs(WriteFormats.MessagePackPolicy);
        selector.PolicyFor(b).Should().BeSameAs(WriteFormats.MessagePackPolicy);
    }

    [Fact]
    public async Task A_wanted_group_that_goes_back_to_json_stops_holding_the_others_without_a_write()
    {
        var cutovers = Coordinator("a");
        var a = cutovers.GroupFor("A");
        var b = cutovers.GroupFor("B");
        _cutOver["A"] = true;
        Poll();
        _cutOver["B"] = false;
        Poll();
        _format["A"] = "messagepack";
        Poll();
        _format["B"] = "messagepack";
        Poll();
        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);
        cutovers.Want(a, true);
        cutovers.Want(b, true);
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("group_not_cut_over");

        _format["B"] = "json";
        Poll();
        cutovers.EvaluateCutovers();
        await cutovers.RefreshAsync(Ct);

        b.Wanted.Should().BeFalse();
        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public async Task A_group_that_asks_after_the_gate_was_computed_is_not_covered_until_the_next_pass()
    {
        var cutovers = Coordinator("a");
        var a = cutovers.GroupFor("A");
        var b = cutovers.GroupFor("B");
        _cutOver["A"] = true;
        Poll();
        _cutOver["B"] = true;
        Poll();
        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);
        cutovers.Want(a, true);
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();

        cutovers.Want(b, true);

        cutovers.Hold().Should().Be("group_not_evaluated", "B was not part of the view the gate was opened from, and its switch is not recorded");
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().BeNull();
        _store.StateOf("B").Should().Be(SwitchRead.Switched);
    }

    [Fact]
    public async Task A_node_that_joins_without_the_cutover_closes_the_gate_and_the_group_writes_the_envelope_again()
    {
        var cutovers = Coordinator("a");
        var a = cutovers.GroupFor("A");
        _cutOver["A"] = true;
        Poll();
        _format["A"] = "messagepack";
        Poll();
        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);
        var selector = new WriteFormatSelector(cutovers.WriteFormat!, cutovers, NullLogger.Instance);
        selector.PolicyFor(a);
        await cutovers.RefreshAsync(Ct);
        selector.PolicyFor(a).Should().BeSameAs(WriteFormats.MessagePackPolicy);

        _store.Nodes.Add(Node("late", "ap=app"));
        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("node_not_cut_over");
        selector.PolicyFor(a).Should().BeSameAs(WriteFormats.Envelope);
        a.Switched.Should().BeTrue("the switch is not undone, only the write format is held");
    }

    [Theory]
    [InlineData("messagepack", true)]
    [InlineData("MessagePack", true)]
    [InlineData("json", false)]
    [InlineData("JSON", false)]
    [InlineData(null, false)]
    public async Task A_group_writes_messagepack_only_for_that_answer_once_it_is_switched_and_the_gate_is_open(string? answer, bool messagePack)
    {
        var cutovers = ReadyCoordinator(out var a);
        var selector = new WriteFormatSelector(TestSettings.Of<string?>(_ => answer), cutovers, NullLogger.Instance);
        selector.PolicyFor(a);
        await cutovers.RefreshAsync(Ct);

        var policy = selector.PolicyFor(a);

        policy.Should().BeSameAs(messagePack ? WriteFormats.MessagePackPolicy : WriteFormats.Envelope);
        a.Wanted.Should().Be(messagePack);
    }

    [Fact]
    public void A_group_that_wants_messagepack_writes_the_envelope_until_it_is_switched_and_asking_makes_it_wanted()
    {
        var cutovers = Coordinator("a");
        var a = cutovers.GroupFor("A");
        _cutOver["A"] = true;
        Poll();
        cutovers.EvaluateCutovers();
        var selector = new WriteFormatSelector(TestSettings.Of<string?>(_ => "messagepack"), cutovers, NullLogger.Instance);

        selector.PolicyFor(a).Should().BeSameAs(WriteFormats.Envelope);

        a.Wanted.Should().BeTrue();
    }

    [Fact]
    public async Task A_setting_that_was_never_read_writes_the_envelope_and_a_failed_read_keeps_the_last_answer()
    {
        var cutovers = ReadyCoordinator(out var a);
        var throwing = true;
        var setting = TestSettings.Of<string?>(_ => throwing ? throw new InvalidOperationException("no such tenant") : "messagepack");
        var selector = new WriteFormatSelector(setting, cutovers, NullLogger.Instance);

        var policy = () => selector.PolicyFor(a);

        policy.Should().NotThrow().Subject.Should().BeSameAs(WriteFormats.Envelope);
        a.Wanted.Should().BeFalse("a setting that was never read clears the wanted bit, as an answer that is not messagepack does");
        throwing = false;
        TestSettings.Refresh(setting);
        selector.PolicyFor(a);
        await cutovers.RefreshAsync(Ct);
        selector.PolicyFor(a).Should().BeSameAs(WriteFormats.MessagePackPolicy, "the first answer that can be read is used");
        throwing = true;
        TestSettings.Refresh(setting);
        selector.PolicyFor(a).Should().BeSameAs(WriteFormats.MessagePackPolicy, "a read that fails keeps the last answer");
        a.Wanted.Should().BeTrue();
    }

    [Fact]
    public async Task An_answer_that_names_no_known_format_writes_the_envelope_and_does_not_count_as_wanted()
    {
        var cutovers = ReadyCoordinator(out var a);
        var selector = new WriteFormatSelector(TestSettings.Of<string?>(_ => "xml"), cutovers, NullLogger.Instance);

        selector.PolicyFor(a).Should().BeSameAs(WriteFormats.Envelope);

        a.Wanted.Should().BeFalse();
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("format_not_wanted");
    }

    [Fact]
    public async Task Without_a_write_format_setting_the_gate_is_over_every_group_as_before()
    {
        var core = new RouterCore(_clock, TestSettings.Of(_ => false), NullLogger.Instance);
        var cutovers = new CutoverCoordinator(core, TestSettings.Of(g => g == "A"), _store, "app", TimeSpan.FromSeconds(15), MaxViewAge, NullLogger.Instance) { OwnField = "n1" + RouterAdvertisement.FieldSuffix };
        core.Cutovers = cutovers;
        cutovers.GroupFor("A");
        cutovers.GroupFor("B");
        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);
        cutovers.Hold().Should().Be("no_view");

        await cutovers.RefreshAsync(Ct);

        cutovers.Hold().Should().Be("group_not_cut_over", "the unwanted group B holds the gate when no setting says which groups want it");
    }

    [Fact]
    public async Task A_durable_group_whose_wanted_bit_is_cleared_before_its_write_is_still_checked_for_its_own_coverage()
    {
        var cutovers = Coordinator("a");
        var a = cutovers.GroupFor("A");
        var b = cutovers.GroupFor("B");
        _cutOver["A"] = true;
        Poll();
        _cutOver["B"] = true;
        Poll();
        _format["A"] = "messagepack";
        Poll();
        _format["B"] = "messagepack";
        Poll();
        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);
        var selector = new WriteFormatSelector(cutovers.WriteFormat!, cutovers, NullLogger.Instance);
        selector.PolicyFor(a);
        selector.PolicyFor(b);
        await cutovers.RefreshAsync(Ct);
        Advertise("a", cutovers);
        await cutovers.RefreshAsync(Ct);
        selector.PolicyFor(b).Should().BeSameAs(WriteFormats.MessagePackPolicy, "B is switched and durable");

        // B goes back to JSON, and a peer that never cut over for B joins: the view the gate now opens from is A's alone.
        _format["B"] = "json";
        Poll();
        cutovers.EvaluateCutovers();
        _store.Nodes.Add(Node("peer", "ap=app", RouterAdvertisement.Cutover + "A"));
        await cutovers.RefreshAsync(Ct);
        b.Wanted.Should().BeFalse();
        b.Durable.Should().BeTrue();
        cutovers.Hold().Should().BeNull("A alone is wanted, and the view covers it");

        // The interleaving: a B write that read messagepack, then lost its wanted bit to a concurrent JSON answer before the gate check.
        cutovers.HoldFor(b).Should().NotBeNull("B itself is not covered by the A-only view, whatever its wanted bit says");
        using (new WriteLease(WriteFormats.MessagePackPolicy, Enter(b)))
        {
            cutovers.Hold().Should().NotBeNull("the library's own check during the write covers the writing group too");
        }

        cutovers.Hold().Should().BeNull();
    }

    [Fact]
    public void A_setting_that_stays_unknown_is_reported_once_and_a_valid_answer_ends_it()
    {
        var cutovers = ReadyCoordinator(out var a);
        var logger = new CountingLogger();
        var answer = "xml";
        var setting = TestSettings.Of<string?>(_ => answer);
        var selector = new WriteFormatSelector(setting, cutovers, logger);

        for (var i = 0; i < 5; i++)
        {
            selector.PolicyFor(a).Should().BeSameAs(WriteFormats.Envelope);
        }

        logger.Warnings.Should().Be(1);
        answer = "json";
        TestSettings.Refresh(setting);
        selector.PolicyFor(a);
        answer = "xml";
        TestSettings.Refresh(setting);
        selector.PolicyFor(a);
        logger.Warnings.Should().Be(2, "a valid answer in between ends the report, so the next failure is new");
    }

    [Fact]
    public async Task A_setting_that_was_never_read_clears_the_wanted_bit_at_a_pass_and_a_failed_read_keeps_it()
    {
        _formatThrows = true;
        var cutovers = ReadyCoordinator(out var a);
        new WriteFormatSelector(TestSettings.Of<string?>(_ => "messagepack"), cutovers, NullLogger.Instance).PolicyFor(a);
        a.Wanted.Should().BeTrue();

        cutovers.EvaluateCutovers();

        a.Wanted.Should().BeFalse("a group whose setting was never read holds the gate no longer");
        await cutovers.RefreshAsync(Ct);
        cutovers.Hold().Should().Be("format_not_wanted");
    }

    [Fact]
    public void A_setting_that_fails_after_a_good_read_keeps_the_wanted_bit_at_a_pass()
    {
        var cutovers = ReadyCoordinator(out var a);
        _format["A"] = "messagepack";
        Poll();
        new WriteFormatSelector(cutovers.WriteFormat!, cutovers, NullLogger.Instance).PolicyFor(a);
        a.Wanted.Should().BeTrue();

        _formatThrows = true;
        Poll();
        cutovers.EvaluateCutovers();

        a.Wanted.Should().BeTrue("a read that fails keeps the last answer");
    }

    [Theory]
    [InlineData("success")]
    [InlineData("throw")]
    [InlineData("cancel")]
    public async Task A_messagepack_write_keeps_its_group_in_the_gate_while_the_store_write_runs_and_not_after_it_ends(string end)
    {
        var (selector, cutovers, a) = await ReadySelectorAsync();
        var store = new FakeMigrationCache();
        var blocked = new TaskCompletionSource<StoreOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        store.Write = (_, token) => blocked.Task.WaitAsync(token);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var client = new LibraryPathClient<Item>(store, new FakeConnection(), key => key, () => TimeSpan.FromSeconds(30), () => selector.Select(a));
        a.Writing.Should().BeFalse();

        var write = client.SetAsync("k", new Item("v"), null, cancel.Token).AsTask();

        a.Writing.Should().BeTrue("the lease is held while the store write blocks");
        store.WritePolicies.Should().ContainSingle().Which.Should().BeSameAs(WriteFormats.MessagePackPolicy);
        cutovers.Hold().Should().BeNull();
        switch (end)
        {
            case "success":
                blocked.SetResult(StoreOutcome.Committed);
                break;
            case "throw":
                blocked.SetException(new InvalidOperationException("store down"));
                break;
            default:
                await cancel.CancelAsync();
                break;
        }

        await Task.WhenAny(write).WaitAsync(TimeSpan.FromSeconds(5), Ct);

        write.IsCompleted.Should().BeTrue();
        a.Writing.Should().BeFalse("the lease ends with the write, whatever ended it");
    }

    [Fact]
    public async Task A_group_that_is_not_ready_reads_with_the_envelope_policy_and_a_ready_one_with_none()
    {
        var cutovers = ReadyCoordinator(out var a);
        _format["A"] = "messagepack";
        Poll();
        var selector = new WriteFormatSelector(cutovers.WriteFormat!, cutovers, NullLogger.Instance);
        var store = new FakeMigrationCache();
        var client = new LibraryPathClient<Item>(store, new FakeConnection(), key => key, () => TimeSpan.FromSeconds(30), () => selector.Select(a), () => WriteFormatSelector.ReadPolicy(a));

        await client.ReadAsync("k", Ct);
        selector.PolicyFor(a);
        await client.ReadAsync("k", Ct);
        await cutovers.RefreshAsync(Ct);
        await client.ReadAsync("k", Ct);
        _format["A"] = "json";
        Poll();
        selector.PolicyFor(a);
        await client.ReadAsync("k", Ct);

        store.ReadPolicies.Should().HaveCount(4);
        store.ReadPolicies[0].Should().BeSameAs(WriteFormats.Envelope, "the group never asked for MessagePack");
        store.ReadPolicies[1].Should().BeSameAs(WriteFormats.Envelope, "it asked but is not switched yet");
        store.ReadPolicies[2].Should().BeNull("it is switched and durable, so the stack default applies as before");
        store.ReadPolicies[3].Should().BeSameAs(WriteFormats.Envelope, "it stopped asking");
    }

    private static GroupCutover Enter(GroupCutover group)
    {
        group.EnterWriting();
        return group;
    }

    private static NodeEntry Node(string node, params string[] tokens) =>
        new(node + RouterAdvertisement.FieldSuffix, new RouterAdvertisement(node, "b", tokens, false).Encode(), TimeSpan.Zero);

    private async Task<(WriteFormatSelector Selector, CutoverCoordinator Cutovers, GroupCutover Cutover)> ReadySelectorAsync()
    {
        var cutovers = ReadyCoordinator(out var a);
        _format["A"] = "messagepack";
        Poll();
        var selector = new WriteFormatSelector(cutovers.WriteFormat!, cutovers, NullLogger.Instance);
        selector.PolicyFor(a);
        await cutovers.RefreshAsync(Ct);
        selector.PolicyFor(a).Should().BeSameAs(WriteFormats.MessagePackPolicy);
        return (selector, cutovers, a);
    }

    private CutoverCoordinator ReadyCoordinator(out GroupCutover a, Func<string, bool>? switchHold = null)
    {
        var cutovers = Coordinator("a", switchHold);
        a = cutovers.GroupFor("A");
        _cutOver["A"] = true;
        Poll();
        cutovers.EvaluateCutovers();
        Advertise("a", cutovers);
        return cutovers;
    }

    private CutoverCoordinator Coordinator(string node, Func<string, bool>? switchHold = null)
    {
        var core = new RouterCore(_clock, TestSettings.Of(_ => false), NullLogger.Instance);
        _cutoverSetting = TestSettings.Of(group => _cutOver.GetValueOrDefault(group));
        _formatSetting = TestSettings.Of<string?>(group => _formatThrows ? throw new InvalidOperationException("no such tenant") : _format.GetValueOrDefault(group));
        var cutovers = new CutoverCoordinator(core, _cutoverSetting, _store, "app", TimeSpan.FromSeconds(15), MaxViewAge, NullLogger.Instance)
        {
            OwnField = node + RouterAdvertisement.FieldSuffix,
            WriteFormat = _formatSetting,
            SwitchHold = switchHold,
        };
        core.Cutovers = cutovers;
        return cutovers;
    }

    private void Poll()
    {
        if (_cutoverSetting is not null)
        {
            TestSettings.Refresh(_cutoverSetting);
        }

        if (_formatSetting is not null)
        {
            TestSettings.Refresh(_formatSetting);
        }
    }

    // The only node: its own entry carries the cutover of every group it has acknowledged.
    private void Advertise(string node, CutoverCoordinator cutovers)
    {
        var tokens = new List<string> { "ap=app" };
        cutovers.AddTo(tokens);
        _store.Nodes.RemoveAll(entry => entry.Field.StartsWith(node, StringComparison.Ordinal));
        _store.Nodes.Add(Node(node, [.. tokens]));
    }
}
