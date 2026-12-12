using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

// The drained side of the set caches on the masters: what it holds, how long a scan is reused, and the approved discard through SDELD.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class SetDrainGateTests(RedisContainerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("S4", "fwd", DrainSides.Old)]
    [InlineData("S4", "rev", DrainSides.New)]
    [InlineData("S1", "fwd", DrainSides.New)]
    [InlineData("S2", "fwd", DrainSides.New)]
    [InlineData("S0", "none", null)]
    [InlineData("S3", "fwd", null)]
    [InlineData("S1", "rev", null)]
    [InlineData("S5", "fwd", null)]
    public void The_drained_side_is_the_one_the_next_step_leaves_behind(string state, string direction, string? side) =>
        SetDrainGate.DrainedSide(PlannerKit.State(state, direction)).Should().Be(side);

    [Fact]
    public async Task A_side_holds_the_sets_of_the_group_set_caches_and_nothing_else()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var (gate, old, standard) = GateFor(kit, fixture.ServerVersion);
        await kit.Db.SetAddAsync(old + "a", ["1", "2"]);
        await kit.Db.SetAddAsync(old + "b", "1");
        await kit.Db.StringSetAsync(old + "s", "a string under the pattern");
        await kit.Db.SetAddAsync(standard + "a", "1");
        await kit.Db.SetAddAsync(kit.Group + ":x:a", "of a string cache");

        var residue = await gate.ResidueAsync(kit.Group, "id1", DrainSides.Old, Ct);

        residue.Sets.Should().Equal((old + "a", 2L), (old + "b", 1L));
        residue.ToString().Should().Be("sets=2,members=3");
        (await gate.ResidueAsync(kit.Group, "id1", DrainSides.New, Ct)).Sets.Should().Equal((standard + "a", 1L));
        (await gate.ResidueAsync("another", "id1", DrainSides.Old, Ct)).IsEmpty.Should().BeTrue("the group has no set cache");
    }

    [Fact(Timeout = 60000)]
    public async Task A_step_never_waits_on_the_pages_of_a_count_and_a_count_is_fresh_from_its_end()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var pace = new HeldScanPace();
        var (gate, old, _) = GateFor(kit, fixture.ServerVersion, pace: pace);
        foreach (var name in new[] { "a", "b", "c" })
        {
            await kit.Db.SetAddAsync(old + name, "1");
        }

        var read = gate.LatestResidueAsync(kit.Group, "id1", DrainSides.Old, ct);
        await pace.Asked.Task.WaitAsync(ct);

        read.IsCompleted.Should().BeTrue("a rollback or close decision does not wait on the pages of the count");
        (await read).Should().BeNull("no count has finished");
        (await gate.LatestResidueAsync(kit.Group, "id1", DrainSides.Old, ct)).Should().BeNull("the count still runs");

        kit.Time.Advance(SetDrainGate.ReuseFor);
        pace.Release();
        await gate.Flights(kit.Group).WaitAsync(ct);

        (await gate.LatestResidueAsync(kit.Group, "id1", DrainSides.Old, ct))!.Members.Should().Be(3, "a count is fresh from its end, not its start");
    }

    [Fact(Timeout = 60000)]
    public async Task A_held_receiving_count_outlives_its_window_and_starts_none_but_only_for_its_own_state()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var pace = new HeldScanPace(open: true);
        var (gate, _, standard) = GateFor(kit, fixture.ServerVersion, pace: pace);
        _ = await gate.LatestResidueAsync(kit.Group, "id1", DrainSides.New, ct);
        await gate.Flights(kit.Group);
        (await gate.LatestResidueAsync(kit.Group, "id1", DrainSides.New, ct))!.IsEmpty.Should().BeTrue();
        gate.Span(kit.Group, "id1", DrainSides.New)!.Value.Ended.Should().NotBeNull();
        kit.Time.Advance(SetDrainGate.ReuseFor * 2);

        (await gate.LatestResidueAsync(kit.Group, "id1", DrainSides.New, ct, hold: true))!.IsEmpty.Should().BeTrue("the round carries the count on");
        gate.Unread(kit.Group).Should().BeFalse("a held count starts none");
        gate.Span(kit.Group, "id2", DrainSides.New).Should().BeNull();
        await kit.Db.SetAddAsync(standard + "a", "1");
        await kit.Db.SetAddAsync(standard + "b", "1");
        pace.Close();
        (await gate.LatestResidueAsync(kit.Group, "id2", DrainSides.New, ct, hold: true)).Should().BeNull("a count is held only for the state it began under");
        await pace.Asked.Task.WaitAsync(ct);
        pace.Release();
        await gate.Flights(kit.Group).WaitAsync(ct);
    }

    [Fact]
    public async Task A_scan_is_reused_for_a_while_and_only_under_the_same_identity()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var (gate, old, _) = GateFor(kit, fixture.ServerVersion);
        await kit.Db.SetAddAsync(old + "a", "1");
        (await gate.ResidueAsync(kit.Group, "id1", DrainSides.Old, Ct)).Members.Should().Be(1);
        await kit.Db.SetAddAsync(old + "a", "2");

        (await gate.ResidueAsync(kit.Group, "id1", DrainSides.Old, Ct)).Members.Should().Be(1, "the scan is reused");
        (await gate.ResidueAsync(kit.Group, "id2", DrainSides.Old, Ct)).Members.Should().Be(2, "another identity scans again");
        kit.Time.Advance(SetDrainGate.ReuseFor);
        (await gate.ResidueAsync(kit.Group, "id1", DrainSides.Old, Ct)).Members.Should().Be(2);
    }

    [Fact]
    public async Task A_discard_deletes_each_set_that_still_holds_its_approved_count_and_keeps_one_that_changed()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await CopiedAsync(kit);
        var (gate, old, _) = GateFor(kit, fixture.ServerVersion);
        await kit.Db.SetAddAsync(old + "a", ["1", "2"]);
        await kit.Db.SetAddAsync(old + "b", "1");
        await kit.Db.SetAddAsync(old + "c", "1");
        var approved = await gate.ResidueAsync(kit.Group, state.Id, DrainSides.Old, Ct);
        await kit.Db.SetRemoveAsync(old + "a", "1");
        await kit.Db.KeyDeleteAsync(old + "c");

        var (deleted, isVoid) = await gate.DiscardAsync(kit.Group, state, DrainSides.Old, approved);

        (deleted, isVoid).Should().Be((1, true), "a set whose count changed voids the approval; one that is gone does not");
        (await kit.Db.KeyExistsAsync(old + "b")).Should().BeFalse();
        (await kit.Db.SetLengthAsync(old + "a")).Should().Be(1, "a pop since the approval keeps the set");
        (await gate.ResidueAsync(kit.Group, state.Id, DrainSides.Old, Ct)).Sets.Should().Equal([(old + "a", 1L)], "a discard drops the reused scan");
    }

    [Fact]
    public async Task A_held_residue_is_recounted_on_its_own_keys_and_only_an_empty_recount_scans_again()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var (gate, old, _) = GateFor(kit, fixture.ServerVersion);
        await kit.Db.SetAddAsync(old + "a", ["1", "2"]);
        (await gate.ResidueAsync(kit.Group, "id1", DrainSides.Old, Ct)).Members.Should().Be(2);
        await kit.Db.SetRemoveAsync(old + "a", "1");
        await kit.Db.SetAddAsync(old + "b", "1");
        kit.Time.Advance(SetDrainGate.ReuseFor);

        (await gate.ResidueAsync(kit.Group, "id1", DrainSides.Old, Ct)).Sets.Should().Equal([(old + "a", 1L)], "a recount reads only the keys it holds");

        await kit.Db.KeyDeleteAsync(old + "a");
        kit.Time.Advance(SetDrainGate.ReuseFor);
        (await gate.ResidueAsync(kit.Group, "id1", DrainSides.Old, Ct)).Sets.Should().Equal([(old + "b", 1L)], "an empty recount is confirmed by a scan");
    }

    [Fact]
    public async Task A_set_cache_that_already_keys_the_new_side_is_never_counted_or_discarded()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var (gate, _, standard) = GateFor(kit, fixture.ServerVersion, newKeys: true);
        await kit.Db.SetAddAsync(standard + "a", "1");

        gate.Holds(kit.Group).Should().BeFalse();
        (await gate.ResidueAsync(kit.Group, "id1", DrainSides.New, Ct)).IsEmpty.Should().BeTrue("its live sets are on the side the drain reads");
    }

    [Theory]
    [InlineData("S1:fwd:0")]
    [InlineData("S1:fwd:0|S2:fwd:0")]
    [InlineData("S1:fwd:0|S3:fwd:1|S4:fwd:1|S1:rev:1|S3:rev:1|S4:rev:1")]
    public async Task A_discard_on_the_way_back_deletes_the_approved_sets_of_the_new_side(string path)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await WalkAsync(kit, path);
        var (gate, _, standard) = GateFor(kit, fixture.ServerVersion);
        await kit.Db.SetAddAsync(standard + "a", ["1", "2"]);
        SetDrainGate.DrainedSide(state).Should().Be(DrainSides.New);
        var approved = await gate.ResidueAsync(kit.Group, state.Id, DrainSides.New, Ct);

        (await gate.DiscardAsync(kit.Group, state, DrainSides.New, approved)).Should().Be((1, false));
        (await kit.Db.KeyExistsAsync(standard + "a")).Should().BeFalse();
    }

    [Fact]
    public async Task A_discard_never_deletes_the_target()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await CopiedAsync(kit);
        var (gate, _, standard) = GateFor(kit, fixture.ServerVersion);
        await kit.Db.SetAddAsync(standard + "a", "1");
        var target = await gate.ResidueAsync(kit.Group, state.Id, DrainSides.New, Ct);

        (await gate.DiscardAsync(kit.Group, state, DrainSides.New, target)).Should().Be((0, false), "a refusal on the target does not void the approval");
        (await kit.Db.KeyExistsAsync(standard + "a")).Should().BeTrue();
    }

    [Fact]
    public async Task An_approved_discard_stores_what_the_drained_side_holds_and_needs_a_set_there()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var (gate, old, _) = GateFor(kit, fixture.ServerVersion);
        var commands = new StageCommands(kit.Store, kit.Scripts, kit.Names, gate);
        var confirm = ApprovalKinds.ConfirmTexts[ApprovalKinds.DrainDiscard];
        await kit.InitAsync("a");
        (await commands.ApproveAsync(kit.Group, ApprovalKinds.DrainDiscard, confirm, "op", Ct)).Should().Be(ApproveResult.NotApplicable, "off leaves no side behind");
        var state = await CopiedAsync(kit, init: false);
        (await commands.ApproveAsync(kit.Group, ApprovalKinds.DrainDiscard, confirm, "op", Ct)).Should().Be(ApproveResult.NotApplicable, "the old side holds no set");
        (await new StageCommands(kit.Store, kit.Scripts, kit.Names).ApproveAsync(kit.Group, ApprovalKinds.DrainDiscard, confirm, "op", Ct)).Should().Be(ApproveResult.NotApplicable, "a node with no set cache has nothing to cover");
        await kit.Db.SetAddAsync(old + "a", ["1", "2"]);
        kit.Time.Advance(SetDrainGate.ReuseFor);

        (await commands.ApproveAsync(kit.Group, ApprovalKinds.DrainDiscard, confirm, "op", Ct)).Should().Be(ApproveResult.Stored);

        var stored = (await kit.Store.ReadAsync(kit.Group, Ct))!;
        Approval.ValidFor(stored, ApprovalKinds.DrainDiscard)!.Evidence.Should().Be(new SetResidue([(old + "a", 2)]).Digest);
        Approval.Covers(stored, new SetResidue([(old + "a", 2)])).Should().BeTrue();
        Approval.Covers(stored, new SetResidue([(old + "a", 1)])).Should().BeFalse();
        state.Identity.Should().Be(stored.Identity);
    }

    internal static (SetDrainGate Gate, string Old, string Standard) GateFor(StateKit kit, Version version, bool newKeys = false, IScanPace? pace = null)
    {
        var standard = kit.Group + ":n:";
        var old = newKeys ? standard : kit.Group + ":l:";
        var set = new KeyMoveCache("q", kit.Group, true, false, false, null, old + "*", k => old + k, k => k.StartsWith(old, StringComparison.Ordinal) ? k[old.Length..] : null, standard + "*", k => standard + k, k => k.StartsWith(standard, StringComparison.Ordinal) ? k[standard.Length..] : null, Kind: KeyMoveKind.Set);
        var strings = new KeyMoveCache("x", kit.Group, false, false, false, null, kit.Group + ":x:*", k => kit.Group + ":x:" + k, k => k, kit.Group + ":y:*", k => kit.Group + ":y:" + k, k => k);
        var scanner = new MasterScanner(kit.Mux.GetServers, kit.Topology, kit.Db.Database, string.Empty, kit.Time, TimeSpan.Zero, pageSize: pace is null ? 500 : 1, pace: pace);
        return (new SetDrainGate(scanner, kit.ControlDb, new MoveScripts(kit.ControlDb, true, version), kit.Names, [set, strings], kit.Time), old, standard);
    }

    private static async Task<StateRecord> CopiedAsync(StateKit kit, bool init = true)
    {
        var state = init ? await kit.InitAsync("a") : (await kit.Store.ReadAsync(kit.Group, Ct))!;
        return await StepsAsync(kit, state, "S1:fwd:0|S3:fwd:1|S4:fwd:1");
    }

    private static async Task<StateRecord> WalkAsync(StateKit kit, string path) => await StepsAsync(kit, await kit.InitAsync("a"), path);

    private static async Task<StateRecord> StepsAsync(StateKit kit, StateRecord state, string path)
    {
        foreach (var step in path.Split('|'))
        {
            var (next, direction, nPop) = step.Split(':') is [var s, var d, var n] ? (s, d, int.Parse(n, System.Globalization.CultureInfo.InvariantCulture)) : throw new ArgumentException(step, nameof(path));
            (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(state), StateKit.TargetFrom(state, next, direction, nPop), null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed, step);
            state = (await kit.Store.ReadAsync(kit.Group, Ct))!;
        }

        return state;
    }

    // Holds every continuing page until released.
    private sealed class HeldScanPace : IScanPace
    {
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile bool _open;

        public HeldScanPace(bool open = false) => _open = open;

        public TaskCompletionSource Asked { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Close() => _open = false;

        public void Release() => _release.TrySetResult();

        public ValueTask WaitAsync(CancellationToken cancellationToken)
        {
            if (_open)
            {
                return ValueTask.CompletedTask;
            }

            Asked.TrySetResult();
            return new ValueTask(_release.Task.WaitAsync(cancellationToken));
        }
    }
}
