using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using InterceptingProxy = UiPath.Caching.Tests.Redis.InterceptingProxy;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The stored replica mode of each side, and the rule a write follows from it.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class ReplicaModesTests(TwoServerFixture fixture)
{
    private const string SecondToken = "fedcba9876543210fedcba9876543210";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(nameof(RecordSide.Src))]
    [InlineData(nameof(RecordSide.Dst))]
    public async Task A_stored_mode_decides_the_rule(string name)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var side = Enum.Parse<RecordSide>(name);
        var modes = kit.ModesOn(kit.RawDst);

        var claim = await kit.ModeClaimAsync();

        (await modes.SwapAsync(side, ReplicaMode.Confirmed, null, claim, Ct)).Should().BeTrue();
        (await new ReplicaRules(modes, _ => false).OfAsync(side)).Should().Be(ReplicaRule.Acknowledged);
        (await modes.SwapAsync(side, ReplicaMode.Unconfirmed, ReplicaMode.Confirmed, claim, Ct)).Should().BeTrue();
        (await new ReplicaRules(modes, _ => true).OfAsync(side)).Should().Be(ReplicaRule.Unconfirmed);

        var other = side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;
        (await modes.ReadAsync(other, Ct)).Should().BeNull("each side has its own mode");
        (await kit.RawDst.StringGetAsync(kit.Placement.Names(RecordSide.Dst).ReplicaMode(TwoServerKit.App, SideCapabilities.Label(side)))).ToString().Should().Be("unconfirmed");
    }

    [Theory]
    [InlineData(true, nameof(ReplicaRule.Acknowledged))]
    [InlineData(false, nameof(ReplicaRule.Unconfirmed))]
    public async Task Before_a_start_the_nodes_own_probe_decides(bool probed, string rule)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var rules = new ReplicaRules(kit.ModesOn(kit.RawDst), _ => probed);

        (await rules.OfAsync(RecordSide.Src)).Should().Be(Enum.Parse<ReplicaRule>(rule));
    }

    [Fact]
    public async Task A_mode_that_cannot_be_read_keeps_the_last_one()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        using var unreadable = new KeyMoveMeterRecorder(KeyMoveTelemetry.ReplicaModeUnreadableInstrument, null!);
        var modes = kit.ModesOn(kit.DstDb);
        await kit.PlantModeAsync(RecordSide.Src, ReplicaMode.Confirmed);
        var rules = new ReplicaRules(modes, _ => false);
        (await rules.OfAsync(RecordSide.Src)).Should().Be(ReplicaRule.Acknowledged);

        FailDestinationReads(kit);

        (await rules.OfAsync(RecordSide.Src)).Should().Be(ReplicaRule.Acknowledged);
        (await rules.OfAsync(RecordSide.Dst)).Should().Be(ReplicaRule.Unconfirmed, "no mode was read for this side");
        (await new ReplicaRules(modes, _ => true).OfAsync(RecordSide.Dst)).Should().Be(ReplicaRule.Acknowledged, "with no earlier read the probe decides");
        unreadable.Measured.Should().NotBeEmpty();
    }

    [Fact]
    public async Task A_mode_lost_in_a_failover_falls_back_to_the_probe()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var modes = kit.ModesOn(kit.DstDb);
        await kit.PlantModeAsync(RecordSide.Src, ReplicaMode.Confirmed);
        var rules = new ReplicaRules(modes, _ => false);
        (await rules.OfAsync(RecordSide.Src)).Should().Be(ReplicaRule.Acknowledged);

        await kit.RawDst.KeyDeleteAsync(kit.Placement.Names(RecordSide.Dst).ReplicaMode(TwoServerKit.App, "src"));

        (await rules.OfAsync(RecordSide.Src)).Should().Be(ReplicaRule.Unconfirmed);
        FailDestinationReads(kit);
        (await rules.OfAsync(RecordSide.Src)).Should().Be(ReplicaRule.Unconfirmed, "the last read found no mode");
    }

    [Fact]
    public async Task A_swap_against_an_older_value_is_refused()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var modes = kit.ModesOn(kit.RawDst);
        var claim = await kit.ModeClaimAsync();
        (await modes.SwapAsync(RecordSide.Src, ReplicaMode.Confirmed, null, claim, Ct)).Should().BeTrue();

        (await modes.SwapAsync(RecordSide.Src, ReplicaMode.Unconfirmed, null, claim, Ct)).Should().BeFalse();
        (await modes.SwapAsync(RecordSide.Src, ReplicaMode.Confirmed, ReplicaMode.Unconfirmed, claim, Ct)).Should().BeFalse();

        (await modes.ReadAsync(RecordSide.Src, Ct)).Should().Be(ReplicaMode.Confirmed);
    }

    [Theory]
    [InlineData(true, ClaimGrammar.Open, false)]
    [InlineData(false, ClaimGrammar.Open, false)]
    [InlineData(true, ClaimGrammar.Pending, true)]
    [InlineData(false, ClaimGrammar.Pending, true)]
    public async Task A_swap_for_a_claim_that_is_not_held_changes_nothing(bool scripts, string held, bool otherToken)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var modes = kit.ModesOn(kit.RawDst, scripts);
        var planted = await kit.ModeClaimAsync(held);

        // The late write of a start, or one with another token.
        var claim = planted with { Status = ClaimGrammar.Pending, Token = otherToken ? SecondToken : planted.Token };

        (await modes.SwapAsync(RecordSide.Dst, ReplicaMode.Unconfirmed, null, claim, Ct)).Should().BeFalse();
        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();

        await kit.PlantModeAsync(RecordSide.Dst, ReplicaMode.Confirmed);
        (await modes.SwapAsync(RecordSide.Dst, ReplicaMode.Unconfirmed, ReplicaMode.Confirmed, claim, Ct)).Should().BeFalse();
        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().Be(ReplicaMode.Confirmed);
    }

    [Theory]
    [InlineData(true, "nothing", true)]
    [InlineData(false, "nothing", true)]
    [InlineData(true, "id", false)]
    [InlineData(false, "id", false)]
    [InlineData(true, "marker", false)]
    [InlineData(false, "marker", false)]
    [InlineData(true, "approval", false)]
    [InlineData(false, "approval", false)]
    [InlineData(true, "approval_gone", false)]
    [InlineData(false, "approval_gone", false)]
    public async Task A_swap_under_an_approval_needs_the_state_it_was_read_from(bool scripts, string changed, bool written)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var modes = kit.ModesOn(kit.RawDst, scripts);
        var claim = await ApprovedClaimAsync(kit);
        await ChangeStateAsync(kit, changed);

        (await modes.SwapAsync(RecordSide.Dst, ReplicaMode.Confirmed, null, claim, Ct)).Should().Be(written);

        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().Be(written ? ReplicaMode.Confirmed : null);
    }

    [Theory]
    [InlineData("id")]
    [InlineData("marker")]
    [InlineData("approval")]
    public async Task A_state_that_changes_after_it_was_read_stores_no_mode_without_scripts(string changed)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var claim = await ApprovedClaimAsync(kit);
        var modes = kit.ModesOn(BeforeEveryExec(kit.RawDst, () => ChangeStateAsync(kit, changed)), scripts: false);

        (await modes.SwapAsync(RecordSide.Dst, ReplicaMode.Confirmed, null, claim, Ct)).Should().BeFalse();

        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_claim_that_changes_after_it_was_read_stores_no_mode_without_scripts()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var claim = await kit.ModeClaimAsync();
        var modes = kit.ModesOn(BeforeEveryExec(kit.RawDst, () => kit.ModeClaimAsync(token: SecondToken)), scripts: false);

        (await modes.SwapAsync(RecordSide.Dst, ReplicaMode.Confirmed, null, claim, Ct)).Should().BeFalse();

        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(true, "")]
    [InlineData(false, "")]
    [InlineData(true, "|x|y")]
    [InlineData(false, "|x|y")]
    public async Task A_malformed_claim_row_stores_no_mode(bool scripts, string tail)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var modes = kit.ModesOn(kit.RawDst, scripts);
        var claim = await kit.ModeClaimAsync();

        // The held status and token in front of a row of too few or too many parts.
        var row = $"{claim.Status}|{claim.Token}|{(tail.Length == 0 ? string.Empty : InstanceMoveClaim.Descriptor)}{tail}";
        await kit.RawDst.HashSetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group, row);

        (await modes.SwapAsync(RecordSide.Dst, ReplicaMode.Confirmed, null, claim, Ct)).Should().BeFalse();

        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(true, "")]
    [InlineData(false, "")]
    [InlineData(true, "Confirmed!")]
    [InlineData(false, "Confirmed!")]
    public async Task A_text_that_is_no_mode_is_replaced_only_for_the_held_claim(bool scripts, string text)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var modes = kit.ModesOn(kit.RawDst, scripts);
        var claim = await kit.ModeClaimAsync();
        await kit.RawDst.StringSetAsync(kit.Placement.Names(RecordSide.Dst).ReplicaMode(TwoServerKit.App, "src"), text);

        (await modes.SwapAsync(RecordSide.Src, ReplicaMode.Confirmed, null, claim with { Token = SecondToken }, Ct)).Should().BeFalse();
        (await modes.SwapAsync(RecordSide.Src, ReplicaMode.Confirmed, null, claim, Ct)).Should().BeTrue();

        (await modes.ReadAsync(RecordSide.Src, Ct)).Should().Be(ReplicaMode.Confirmed);
    }

    [Fact]
    public async Task An_unknown_text_reads_as_no_mode()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.RawDst.StringSetAsync(kit.Placement.Names(RecordSide.Dst).ReplicaMode(TwoServerKit.App, "src"), "Confirmed!");

        (await kit.ModesOn(kit.RawDst).ReadAsync(RecordSide.Src, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task The_modes_are_removed_when_the_last_move_ends(bool onSource, bool onDestination)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.SeedAsync();
        var second = kit.Group + "b";
        (await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await rk.Kit.PlantModeAsync(RecordSide.Src, ReplicaMode.Confirmed);
        await rk.Kit.PlantModeAsync(RecordSide.Dst, ReplicaMode.Unconfirmed);

        // The claim admits one instance move at a time, so the other group's open move is written as it stands, on one claim or both.
        var other = new ClaimValue(ClaimGrammar.Pending, SecondToken, InstanceMoveClaim.Descriptor, string.Empty).Text;
        if (onSource)
        {
            await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + second, other);
        }

        if (onDestination)
        {
            await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + second, other);
        }

        (await rk.Steps.ReleaseIdleAsync(kit.Group, InstanceRecoveryKit.Token, null, Ct)).Should().Be(ClaimOutcome.Done);

        (await rk.Modes.ReadAsync(RecordSide.Src, Ct)).Should().Be(ReplicaMode.Confirmed);
        (await rk.Modes.ReadAsync(RecordSide.Dst, Ct)).Should().Be(ReplicaMode.Unconfirmed);

        // The second move ends on both claims.
        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + second, other);
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + second, other);
        (await rk.Steps.ReleaseIdleAsync(second, SecondToken, null, Ct)).Should().Be(ClaimOutcome.Done);

        (await rk.Modes.ReadAsync(RecordSide.Src, Ct)).Should().BeNull();
        (await rk.Modes.ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_way_back_goes_on_while_the_destination_does_not_answer()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(StoredModes: true));
        var seeded = await kit.SeedAsync();
        var cut = new TwoServerKit.Cut(RecordSide.Src, "CTLSYNC", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        (await kit.RunAsync(seeded, TwoServerKit.Target(seeded))).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        cut.Lift();
        using var unreadable = new KeyMoveMeterRecorder(KeyMoveTelemetry.ReplicaModeUnreadableInstrument, null!);
        FailDestinationReads(kit);

        var result = await kit.Sequence.AbandonAsync(kit.Group, false, 3, null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        unreadable.Measured.Should().Contain(measured => measured.Tags["side"] == SideCapabilities.Label(RecordSide.Src));
        (await kit.RecordAsync(RecordSide.Src))["id"].Should().Be((await kit.ReadStateAsync())!.Id);
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task An_enrollment_on_an_unconfirmed_side_takes_no_node_list_from_ROLE(bool registered, bool enabled)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(
            fixture, new(ExpectedReplicas: 1, NodeListRegistered: registered, StoredModes: true));
        var kit = recovery.Kit;
        await recovery.Kit.PlantModeAsync(RecordSide.Src, ReplicaMode.Unconfirmed);
        await recovery.Kit.PlantModeAsync(RecordSide.Dst, ReplicaMode.Unconfirmed);
        kit.WaitAcknowledgments = (_, _) => 0;
        kit.ReplicaRole = _ => FakeRoles.Master(1);

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().Be(enabled ? MoveScripts.StateCreated : MoveScripts.StateNotInitial, "a registered node list still decides");
    }

    [Theory]
    [InlineData(1, 1L, false, 4)]
    [InlineData(1, 0L, false, 4)]
    [InlineData(1, 0L, true, 4)]
    [InlineData(0, 0L, false, 0)]
    public async Task An_enrollment_after_a_missed_probe_asks_the_listed_replicas_and_goes_on_without_them(int listed, long acknowledged, bool refused, int waits)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(
            fixture, new(ExpectedReplicas: listed, NodeListRegistered: false, StoredModes: true));
        var kit = recovery.Kit;
        var sent = 0;
        kit.ReplicaRole = _ => FakeRoles.Master(listed);
        kit.WaitAcknowledgments = (_, _) =>
        {
            Interlocked.Increment(ref sent);
            return refused ? throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'wait' command") : acknowledged;
        };

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().Be(MoveScripts.StateCreated);
        sent.Should().Be(waits);
    }

    [Fact]
    public async Task Replicas_that_fall_silent_during_an_enrollment_do_not_keep_the_group_out()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(
            fixture, new(ExpectedReplicas: 1, NodeListRegistered: false, StoredModes: true));
        var kit = recovery.Kit;
        var sent = 0;
        kit.ReplicaRole = _ => FakeRoles.Master(1);

        // The pending records are held, and nothing after them.
        kit.WaitAcknowledgments = (_, _) => Interlocked.Increment(ref sent) <= 2 ? 1 : 0;

        var first = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);
        var second = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        first.Code.Should().Be(MoveScripts.StateNotInitial, "the replicas fell silent in this one");
        second.Code.Should().Be(MoveScripts.StateCreated);
    }

    [Fact]
    public async Task A_server_without_replicas_is_enrolled_under_an_empty_node_list()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(ExpectedReplicas: 0, StoredModes: true));
        var kit = recovery.Kit;
        kit.ReplicaRole = _ => FakeRoles.Master(0);

        // The faked ROLE is answered only while WAIT is faked too.
        kit.WaitAcknowledgments = (_, _) => 0;

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().Be(MoveScripts.StateCreated);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_recovery_of_a_lost_mirror_settle_removes_the_modes(bool replyLost)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.SeedAsync();
        (await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await StoreModesAsync(rk);
        var mode = replyLost ? TwoServerKit.CutMode.Lost : TwoServerKit.CutMode.Down;
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "claim", mode, times: 1);
        kit.Cuts.Add(cut);

        (await rk.Steps.ReleaseIdleAsync(kit.Group, InstanceRecoveryKit.Token, null, Ct)).Should().NotBe(ClaimOutcome.Done);
        cut.Fired.Should().Be(1);
        (await rk.Modes.ReadAsync(RecordSide.Src, Ct)).Should().Be(ReplicaMode.Confirmed);

        await rk.Recovery.RefreshAsync(kit.Group, await kit.ReadStateAsync(), Ct);

        (await rk.MirrorFieldAsync()).Should().StartWith("idle|");
        await ShouldHoldModesAsync(rk, held: false);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_released_pend_removes_the_modes_only_without_another_open_move(bool another)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.SeedAsync();
        (await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await StoreModesAsync(rk);
        if (another)
        {
            await OpenOtherMoveAsync(rk);
        }

        (await rk.Steps.ReleasePendAsync(kit.Group, InstanceRecoveryKit.Token, Ct)).Should().BeTrue();

        await ShouldHoldModesAsync(rk, held: another);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(false, true, true)]
    public async Task A_move_pended_before_the_modes_are_removed_keeps_them(bool scripts, bool betweenReadAndDelete, bool sameGroup = false)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.SeedAsync();
        (await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await StoreModesAsync(rk);
        var pends = 0;

        async Task PendElsewhereAsync()
        {
            if (Interlocked.Increment(ref pends) == 1)
            {
                await (sameGroup ? OpenAgainAsync(rk) : OpenOtherMoveAsync(rk));
            }
        }

        var real = kit.ModesOn(betweenReadAndDelete ? BeforeEveryExec(kit.RawDst, PendElsewhereAsync) : kit.DstDb, scripts);

        async Task<bool> ClearAfterThePendAsync()
        {
            await PendElsewhereAsync();
            return await real.ClearAsync(Ct);
        }

        var delayed = InterceptingProxy.Wrap<IReplicaModes>(real, (method, _) =>
        {
            if (method.Name != nameof(IReplicaModes.ClearAsync))
            {
                return InterceptingProxy.Proceed;
            }

            return betweenReadAndDelete ? InterceptingProxy.Proceed : ClearAfterThePendAsync();
        });

        (await Steps(rk, delayed).ReleaseIdleAsync(kit.Group, InstanceRecoveryKit.Token, null, Ct)).Should().Be(ClaimOutcome.Done);

        pends.Should().BePositive();
        await ShouldHoldModesAsync(rk, held: true);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_modes_are_removed_when_no_move_is_open_with_or_without_scripts(bool scripts)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.SeedAsync();
        (await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await StoreModesAsync(rk);

        (await Steps(rk, kit.ModesOn(kit.DstDb, scripts)).ReleaseIdleAsync(kit.Group, InstanceRecoveryKit.Token, null, Ct)).Should().Be(ClaimOutcome.Done);

        await ShouldHoldModesAsync(rk, held: false);
    }

    [Fact]
    public async Task A_claim_read_that_fails_keeps_the_modes_and_raises_an_alert()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.SeedAsync();
        (await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await StoreModesAsync(rk);
        var steps = Steps(rk, rk.Modes, _ => Task.FromException<ClaimRecord>(new RedisTimeoutException(CommandFlags.None, "The claim read failed.", CommandStatus.Sent)));

        (await steps.ReleaseIdleAsync(kit.Group, InstanceRecoveryKit.Token, null, Ct)).Should().Be(ClaimOutcome.Done);

        await ShouldHoldModesAsync(rk, held: true);
        rk.Alerts.Should().Contain(alert => alert.Detail.Contains("replica modes"));
    }

    [Fact]
    public async Task A_removal_that_failed_is_done_by_the_next_recovery_of_the_settled_claim()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.SeedAsync();
        (await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await StoreModesAsync(rk);
        var removals = 0;
        var failing = InterceptingProxy.Wrap<IReplicaModes>(rk.Modes, (method, _) =>
            method.Name == nameof(IReplicaModes.ClearAsync) && Interlocked.Increment(ref removals) == 1
                ? Task.FromException<bool>(new TimeoutException("The removal was interrupted."))
                : InterceptingProxy.Proceed);
        var steps = Steps(rk, failing);
        var recovery = new InstanceClaimRecovery(
            steps, rk.Mirror, rk.Reader, new ClaimReleaseEvidence(rk.Records, rk.Store.ReadAsync), kit.Options, rk.Time, null, rk.Baselines, TwoServerKit.App, rk.Tokens, kit.Generations, rk.Tokens);
        (await steps.ReleaseIdleAsync(kit.Group, InstanceRecoveryKit.Token, null, Ct)).Should().Be(ClaimOutcome.Done);
        await ShouldHoldModesAsync(rk, held: true);

        await recovery.RefreshAsync(kit.Group, await kit.ReadStateAsync(), Ct);

        await ShouldHoldModesAsync(rk, held: false);
    }

    // The pend then lands after the removal read the claim and before its transaction is sent.
    internal static IDatabase BeforeEveryExec(IDatabase real, Func<Task> first) => InterceptingProxy.Wrap(real, (method, _) =>
    {
        if (method.Name != nameof(IDatabase.CreateTransaction))
        {
            return InterceptingProxy.Proceed;
        }

        var transaction = real.CreateTransaction();
        return InterceptingProxy.Wrap(transaction, (queued, args) =>
            queued.Name == nameof(ITransaction.ExecuteAsync) ? ExecuteAfterAsync(transaction, (CommandFlags)args[0]!, first) : InterceptingProxy.Proceed);
    });

    internal static async Task<bool> ExecuteAfterAsync(ITransaction transaction, CommandFlags flags, Func<Task> first)
    {
        await first();
        return await transaction.ExecuteAsync(flags);
    }

    private static AdmissionRecordingClaim Steps(InstanceRecoveryKit rk, IReplicaModes modes, Func<CancellationToken, Task<ClaimRecord>>? readSource = null) => new(
        rk.Claim,
        TwoServerKit.App,
        rk.Kit.Generations,
        rk.Baselines,
        readSource ?? (_ => rk.SrcClaim.ReadAsync()),
        (group, code, detail) => rk.Alerts.Add((group, code, detail)),
        rk.Tokens,
        modes);

    private static async Task StoreModesAsync(InstanceRecoveryKit rk)
    {
        await rk.Kit.PlantModeAsync(RecordSide.Src, ReplicaMode.Confirmed);
        await rk.Kit.PlantModeAsync(RecordSide.Dst, ReplicaMode.Unconfirmed);
    }

    private static async Task ShouldHoldModesAsync(InstanceRecoveryKit rk, bool held)
    {
        (await rk.Modes.ReadAsync(RecordSide.Src, Ct)).Should().Be(held ? ReplicaMode.Confirmed : null);
        (await rk.Modes.ReadAsync(RecordSide.Dst, Ct)).Should().Be(held ? ReplicaMode.Unconfirmed : null);
    }

    private static async Task<ReplicaModeClaim> ApprovedClaimAsync(TwoServerKit kit)
    {
        const string Id = "state-1";
        var approved = StateRecord.FormatApprovedModes(Id, ReplicaMode.Confirmed, ReplicaMode.Confirmed);
        await kit.RawDst.HashSetAsync(kit.StateKey, [new(StateFields.Id, Id), new(StateFields.ApprovedReplicaModes, approved)]);
        return await kit.ModeClaimAsync() with { Approval = new(Id, approved) };
    }

    private static Task ChangeStateAsync(TwoServerKit kit, string changed) => changed switch
    {
        "id" => kit.RawDst.HashSetAsync(kit.StateKey, StateFields.Id, "state-2"),
        "marker" => kit.RawDst.HashSetAsync(kit.StateKey, StateFields.CommitBegun, "state-1"),
        "approval" => kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ApprovedReplicaModes, StateRecord.FormatApprovedModes("state-1", ReplicaMode.Confirmed, ReplicaMode.Unconfirmed)),
        "approval_gone" => kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.ApprovedReplicaModes),
        _ => Task.CompletedTask,
    };

    // The group starts again over its own settled mirror field, so the claim keeps its number of fields.
    private static async Task OpenAgainAsync(InstanceRecoveryKit rk)
    {
        var pend = new ClaimValue(ClaimGrammar.Pending, SecondToken, InstanceMoveClaim.Descriptor, string.Empty).Text;
        (await rk.Kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + rk.Kit.Group, pend)).Should().BeFalse("the field was there, settled");
    }

    // Another node's pend, as it shows first: on the destination's mirror.
    private static async Task OpenOtherMoveAsync(InstanceRecoveryKit rk)
    {
        var pend = new ClaimValue(ClaimGrammar.Pending, SecondToken, InstanceMoveClaim.Descriptor, string.Empty).Text;
        await rk.Kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + rk.Kit.Group + "b", pend);
    }

    private static void FailDestinationReads(TwoServerKit kit) => kit.BeforeStringGetOf = (side, _) =>
    {
        if (side == RecordSide.Dst)
        {
            throw new RedisTimeoutException(CommandFlags.None, "The destination does not answer.", CommandStatus.Sent);
        }
    };
}
