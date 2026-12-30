using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The exit witness scan runs through the real sequence before the fences, and a failure after the first fence reaches the retry and the lift.
public sealed partial class InstanceExitPublicationTests
{
    [Fact]
    public async Task A_clean_scan_before_the_fences_lets_the_settle_skip_its_own_scan()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var copied = await CopiedBackAsync(kit);
        await SeedWitnessedKeysAsync(kit, 2);
        var pair = (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct))?.CleanPair;
        pair.Should().NotBeNull();
        var samples = 0;
        kit.BeforeScript = (_, script) => samples += script == MoveScripts.SampleWitnessScript ? 1 : 0;

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), pair, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean));
        samples.Should().Be(0, "both fences carry the generation pair of the clean scan");
    }

    [Fact]
    public async Task A_scan_that_finds_a_rolled_key_gives_no_pair_and_the_settle_repairs_the_key()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var logical = kit.LibraryPrefix + "rolled-before-the-scan";
        SeedRolledKey(kit, logical, RecordSide.Src, "lost-token");

        var pair = (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct))?.CleanPair;
        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), pair, Ct);

        pair.Should().BeNull("a scan that finds a rolled key is not clean");
        result.Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var repaired = Records(kit, RecordSide.Src, logical);
        (await kit.RawSrc.KeyExistsAsync(repaired.Effect.Data)).Should().BeFalse();
        (await kit.RawSrc.SetMembersAsync(repaired.Effect.Tokens)).Should().Contain((RedisValue)"lost-token");
    }

    [Fact]
    public async Task A_generation_change_after_the_scan_makes_the_settle_scan_for_itself()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);

        // The scan reads a Dst generation the fences no longer see, as after a failover between the scan and the fences.
        kit.Generations.Change(RecordSide.Dst);
        var pair = (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct))?.CleanPair;
        pair.Should().NotBeNull();
        if (kit.Kit.Marked)
        {
            // With a mark the change above is on the server, so the scan and the fences both see it; this one is between them.
            kit.ChangeServer(RecordSide.Dst);
        }

        var logical = kit.LibraryPrefix + "rolled-after-the-scan";
        SeedRolledKey(kit, logical, RecordSide.Src, "failover-token");

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), pair, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitSettling);
        var repaired = Records(kit, RecordSide.Src, logical);
        (await kit.RawSrc.SetMembersAsync(repaired.Effect.Tokens)).Should().Contain((RedisValue)"failover-token", "the settle ran its own scan");
    }

    [Fact]
    public async Task A_lease_read_that_fails_after_the_source_fence_goes_to_the_retry_and_then_the_lift()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        var fenced = false;
        var failures = 0;
        kit.BeforeScript = (side, script) => fenced |= side == RecordSide.Src && script == MoveScripts.FenceExitScript;
        kit.BeforeStringGetOf = (side, key) =>
        {
            // The lease read before the Dst fence and the one of the retry fail; the lift reads it again.
            if (fenced && side == RecordSide.Dst && key == lease.Fence!.Key && failures < 2)
            {
                failures++;
                throw new RedisTimeoutException(CommandFlags.None, "the lease read timed out", CommandStatus.Sent);
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitNotPublished, Detail: InstanceTransitionSequence.ExitLeaseUnread));
        failures.Should().Be(2);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Copied && s.Ep == copied.Ep + 1);
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Fact]
    public async Task A_lease_lost_after_the_source_fence_leaves_the_fences_to_the_next_leader()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        kit.BeforeScript = (side, script) =>
        {
            if (side == RecordSide.Src && script == MoveScripts.FenceExitScript)
            {
                kit.RawDst.StringSet(lease.Fence!.Key, "next-leader");
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.Id == copied.Id && s.Ep == copied.Ep, "a node without the lease does not lift");
        (await ControlAsync(kit, RecordSide.Src)).Should().ContainKey(MoveScripts.ExitFenceEpochField);
        kit.Reports.Should().NotContain(r => r.Kind == InstanceTransitionSequence.ExitLiftFailedAlert);
    }

    [Fact]
    public async Task A_fence_lift_that_throws_raises_the_lift_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Down, times: 2 * TransitSendsPerAttempt));
        var transits = 0;
        kit.OnExec = step => transits += step == DstTransitStep ? 1 : 0;
        kit.BeforeHashGetAllOf = (side, key) =>
        {
            if (transits == 2 * TransitSendsPerAttempt && side == RecordSide.Dst && key == kit.StateKey)
            {
                throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the state read failed", null, CommandStatus.Sent);
            }
        };

        var lease = await LeaseAsync(kit);
        var publish = () => kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct);

        await publish.Should().ThrowAsync<RedisConnectionException>();
        kit.Reports.Should().Contain((InstanceTransitionSequence.ExitLiftFailedAlert, $"{InstanceTransitionSequence.ExitLiftCallFailed} ({nameof(RedisConnectionException)})"));
    }

    [Fact]
    public async Task A_lift_refused_because_the_exit_landed_raises_no_lift_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var target = ExitTarget(copied);
        var landed = false;
        var failures = 0;
        kit.OnExec = step => landed |= step == DstTransitStep;
        kit.BeforeHashGetAllOf = (side, key) =>
        {
            // The state reads of both attempts fail after the TRANSIT landed; the lift reads the landed exit.
            if (landed && side == RecordSide.Dst && key == kit.StateKey && failures < 2)
            {
                failures++;
                throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the state read failed", null, CommandStatus.Sent);
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().NotBe(TransitionOutcome.ExitSettling);
        failures.Should().Be(2);
        var state = (await kit.ReadStateAsync())!;
        state.Id.Should().Be(target.Id);
        ExitSettleRecord.Of(state).Should().NotBeNull("the landed exit keeps its fences for its settle");
        kit.Reports.Should().NotContain(r => r.Kind == InstanceTransitionSequence.ExitLiftFailedAlert);
    }

    [Fact]
    public async Task A_lift_refused_because_a_rebuild_took_the_fences_raises_no_lift_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Down, times: 2 * TransitSendsPerAttempt));
        var transits = 0;
        kit.OnExec = step =>
        {
            if (step == DstTransitStep && ++transits == 2 * TransitSendsPerAttempt)
            {
                // The control upkeep rebuilt the group under its fences: a new identity and no fence left.
                kit.RawDst.HashSet(kit.StateKey, StateFields.Id, "rebuilt");
                foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
                {
                    Raw(kit, side).HashDelete(kit.Placement.Control(side, kit.Group).Single().Key, [MoveScripts.ExitFenceEpochField, MoveScripts.ExitFenceGenerationField]);
                }
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Reports.Should().NotContain(r => r.Kind == InstanceTransitionSequence.ExitLiftFailedAlert);
    }

    [Fact]
    public async Task An_exit_call_that_fails_reports_the_exception_type_not_its_message()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var copied = await CopiedBackAsync(kit);
        var failures = 0;
        kit.BeforeScript = (side, script) =>
        {
            if (side == RecordSide.Src && script == MoveScripts.FenceExitScript)
            {
                throw new RedisTimeoutException(CommandFlags.None, $"timeout {++failures} with a fresh queue snapshot", CommandStatus.Sent);
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitNotPublished, Detail: $"{InstanceTransitionSequence.ExitCallFailed} ({nameof(RedisTimeoutException)})"), "equal details let the alert dedupe hold");
        failures.Should().Be(2);
    }
}
