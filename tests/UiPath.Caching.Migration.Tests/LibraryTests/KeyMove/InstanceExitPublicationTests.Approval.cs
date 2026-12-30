using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A forward exit runs on a gate approval of a few seconds. These tests move the kit's clock inside the publication, as a long witness scan or a slow call would.
public sealed partial class InstanceExitPublicationTests
{
    // The gate's longest approval, and how much of it a write keeps back for a Redis clock that falls behind.
    private static readonly TimeSpan ApprovalLife = new StageDriverOptions().AdvertFresh;
    private static readonly TimeSpan ClockBound = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan PerWitnessedKey = TimeSpan.FromSeconds(1);

    [Theory]
    [InlineData(4)]
    [InlineData(2)]
    public async Task An_exit_publication_spends_none_of_its_gate_approval_on_the_witness_scan(int witnessed)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (copied, target) = await ForwardExitAsync(kit);
        await SeedWitnessedKeysAsync(kit, witnessed);
        var sequence = await ApprovedAsync(kit, copied, target, ApprovalLife);
        var published = false;
        kit.OnExec = step => published |= step == DstTransitStep;
        kit.BeforeScript = (side, script) =>
        {
            // Each key the scan samples before the TRANSIT costs a second of the approval.
            if (!published && side == RecordSide.Src && script == MoveScripts.SampleWitnessScript)
            {
                kit.Time.Advance(PerWitnessedKey);
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, sequence, null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitSettling, $"a scan of {witnessed} keys runs before the approval, not inside it");
        (await kit.ReadStateAsync())!.Id.Should().Be(target.Id);
    }

    [Fact]
    public async Task An_approval_that_expires_under_the_fences_lifts_them_at_once_without_a_second_attempt()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (copied, target) = await ForwardExitAsync(kit);
        var sequence = await ApprovedAsync(kit, copied, target, ApprovalLife);
        var fences = 0;
        kit.BeforeScript = (_, script) =>
        {
            if (script != MoveScripts.FenceExitScript)
            {
                return;
            }

            fences++;
            if (fences == 2)
            {
                // The Dst fence takes the approval below what the write needs.
                kit.Time.Advance(ApprovalLife - TimeSpan.FromSeconds(2));
            }
            else if (fences == 3)
            {
                // A second attempt runs long enough for the control upkeep to rebuild the group under its fences.
                kit.RawDst.HashSet(kit.StateKey, StateFields.Id, "rebuilt");
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, sequence, null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitNotPublished, Detail: InstanceTransitionSequence.ExitApprovalExpired));
        fences.Should().Be(2, "an expired approval cannot pass again, so the fences are not applied a second time");
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Copied && s.Ep == copied.Ep + 1);
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        kit.Reports.Should().NotContain(r => r.Kind == InstanceTransitionSequence.ExitLiftFailedAlert);
    }

    [Theory]
    [InlineData(2000, false)]
    [InlineData(3400, false)]
    [InlineData(3600, true)]
    public async Task An_approval_that_cannot_reach_the_write_leaves_the_group_unfenced(int remainingMs, bool publishes)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (copied, target) = await ForwardExitAsync(kit);
        var sequence = await ApprovedAsync(kit, copied, target, TimeSpan.FromMilliseconds(remainingMs));
        var fences = 0;
        kit.BeforeScript = (_, script) => fences += script == MoveScripts.FenceExitScript ? 1 : 0;

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, sequence, null, Ct);

        if (publishes)
        {
            result.Outcome.Should().Be(TransitionOutcome.ExitSettling);
            return;
        }

        result.Should().Be(new TransitionResult(TransitionOutcome.StateChanged, Detail: InstanceTransitionSequence.ExitApprovalShort));
        fences.Should().Be(0);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.Id == copied.Id && s.Ep == copied.Ep, "the group keeps its identity, so its acknowledgements and canary stand");
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Fact]
    public async Task An_entered_exit_whose_approval_is_short_goes_on_as_nothing_can_call_it_off()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (target, approved) = await SettledExitAsync(kit);

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, Rechecked(kit, approved, () => ClockBound + (InstanceTransitionSequence.CommitReserve / 2)), Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed, result.Detail ?? string.Empty);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == target.Id && state.Durable);
    }

    [Fact]
    public async Task An_entered_exit_whose_approval_ran_out_during_the_control_sync_is_renewed_and_completes_in_that_pass()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        var (target, approved) = await SettledExitAsync(kit);
        var checks = 0;
        kit.OnExec = step =>
        {
            // The source control is synced last, after the evidence of the resume was taken.
            if (checks == 1 && step.StartsWith("src:", StringComparison.Ordinal))
            {
                checks++;
                kit.Time.Advance(ApprovalLife);
            }
        };
        var recovery = Rechecked(kit, approved, () =>
        {
            checks++;
            return ApprovalLife;
        });

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, recovery, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed, result.Detail ?? string.Empty);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == target.Id && state.Durable);
        checks.Should().Be(3, "the evidence is taken for the resume and once more after the sync");
    }

    [Fact]
    public async Task A_failed_state_read_after_the_fences_goes_to_the_retry_instead_of_out_of_the_publication()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.Trace.Clear();
        var landed = false;
        var failed = false;
        kit.OnExec = step => landed |= step == DstTransitStep;
        kit.BeforeHashGetAllOf = (side, key) =>
        {
            if (landed && !failed && side == RecordSide.Dst && key == kit.StateKey)
            {
                failed = true;
                throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the state read failed", null, CommandStatus.Sent);
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean));
        failed.Should().BeTrue();
        kit.Trace.Count(step => step == DstTransitStep).Should().Be(1);
    }

    private static async Task<(StateRecord Copied, StateTarget Target)> ForwardExitAsync(TwoServerKit kit)
    {
        var copied = await CopiedForwardAsync(kit);
        return (copied, TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 });
    }

    private static async Task<(StateTarget Target, SequenceOptions Approved)> SettledExitAsync(TwoServerKit kit)
    {
        var (copied, target) = await ForwardExitAsync(kit);
        var approved = await ApprovedAsync(kit, copied, target, ApprovalLife);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, approved, null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        return (target, approved);
    }

    // Each recheck of the gate gives an approval of the life the call returns.
    private static SequenceOptions Rechecked(TwoServerKit kit, SequenceOptions approved, Func<TimeSpan> life) => approved with
    {
        GateApproval = null,
        RecheckInstanceGate = async (group, pending, ct) =>
        {
            var pair = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
            return new InstanceGateDecision([], InstanceGateApproval.ForPending(group, pending, pair, kit.Time.GetUtcNow() + life(), kit.Time, ClockBound) with { ReadOpenClaims = _ => Task.FromResult(true) });
        },
    };

    // An approval as the gate gives it, with the given life left on the kit's clock.
    private static async Task<SequenceOptions> ApprovedAsync(TwoServerKit kit, StateRecord copied, StateTarget target, TimeSpan life)
    {
        var lease = await LeaseAsync(kit);
        var pair = await ((IGenerationSource)kit.Generations).ReadPairAsync(Ct);
        pair.Should().NotBeNull();
        var approval = InstanceGateApproval.ForTarget(kit.Group, copied, target, pair!.Value, kit.Time.GetUtcNow() + life, kit.Time, ClockBound) with
        {
            ReadOpenClaims = _ => Task.FromResult(true),
        };
        return lease with { GateApproval = approval };
    }

    // Keys both sides witnessed alike, so the scan finds them clean.
    private static async Task SeedWitnessedKeysAsync(TwoServerKit kit, int count)
    {
        for (var i = 0; i < count; i++)
        {
            var logical = kit.LibraryPrefix + "witnessed" + i;
            foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
            {
                var names = kit.Placement.Names(side);
                await Raw(kit, side).SetAddAsync(names.WitnessIndex(kit.Group, names.SlotOfContractKey(logical)), logical);
                await Raw(kit, side).StringSetAsync(Records(kit, side, logical).Effect.Data, "value");
            }
        }
    }
}
