using System.Collections.Concurrent;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Fact]
    public async Task Repair_rejects_an_empty_logical_key_before_reading_any_evidence()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var repair = () => witness.RepairAsync(kit.Group, string.Empty, RecordSide.Dst, state, kit.Sequence, new SequenceOptions(), Ct);

        (await repair.Should().ThrowAsync<ArgumentException>()).Which.ParamName.Should().Be("logical");
        (await kit.ReadStateAsync())!.Id.Should().Be(state.Id);
    }

    [Fact]
    public async Task A_second_repair_cannot_overwrite_one_that_is_still_unfinished()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var first = kit.LibraryPrefix + "first";
        var second = kit.LibraryPrefix + "second";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        StateRecord? pending = null;
        var target = witness.CreateRepairTarget(state, first, RecordSide.Dst);

        (await kit.RunAsync(state, target, new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, BeforeDurable: HoldAsync)))
            .Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        ((Action)(() => witness.CreateRepairTarget(pending!, second, RecordSide.Src))).Should().Throw<InvalidOperationException>();
        (await kit.ReadStateAsync())!.Field(InstanceWitness.RepairIdentity).Should().Be(target.Id);

        var resumed = (await kit.RunAsync(state, target, new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, BeforeDurable: FinishAsync)));
        resumed.Outcome.Should().Be(TransitionOutcome.Completed);
        var repaired = (await kit.ReadStateAsync())!;
        var next = witness.CreateRepairTarget(repaired, second, RecordSide.Src);
        next.Set.Should().Contain((InstanceWitness.RepairIdentity, next.Id));

        async Task<TransitionResult?> HoldAsync(CancellationToken ct)
        {
            pending = (await kit.ReadStateAsync())!;
            return new TransitionResult(TransitionOutcome.CommitIncomplete);
        }

        async Task<TransitionResult?> FinishAsync(CancellationToken ct) =>
            await witness.FinishKeyRepairAsync(kit.Group, (await kit.ReadStateAsync())!, () => Task.FromResult(lease.HoldsLease), ct) ? null : new TransitionResult(TransitionOutcome.CommitIncomplete);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task A_repair_finishes_when_an_effect_under_its_identity_landed_first(bool scripts, bool source)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "written-during-repair";
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var local = source ? kit.RawSrc : kit.RawDst;
        var peer = source ? kit.RawDst : kit.RawSrc;
        var records = Records(kit, side, logical);
        var witnesses = Records(kit, source ? RecordSide.Dst : RecordSide.Src, logical).PeerWitnesses;
        await peer.SetAddAsync(witnesses, "lost-token");
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var target = witness.CreateRepairTarget(state, logical, side);
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, BeforeDurable: FinishAsync);

        (await kit.RunAsync(state, target, options)).Outcome.Should().Be(TransitionOutcome.Completed);

        (await local.StringGetAsync(records.Effect.Data)).Should().Be((RedisValue)"app-value");
        var tokens = await local.SetMembersAsync(records.Effect.Tokens);
        tokens.Select(token => token.ToString()).Should().BeEquivalentTo(target.Id + "/app", target.Id + "/repair-" + (source ? "src" : "dst"));
        (await peer.SetMembersAsync(witnesses)).Should().BeEquivalentTo(tokens);
        (await witness.SettleAsync(kit.Group, target.Id, () => true, Ct)).Should().BeTrue();

        async Task<TransitionResult?> FinishAsync(CancellationToken ct)
        {
            var pending = (await kit.ReadStateAsync())!;
            (await EffectAsync(witness, kit, pending.Id, logical, side, RedisValue.Null, "app-value", "app")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
            return await witness.FinishKeyRepairAsync(kit.Group, pending, () => Task.FromResult(lease.HoldsLease), ct) ? null : new TransitionResult(TransitionOutcome.CommitIncomplete);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_new_operator_hold_is_visible_to_an_old_reader(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await PrepareAsync(kit);

        (await recovery.Store.SetHoldAsync(kit.Group, HoldKind.Operator, "operator note")).Should().BeTrue();

        (await kit.RawDst.HashGetAsync(kit.StateKey, "hold:op")).Should().Be((RedisValue)"operator note");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_old_resume_clears_the_hold_seen_by_a_new_reader(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await PrepareAsync(kit);
        (await recovery.Store.SetHoldAsync(kit.Group, HoldKind.Operator, "operator note")).Should().BeTrue();

        await kit.RawDst.HashDeleteAsync(kit.StateKey, ["hold:op", "hold:auto"]);

        (await kit.ReadStateAsync())!.HoldOp.Should().BeEmpty();
    }

    [Theory]
    [InlineData(InstanceWitness.RepairIdentity, true)]
    [InlineData(InstanceWitness.QuarantineIdentity, false)]
    public async Task Recreate_refuses_markers_outside_the_selected_control(string field, bool withOlderControl)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var older = await PrepareAsync(kit);
        var source = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        (await kit.RunAsync(older, TwoServerKit.Target(older, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var newest = (await kit.ReadStateAsync())!;
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        if (withOlderControl)
        {
            await kit.RawSrc.HashSetAsync(kit.SrcRecord, source);
        }

        await kit.RawSrc.HashSetAsync(kit.SrcRecord, field, older.Id);

        var result = await recovery.StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(newest.State, newest.Direction, newest.Ep, newest.Id)], ["c1"], null, Ct);

        result.Outcome.Should().Be(RecoveryOutcome.RecordsDisagree);
        (await kit.ReadStateAsync()).Should().BeNull();
        (await kit.RawSrc.HashGetAsync(kit.SrcRecord, field)).Should().Be((RedisValue)older.Id);

        var reassert = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct);
        reassert.Outcome.Should().Be(RecoveryOutcome.RecordsDisagree);
        (await kit.RawSrc.HashGetAsync(kit.SrcRecord, field)).Should().Be((RedisValue)older.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_pending_recovery_hold_cannot_be_replaced_or_cleared(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await PrepareAsync(kit);
        var options = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)));
        var reassert = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct, options);
        reassert.Transition!.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);

        (await recovery.Store.SetHoldAsync(kit.Group, HoldKind.Operator, "operator note")).Should().BeFalse();
        var pending = (await kit.ReadStateAsync())!;
        pending.HoldOp.Should().Be("reassert");
        pending.Field(StateFields.RecoveryHoldIdentity).Should().Be(pending.Id);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "older operator note");
        (await recovery.Store.ResumeAsync(kit.Group, [HoldKind.Operator], Ct)).Resumed.Should().BeFalse();
        (await kit.ReadStateAsync())!.HoldOp.Should().Be("older operator note");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_operator_hold_survives_hold_and_resume_requests_during_an_ordinary_repair(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var preparing = await PrepareAsync(kit);
        (await kit.RunAsync(preparing, TwoServerKit.Target(preparing, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var logical = kit.LibraryPrefix + "held-repair";
        (await recovery.Store.SetHoldAsync(kit.Group, HoldKind.Operator, "keep this note")).Should().BeTrue();
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "rolled")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        await kit.RawDst.KeyDeleteAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        var pause = options with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)) };

        (await witness.RepairAsync(kit.Group, logical, RecordSide.Dst, state, kit.Sequence, pause, Ct)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;
        pending.Field(StateFields.RecoveryHoldIdentity).Should().Be(pending.Id);
        (await recovery.Store.SetHoldAsync(kit.Group, HoldKind.Operator, "replace the note")).Should().BeFalse();
        (await recovery.Store.ResumeAsync(kit.Group, [HoldKind.Operator], Ct)).Resumed.Should().BeFalse();
        (await kit.ReadStateAsync())!.HoldOp.Should().Be("keep this note");

        (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.HoldOp.Should().Be("keep this note");
        (await recovery.Store.ResumeAsync(kit.Group, [HoldKind.Operator], Ct)).Resumed.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Reassert_refuses_a_lower_epoch_repair_mark_or_distinct_repair_identities(bool twoMarks)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var older = await PrepareAsync(kit);
        var oldControl = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        var newer = TwoServerKit.Target(older, KeyMoveStates.Copying) with { NPop = 1 };
        (await kit.RunAsync(older, newer)).Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, [.. oldControl, new(InstanceWitness.RepairIdentity, older.Id)]);
        if (twoMarks)
        {
            await kit.RawDst.HashSetAsync(kit.DstRecord, InstanceWitness.RepairIdentity, newer.Id);
        }

        var refusal = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct);

        refusal.Outcome.Should().Be(RecoveryOutcome.RecordsDisagree);
        refusal.Detail.Should().Contain("repair marks");
        (await kit.ReadStateAsync()).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Operator_text_can_equal_a_reserved_recovery_reason(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var preparing = await PrepareAsync(kit);
        var target = TwoServerKit.Target(preparing, KeyMoveStates.Switching);
        var stopped = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)));
        (await kit.RunAsync(preparing, target, stopped)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);

        (await recovery.Store.SetHoldAsync(kit.Group, HoldKind.Operator, "reassert")).Should().BeTrue();
        (await kit.ReadStateAsync())!.HoldOp.Should().Be("reassert");
        (await recovery.Store.SetHoldAsync(kit.Group, HoldKind.Operator, "operator note")).Should().BeTrue();
        (await recovery.Store.ResumeAsync(kit.Group, [HoldKind.Operator], Ct)).Resumed.Should().BeTrue();
        (await kit.ReadStateAsync())!.HoldOp.Should().BeEmpty();
    }

    [Fact]
    public async Task A_quarantined_off_control_is_not_adopted_during_a_destination_outage()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var off = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var repair = witness.CreateRepairTarget(off, kit.LibraryPrefix + "lost-off-repair", RecordSide.Dst);
        await CommitWithoutAdoptingAsync(kit, off, repair);
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "quarantine witness repair " + repair.Id, null, null, null, Ct, options);

        result.Outcome.Should().Be(RecoveryOutcome.Quarantined);
        var sample = (await recovery.StateReader.ProbeSourceAsync(kit.Group, Ct))!;
        sample.SrcDurable.Should().BeFalse();
        sample.NPop.Should().Be(0);
        GroupRuleEvaluator.SrcFallbackAdopts(sample, null).Should().BeFalse();
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task Quarantine_resume_only_reinstalls_an_authorized_rolled_control_on_its_admitted_generation(bool scripts, bool foreign)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var off = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var repair = witness.CreateRepairTarget(off, kit.LibraryPrefix + "rolled-repair", RecordSide.Src);
        await CommitWithoutAdoptingAsync(kit, off, repair);
        var predecessor = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        (await recovery.StateRecovery.ReassertAsync(kit.Group, "quarantine witness repair " + repair.Id, null, null, null, Ct, options))
            .Outcome.Should().Be(RecoveryOutcome.Quarantined);
        var quarantine = (await kit.ReadStateAsync())!;

        kit.Generations.Change(RecordSide.Src);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, predecessor);
        if (foreign)
        {
            await kit.RawSrc.HashSetAsync(kit.SrcRecord, InstanceWitness.RepairIdentity, "foreign-repair");
        }
        else
        {
            kit.BeforeExecAsync = step =>
            {
                if (step == "src:ctlsync")
                {
                    kit.Generations.Change(RecordSide.Src);
                }

                return Task.CompletedTask;
            };
        }
        var rolled = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        kit.Trace.Clear();

        var resumed = await kit.Sequence.ResumeAsync(kit.Group, options, Ct);

        (await kit.RawSrc.HashGetAllAsync(kit.SrcRecord)).Should().BeEquivalentTo(rolled);
        resumed.Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == quarantine.Id && !state.Durable);
        kit.Trace.Should().NotContain("dst:durable");
        if (!foreign)
        {
            kit.BeforeExecAsync = null;
            (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.WitnessRepairQuarantined);
            (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(quarantine.Id);
        }
    }

    [Theory]
    [InlineData(true, false, false, true)]
    [InlineData(true, true, false, true)]
    [InlineData(false, false, false, true)]
    [InlineData(false, false, true, true)]
    [InlineData(true, false, false, false)]
    [InlineData(false, false, true, false)]
    public async Task An_operator_can_release_quarantine_after_witness_evidence_is_proven(bool safeguardsIntact, bool loseDurableReply, bool withInventory, bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var (logical, lease, options, quarantined) = await QuarantineWitnessRepairAsync(recovery, safeguardsIntact);
        var durableSent = false;
        if (loseDurableReply)
        {
            kit.OnExec = kind => durableSent |= kind == "dst:durable";
            kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "DURABLE", TwoServerKit.CutMode.Lost, times: 1));
        }

        var releasing = options with
        {
            HoldsLease = () => !durableSent && lease.HoldsLease,
            ReadWitnessRepairInventory = withInventory ? (_, _, _) => Task.FromResult(new WitnessRepairInventory([logical], Complete: true)) : null,
        };
        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "release witness quarantine " + quarantined.Id, null, null, null, Ct, releasing);

        if (!safeguardsIntact && !withInventory)
        {
            result.Transition!.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
            (await kit.ReadStateAsync())!.Id.Should().Be(quarantined.Id);
            (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
            kit.Reports.Should().NotContain(entry => entry.Kind == "witness_quarantine_released");
            return;
        }

        if (loseDurableReply)
        {
            result.Transition!.Outcome.Should().Be(TransitionOutcome.LeaseLost);
            (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
            kit.Reports.Should().NotContain(entry => entry.Kind == "witness_quarantine_released");
            (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        }
        else
        {
            result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        }

        var durable = (await kit.ReadStateAsync())!;
        durable.Durable.Should().BeTrue();
        durable.Id.Should().NotBe(quarantined.Id);
        await AssertCheckpointAsync(kit, durable.Id);
        kit.Reports.Should().Contain(entry => entry.Kind == "witness_quarantine_released");
        (await kit.RawDst.StringGetAsync(logical)).Should().Be(safeguardsIntact ? (RedisValue)"value" : RedisValue.Null);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task A_quarantine_release_cannot_publish_over_a_destination_control_that_is_not_committed(bool scripts, bool promotion)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var (_, _, options, quarantined) = await QuarantineWitnessRepairAsync(recovery, safeguardsIntact: true);
        var promoted = false;
        kit.BeforeExecAsync = async step =>
        {
            if (step == "dst:durable" && !promoted)
            {
                // A promotion to a replica that holds the control at dur=0, or the same primary whose control is back at dur=0.
                promoted = true;
                if (promotion)
                {
                    kit.Generations.Change(RecordSide.Dst);
                }

                await kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Durable, "0");
            }
        };

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "release witness quarantine " + quarantined.Id, null, null, null, Ct, options);

        promoted.Should().BeTrue("the release reached its DURABLE write");
        result.Transition!.Outcome.Should().NotBe(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        (await kit.RecordAsync(RecordSide.Dst))[StateFields.Durable].Should().Be("0");
        kit.Reports.Should().NotContain(entry => entry.Kind == "witness_quarantine_released");
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task A_quarantine_release_reports_a_state_change_at_its_bound_durable_write(bool scripts, bool quarantine)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var (_, _, options, quarantined) = await QuarantineWitnessRepairAsync(recovery, safeguardsIntact: true);
        var changed = false;
        kit.BeforeExecAsync = async step =>
        {
            if (step == "dst:durable" && !changed)
            {
                changed = true;
                var pending = (await kit.ReadStateAsync())!;
                await kit.RawDst.HashSetAsync(kit.StateKey, quarantine ? InstanceWitness.QuarantineIdentity : StateFields.Id, quarantine ? pending.Id : "changed-" + pending.Id);
            }
        };

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "release witness quarantine " + quarantined.Id, null, null, null, Ct, options);

        changed.Should().BeTrue("the release reached its DURABLE write");
        result.Transition!.Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Theory]
    [InlineData(true, true, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, true, true)]
    [InlineData(false, true, true)]
    [InlineData(true, false, true)]
    [InlineData(false, false, true)]
    public async Task An_interrupted_release_reinstalls_only_the_authorized_quarantine(bool scripts, bool authorized, bool source)
    {
        var side = source ? RecordSide.Src : RecordSide.Dst;
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var off = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var logical = kit.LibraryPrefix + "release-predecessor";
        (await kit.RunAsync(off, TwoServerKit.Target(off, KeyMoveStates.Off, "none"))).Outcome.Should().Be(TransitionOutcome.Completed);
        off = (await kit.ReadStateAsync())!;
        (await EffectAsync(witness, kit, off.Id, logical, side, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var repair = witness.CreateRepairTarget(off, logical, side);
        await CommitWithoutAdoptingAsync(kit, off, repair);
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var promoted = false;
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => !promoted && lease.HoldsLease);
        (await recovery.StateRecovery.ReassertAsync(kit.Group, "quarantine witness repair " + repair.Id, null, null, null, Ct, options))
            .Outcome.Should().Be(RecoveryOutcome.Quarantined);
        var quarantine = (await kit.ReadStateAsync())!;
        var raw = side == RecordSide.Src ? kit.RawSrc : kit.RawDst;
        var record = side == RecordSide.Src ? kit.SrcRecord : kit.DstRecord;
        var predecessor = await raw.HashGetAllAsync(record);
        kit.AfterCommitBeginAsync = async () =>
        {
            promoted = true;
            kit.Generations.Change(side);
            await raw.KeyDeleteAsync(record);
            await raw.HashSetAsync(record, predecessor);
            if (!authorized)
            {
                await raw.HashSetAsync(record, InstanceWitness.RepairIdentity, "foreign-quarantine");
            }
        };

        var release = "release witness quarantine " + quarantine.Id;
        var stopped = await recovery.StateRecovery.ReassertAsync(kit.Group, release, null, null, null, Ct, options);

        promoted.Should().BeTrue();
        stopped.Transition!.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        pending.Field(StateFields.CommitBegun).Should().Be(pending.Id);
        (await kit.RecordAsync(side))[StateFields.Id].Should().Be(quarantine.Id);
        kit.AfterCommitBeginAsync = null;
        promoted = false;

        var resumed = await kit.Sequence.ResumeAsync(kit.Group, options, Ct);

        if (authorized)
        {
            resumed.Outcome.Should().Be(TransitionOutcome.Completed, resumed.Detail ?? string.Empty);
            (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == pending.Id && state.Durable);
            (await kit.RecordAsync(side))[StateFields.Durable].Should().Be("1");
            await AssertCheckpointAsync(kit, pending.Id);
        }
        else
        {
            resumed.Outcome.Should().Be(TransitionOutcome.StateChanged);
            (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
            (await kit.RecordAsync(side))[InstanceWitness.RepairIdentity].Should().Be("foreign-quarantine");
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_two_sided_quarantine_releases_one_side_per_call_and_checkpoints_before_publication(bool expandAfterPromotion)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var preparing = await PrepareAsync(kit);
        (await kit.RunAsync(preparing, TwoServerKit.Target(preparing, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var source = kit.LibraryPrefix + "rolled-src";
        var destination = kit.LibraryPrefix + "rolled-dst";
        (await EffectAsync(witness, kit, state.Id, source, RecordSide.Src, RedisValue.Null, "stale source")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await EffectAsync(witness, kit, state.Id, destination, RecordSide.Dst, RedisValue.Null, "stale destination")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        await kit.RawSrc.KeyDeleteAsync(Records(kit, RecordSide.Src, source).Effect.Tokens);
        await kit.RawDst.KeyDeleteAsync(Records(kit, RecordSide.Dst, destination).Effect.Tokens);
        var repair = witness.CreateRepairTarget(state, destination, RecordSide.Dst);
        await CommitWithoutAdoptingAsync(kit, state, repair);
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(
            Fence: lease.Fence,
            HoldsLease: () => lease.HoldsLease,
            ReadWitnessRepairInventory: (side, _, _) => Task.FromResult(new WitnessRepairInventory([side == RecordSide.Src ? source : destination], Complete: true)));
        (await recovery.StateRecovery.ReassertAsync(kit.Group, "quarantine witness repair " + repair.Id, null, null, null, Ct, options))
            .Outcome.Should().Be(RecoveryOutcome.Quarantined);
        var quarantine = (await kit.ReadStateAsync())!;

        var released = await recovery.StateRecovery.ReassertAsync(kit.Group, "release witness quarantine " + quarantine.Id, null, null, null, Ct, options);

        released.Transition!.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;
        pending.Id.Should().NotBe(quarantine.Id);
        pending.Durable.Should().BeFalse();
        pending.Field(InstanceWitness.ReleaseProgress(RecordSide.Src)).Should().Be(pending.Id);
        pending.Field(InstanceWitness.ReleaseProgress(RecordSide.Dst)).Should().NotBe(pending.Id);
        (await kit.RawSrc.KeyExistsAsync(source)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(destination)).Should().BeTrue();

        if (expandAfterPromotion)
        {
            kit.Generations.Change(RecordSide.Dst);
            await kit.RawDst.KeyDeleteAsync(witness.Keys(kit.Group, destination, RecordSide.Dst).Checkpoints.Tokens);
            var extended = await kit.Sequence.ResumeAsync(kit.Group, options, Ct);
            extended.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
            extended.Detail.Should().Contain("revised scope");
            var revised = (await kit.ReadStateAsync())!;
            revised.Id.Should().Be(pending.Id);
            revised.Field(InstanceWitness.ReleaseProgress(RecordSide.Src)).Should().Be(pending.Id);
            revised.Field("wr:release-dst").Split('|')[1].Should().StartWith("bits:");
        }

        (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        var published = (await kit.ReadStateAsync())!;
        published.Id.Should().Be(pending.Id);
        published.Durable.Should().BeTrue();
        published.Field(InstanceWitness.ReleaseProgress(RecordSide.Dst)).Should().Be(pending.Id);
        (await kit.RawDst.KeyExistsAsync(destination)).Should().BeFalse();
        await AssertCheckpointAsync(kit, published.Id);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Quarantine_preserves_independent_coverage_for_the_source_and_two_destination_shards(bool lateShard, bool taggedSource)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await PrepareAsync(kit);
        var prefix = taggedSource ? "{source-control}:" : string.Empty;
        var sourceDb = prefix.Length == 0 ? kit.RawSrc : kit.RawSrc.WithKeyPrefix(prefix);
        using var views = MoveViews.Create(sourceDb, kit.RawDst, kit.SrcPrefix + prefix);
        var placement = new MovePlacement(views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: true, srcCluster: taggedSource);
        var sourceNames = placement.Names(RecordSide.Src);
        var sourceSlot = sourceNames.FixedContractSlot;
        var witness = placement.Witnesses(kit.Generations, kit.Time);
        var source = kit.LibraryPrefix + "{first}:source";
        string[] destination = [kit.LibraryPrefix + "{first}:dst", kit.LibraryPrefix + "{second}:dst"];
        var names = placement.Names(RecordSide.Dst);
        var slots = Array.ConvertAll(destination, key => names.SlotOfContractKey(key));
        slots.Distinct().Should().HaveCount(2);
        var proofs = new ConcurrentBag<(RecordSide Side, int Slot)>();
        var inventory = new SequenceOptions(ReadWitnessRepairInventory: (side, slot, _) =>
        {
            proofs.Add((side, slot));
            return Task.FromResult(new WitnessRepairInventory(side == RecordSide.Src ? [source] : [destination[Array.IndexOf(slots, slot)]], Complete: true));
        });
        await InstallControlsAsync(state);
        (await witness.CheckpointShardsAsync(kit.Group, state.Id, slots, null, Ct)).Should().BeTrue();
        await RollAsync(RecordSide.Src, source);
        await RollAsync(RecordSide.Dst, destination[0]);
        if (lateShard)
        {
            (await EffectAsync(witness, kit, state.Id, destination[1], RecordSide.Dst, RedisValue.Null, "stale")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }
        else
        {
            await RollAsync(RecordSide.Dst, destination[1]);
        }

        var request = TwoServerKit.Target(state, state.State, state.Direction);
        var (prepared, verified) = await witness.PrepareQuarantineReleaseShardsAsync(kit.Group, state, request, slots, inventory, Ct);

        verified.Should().BeTrue();
        var evidenced = new List<(RecordSide, int)> { (RecordSide.Src, sourceSlot), (RecordSide.Dst, slots[0]) };
        if (!lateShard)
        {
            evidenced.Add((RecordSide.Dst, slots[1]));
        }

        proofs.Should().BeEquivalentTo(evidenced);
        var fields = prepared.Set!.ToDictionary(field => field.Field, field => field.Value);
        fields[InstanceWitness.QuarantineRelease] = prepared.Id;
        var pending = state with { Ep = prepared.Ep, Id = prepared.Id, Prev = prepared.Prev, Durable = false, Values = fields };
        await InstallControlsAsync(pending);

        (await witness.FinishReleaseSideAsync(kit.Group, pending, RecordSide.Src, inventory, () => Task.FromResult(true), Ct)).Should().BeTrue();
        (await sourceDb.KeyExistsAsync(source)).Should().BeFalse();
        (await witness.CheckpointShardsAsync(kit.Group, pending.Id, slots, null, Ct)).Should().BeFalse();
        if (lateShard)
        {
            var second = witness.Keys(kit.Group, destination[1], RecordSide.Dst);
            await kit.RawDst.KeyDeleteAsync(second.Checkpoints.Tokens);
            fields[InstanceWitness.ReleaseProgress(RecordSide.Src)] = pending.Id;
            (await witness.CheckpointShardsAsync(kit.Group, pending.Id, slots, null, Ct)).Should().BeFalse();
            var changes = await witness.ReadReleaseChangesForShardsAsync(kit.Group, pending, slots, inventory, Ct);
            var change = changes.Should().ContainSingle().Which;
            change.Field.Should().Be("wr:release-dst");
            change.Next.Split('|')[1].Should().StartWith("bits:");
            fields[change.Field] = change.Next;
        }

        var unrelated = names.SlotOfContractKey(kit.LibraryPrefix + "{unrelated}:dst");
        slots.Should().NotContain(unrelated);
        var outside = names.WitnessIndex(kit.Group, unrelated);
        await kit.RawDst.StringSetAsync(outside, "unrelated index failure");
        (await witness.FinishReleaseSideAsync(kit.Group, pending, RecordSide.Dst, inventory, () => Task.FromResult(true), Ct)).Should().BeTrue();
        (await kit.RawDst.StringGetAsync(outside)).Should().Be((RedisValue)"unrelated index failure");
        await kit.RawDst.KeyDeleteAsync(outside);
        (await kit.RawDst.KeyExistsAsync(Array.ConvertAll(destination, key => (RedisKey)key))).Should().Be(0);
        (await witness.CheckpointShardsAsync(kit.Group, pending.Id, slots, null, Ct)).Should().BeTrue();

        async Task InstallControlsAsync(StateRecord record)
        {
            await CommitAsync(placement.WitnessScripts(RecordSide.Src), sourceNames.Control(kit.Group, sourceSlot), record);
            foreach (var slot in slots)
            {
                await CommitAsync(placement.WitnessScripts(RecordSide.Dst), names.Control(kit.Group, slot), record);
            }
        }

        async Task RollAsync(RecordSide side, string key)
        {
            (await EffectAsync(witness, kit, state.Id, key, side, RedisValue.Null, "stale")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
            var db = side == RecordSide.Src ? sourceDb : kit.RawDst;
            await db.KeyDeleteAsync(witness.Keys(kit.Group, key, side).Key.Effect.Tokens);
        }
    }

    [Fact]
    public async Task A_read_of_a_pending_repair_never_reports_its_intentional_cleanup_as_rollback()
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var writer = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var logical = kit.LibraryPrefix + "repair-during-read";
        (await EffectAsync(writer, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "stale")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var repair = writer.CreateRepairTarget(state, logical, RecordSide.Dst);
        await CommitWithoutAdoptingAsync(kit, state, repair);
        var pending = (await kit.ReadStateAsync())!;
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reports = new ConcurrentBag<RecordSide>();
        var src = ObserveSamples(kit.RawSrc, async (sample, _) =>
        {
            var reply = await sample();
            observed.TrySetResult();
            return reply;
        });
        var dst = ObserveSamples(kit.RawDst, async (sample, count) =>
        {
            await observed.Task.WaitAsync(Ct);
            if (count == 1)
            {
                (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
            }

            return await sample();
        });
        var reader = WithDatabases(kit, src, dst, (_, _, side) => reports.Add(side));

        (await reader.ReadAsync(kit.Group, logical, pending, Ct)).IsNull.Should().BeTrue();
        reports.Should().BeEmpty();
        observed.Task.IsCompleted.Should().BeFalse();
        (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Repair_does_not_flush_a_healthy_write_between_samples(bool sourceFirst)
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var key = kit.LibraryPrefix + "between-samples";
        var side = sourceFirst ? RecordSide.Src : RecordSide.Dst;
        var database = sourceFirst ? kit.RawSrc : kit.RawDst;
        var witness = WithWriteBetweenSamples(kit, state.Id, key, side);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);

        var result = await witness.RepairAsync(kit.Group, key, side, state, kit.Sequence, options, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await kit.ReadStateAsync())!.Id.Should().Be(state.Id);
        (await database.StringGetAsync(key)).Should().Be((RedisValue)"healthy");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_rolled_key_and_a_rolled_checkpoint_cannot_replace_each_others_pending_repair(bool checkpointFirst)
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copied) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "rolled";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var keys = witness.Keys(kit.Group, logical, RecordSide.Dst);
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "value"))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);
        await kit.RawDst.KeyDeleteAsync([keys.Key.Effect.Tokens, keys.Checkpoints.Tokens]);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var complete = new SequenceOptions(
            Fence: lease.Fence,
            HoldsLease: () => lease.HoldsLease,
            ReadWitnessRepairInventory: (_, _, _) => Task.FromResult(new WitnessRepairInventory([logical], Complete: true)));
        var incomplete = complete with { ReadWitnessRepairInventory = (_, _, _) => Task.FromResult(new WitnessRepairInventory([], Complete: false)) };

        if (checkpointFirst)
        {
            (await witness.RepairCheckpointAsync(kit.Group, RecordSide.Dst, 0, state, kit.Sequence, incomplete, Ct))
                .Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        }
        else
        {
            var reverse = TwoServerKit.Target(state, KeyMoveStates.Preparing, "rev") with { NPop = 1 };
            (await kit.RunAsync(state, reverse, complete)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
            var entry = (await kit.ReadStateAsync())!;
            var receipt = kit.Placement.Names(RecordSide.Src).WitnessKeyReceipt(logical, peer: true);
            await kit.RawSrc.SetAddAsync(receipt, "wrong-type");
            (await witness.RepairAsync(kit.Group, logical, RecordSide.Dst, entry, kit.Sequence, complete, Ct))
                .Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        }

        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        var replacement = checkpointFirst
            ? await witness.RepairAsync(kit.Group, logical, RecordSide.Dst, pending, kit.Sequence, complete, Ct)
            : await witness.RepairCheckpointAsync(kit.Group, RecordSide.Dst, 0, pending, kit.Sequence, complete, Ct);

        replacement.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Id.Should().Be(pending.Id);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Fact]
    public async Task A_terminal_checkpoint_repair_fences_and_flushes_all_rolled_destination_slots()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await PrepareAsync(kit);
        state = state with { State = KeyMoveStates.Done, NPop = 1 };
        var placement = new MovePlacement(kit.Views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: true);
        var src = kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src");
        var dst = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        var witness = placement.Witnesses(kit.Generations, kit.Time);
        string[] logical = [kit.LibraryPrefix + "{first}:stale", kit.LibraryPrefix + "{second}:stale"];
        var slots = Array.ConvertAll(logical, key => placement.Names(RecordSide.Dst).SlotOfContractKey(key));
        slots.Distinct().Should().HaveCount(2);
        var keys = Array.ConvertAll(logical, key => witness.Keys(kit.Group, key, RecordSide.Dst).Checkpoints);
        foreach (var key in keys)
        {
            await CommitAsync(dst, key.Control, state);
        }

        (await witness.CheckpointShardsAsync(kit.Group, state.Id, slots, null, Ct)).Should().BeTrue();
        for (var i = 0; i < slots.Length; i++)
        {
            await kit.RawDst.StringSetAsync(logical[i], "stale");
            await kit.RawDst.KeyDeleteAsync(keys[i].Tokens);
        }

        var lease = placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var scanned = new ConcurrentBag<int>();
        var releaseInventory = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, ReadWitnessRepairInventory: InventoryAsync);
        var sequence = new RepairProbeSequence(async target =>
        {
            target.Ep.Should().Be(state.Ep + 1);
            var values = (target.Set ?? []).ToDictionary(item => item.Field, item => item.Value);
            var pending = state with { Ep = target.Ep, Id = target.Id, Prev = target.Prev, Durable = false, Values = values };
            foreach (var key in keys)
            {
                await CommitAsync(dst, key.Control, pending);
            }

            await CommitAsync(src, kit.SrcRecord, pending);
            var finishing = witness.FinishRepairAsync(kit.Group, pending, options, () => Task.FromResult(lease.HoldsLease), Ct);
            try
            {
                scanned.Should().BeEquivalentTo(slots);
                pending.Field("wr:slot").Should().StartWith("bits:");
            }
            finally
            {
                releaseInventory.TrySetResult();
                await finishing;
            }

            if (!await finishing ||
                !await witness.CheckpointShardsAsync(kit.Group, pending.Id, slots, null, Ct))
            {
                return new TransitionResult(TransitionOutcome.CommitIncomplete);
            }

            return new TransitionResult(TransitionOutcome.Completed);
        });

        (await witness.RepairCheckpointAsync(kit.Group, RecordSide.Dst, slots[0], state, sequence, options, Ct))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        scanned.Should().BeEquivalentTo(slots);
        (await kit.RawDst.KeyExistsAsync([.. logical.Select(key => (RedisKey)key)])).Should().Be(0);

        async Task<WitnessRepairInventory> InventoryAsync(RecordSide side, int slot, CancellationToken ct)
        {
            side.Should().Be(RecordSide.Dst);
            scanned.Add(slot);
            await releaseInventory.Task.WaitAsync(ct);
            return new WitnessRepairInventory([logical[Array.IndexOf(slots, slot)]], Complete: true);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_new_leader_finishes_clearing_the_peer_after_a_partial_repair(bool scripts)
    {
        await using var kit = await OpenCheckpointedAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var src = Records(kit, RecordSide.Src, logical);
        var dst = Records(kit, RecordSide.Dst, logical);
        var receipt = kit.Placement.Names(RecordSide.Src).WitnessKeyReceipt(logical, peer: true);
        await kit.RawDst.StringSetAsync(dst.Effect.Data, "rolled");
        await kit.RawSrc.SetAddAsync(src.PeerWitnesses, "lost-token");
        await kit.RawSrc.SetAddAsync(receipt, "wrong-type");

        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        (await witness.RepairAsync(kit.Group, logical, RecordSide.Dst, state, kit.Sequence, options, Ct)).Outcome
            .Should().Be(TransitionOutcome.CommitIncomplete);
        (await kit.RawDst.KeyExistsAsync(dst.Effect.Data)).Should().BeFalse();
        (await kit.RawSrc.SetContainsAsync(src.PeerWitnesses, "lost-token")).Should().BeTrue();
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();

        await lease.ReleaseAsync();
        await kit.RawSrc.KeyDeleteAsync(receipt);
        var successor = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await successor.TryHoldAsync()).Should().BeTrue();
        var resumed = new SequenceOptions(Fence: successor.Fence, HoldsLease: () => successor.HoldsLease);

        (await kit.Sequence.ResumeAsync(kit.Group, resumed, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        var repaired = (await kit.ReadStateAsync())!;
        repaired.Durable.Should().BeTrue();
        var token = (await kit.RawDst.SetMembersAsync(dst.Effect.Tokens)).Should().ContainSingle().Which;
        token.ToString().Should().StartWith(repaired.Id + "/");
        (await kit.RawSrc.SetMembersAsync(src.PeerWitnesses)).Should().Equal(token);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reverse_entry_stays_unadoptable_until_an_indexed_tombstone_is_repaired(bool copied)
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        if (copied)
        {
            (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copied) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            state = (await kit.ReadStateAsync())!;
        }

        var logical = kit.LibraryPrefix + "value";
        var records = Records(kit, RecordSide.Dst, logical);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        await kit.RawDst.StringSetAsync(records.Effect.Data, "old");
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, "old", RedisValue.Null)).Outcome.Should().Be(CheckedMoveOutcome.Applied);

        // Only the peer retains its index entry and evidence of the lost delete.
        await kit.RawDst.KeyDeleteAsync([records.Effect.Tokens, kit.Placement.Names(RecordSide.Dst).WitnessIndex(kit.Group, 0)]);
        await kit.RawDst.StringSetAsync(records.Effect.Data, "old");
        var srcWithoutSetScan = InterceptingProxy.Wrap(kit.RawSrc, (method, _) =>
            method.Name == nameof(IDatabase.SetScanAsync) ? RefuseSetScanAsync() : InterceptingProxy.Proceed);
        var settling = WithDatabases(kit, srcWithoutSetScan, kit.RawDst);
        (await settling.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeFalse();

        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        var reverse = TwoServerKit.Target(state, KeyMoveStates.Preparing, "rev") with { NPop = 1 };
        (await kit.RunAsync(state, reverse, options)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();

        (await witness.RepairAsync(kit.Group, logical, RecordSide.Dst, pending, kit.Sequence, options, Ct)).Outcome
            .Should().Be(TransitionOutcome.Completed);
        var repaired = (await kit.ReadStateAsync())!;
        repaired.Durable.Should().BeTrue();
        repaired.Direction.Should().Be("rev");
        (await witness.ReadAsync(kit.Group, logical, repaired, Ct)).IsNull.Should().BeTrue();
        (await settling.SettleAsync(kit.Group, repaired.Id, () => true, Ct)).Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task One_pending_reverse_entry_repair_recovers_all_rolled_keys(bool bothSides)
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var adopted = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var first = kit.LibraryPrefix + "rolled-1";
        var second = kit.LibraryPrefix + "rolled-2";
        var healthy = kit.LibraryPrefix + "healthy";
        var secondSide = bothSides ? RecordSide.Src : RecordSide.Dst;
        foreach (var (logical, side) in new[] { (first, RecordSide.Dst), (second, secondSide), (healthy, RecordSide.Dst) })
        {
            (await EffectAsync(witness, kit, adopted.Id, logical, side, RedisValue.Null, "value")).Outcome
                .Should().Be(CheckedMoveOutcome.Applied);
        }

        foreach (var (rolled, side) in new[] { (first, RecordSide.Dst), (second, secondSide) })
        {
            var db = side == RecordSide.Src ? kit.RawSrc : kit.RawDst;
            kit.Generations.Change(side);
            await db.KeyDeleteAsync(Records(kit, side, rolled).Effect.Tokens);
            await db.StringSetAsync(rolled, "stale");
        }

        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        var reverse = TwoServerKit.Target(adopted, KeyMoveStates.Preparing, "rev") with { NPop = 1 };
        (await kit.RunAsync(adopted, reverse, options)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;

        (await witness.RepairAsync(kit.Group, first, RecordSide.Dst, pending, kit.Sequence, options, Ct)).Outcome
            .Should().Be(TransitionOutcome.Completed);

        var repaired = (await kit.ReadStateAsync())!;
        repaired.Durable.Should().BeTrue();
        repaired.Ep.Should().Be(pending.Ep + 1);
        await AssertCheckpointAsync(kit, repaired.Id);
        (await kit.RawDst.KeyExistsAsync(first)).Should().BeFalse();
        (await (bothSides ? kit.RawSrc : kit.RawDst).KeyExistsAsync(second)).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(healthy)).Should().Be((RedisValue)"value");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Forward_entry_checkpoint_repair_fences_the_roll_and_revalidates_its_gate_before_publication(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var prior = await PrepareAsync(kit);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var stop = new SequenceOptions(BeforeDurable: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)));
        (await kit.RunAsync(prior, target, stop)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;
        pending.Field(StateFields.CommitBegun).Should().Be(pending.Id);
        await AssertCheckpointAsync(kit, pending.Id);
        var logical = kit.LibraryPrefix + "rolled-forward-checkpoint";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var local = witness.Keys(kit.Group, logical, RecordSide.Src).Checkpoints;
        kit.Generations.Change(RecordSide.Src);
        await kit.RawSrc.KeyDeleteAsync(local.Tokens);
        await kit.RawSrc.StringSetAsync(logical, "stale");

        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, ReadWitnessRepairInventory: (_, _, _) =>
            Task.FromResult(new WitnessRepairInventory([logical], Complete: true)));
        var authorize = kit.WithGateRecovery(options).RecheckInstanceGate!;
        var gateChecks = new List<string>();
        var fenced = options with { RecheckInstanceGate = RecheckAsync };
        kit.Trace.Clear();

        var blocked = await witness.RepairCheckpointAsync(kit.Group, RecordSide.Src, 0, pending, kit.Sequence, fenced, Ct);

        blocked.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        var repairing = (await kit.ReadStateAsync())!;
        repairing.Id.Should().NotBe(pending.Id);
        repairing.Ep.Should().Be(pending.Ep + 1);
        repairing.Prev.Should().Be(pending.Prev);
        repairing.Field(InstanceWitness.EntryCheckpoint).Should().Be(repairing.Id);
        repairing.Durable.Should().BeFalse();
        gateChecks.Should().Equal(pending.Id, repairing.Id);
        kit.Trace.Should().NotContain("dst:durable");

        (await kit.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == repairing.Id && state.Durable);
        await AssertCheckpointAsync(kit, repairing.Id);
        (await kit.RawSrc.KeyExistsAsync(logical)).Should().BeFalse();

        Task<InstanceGateDecision> RecheckAsync(string group, StateRecord state, CancellationToken cancellationToken)
        {
            gateChecks.Add(state.Id);
            return state.Id == pending.Id
                ? authorize(group, state, cancellationToken)
                : Task.FromResult(new InstanceGateDecision([new GateFailure("test", "current gate evidence was refused")]));
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task Repair_of_a_lost_shard_checkpoint_flushes_all_owned_data_before_replacing_its_witness(bool scripts, bool source)
    {
        await using var kit = await OpenCheckpointedAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var db = source ? kit.RawSrc : kit.RawDst;
        var logical = kit.LibraryPrefix + "pre-checkpoint";
        var second = kit.LibraryPrefix + "another";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var checkpoint = witness.Keys(kit.Group, logical, side).Checkpoints;
        await db.StringSetAsync(logical, "stale");
        await db.StringSetAsync(second, "also stale");
        await db.KeyDeleteAsync(checkpoint.Tokens);
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).IsNull.Should().BeTrue();
        (await witness.ReadAsync(kit.Group, second, state, Ct)).IsNull.Should().BeTrue();

        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, ReadWitnessRepairInventory: Scan);
        (await witness.RepairCheckpointAsync(kit.Group, side, 0, state, kit.Sequence, options, Ct)).Outcome
            .Should().Be(TransitionOutcome.Completed);
        var repaired = (await kit.ReadStateAsync())!;
        repaired.Ep.Should().Be(state.Ep + 1);
        (await db.KeyExistsAsync([logical, second])).Should().Be(0);
        (await db.SetLengthAsync(checkpoint.Tokens)).Should().Be(1);
        (await witness.SettleAsync(kit.Group, repaired.Id, () => lease.HoldsLease, Ct)).Should().BeTrue();

        async Task<WitnessRepairInventory> Scan(RecordSide rolled, int slot, CancellationToken ct)
        {
            rolled.Should().Be(side);
            slot.Should().Be(0);
            ct.ThrowIfCancellationRequested();
            (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
            (await kit.RecordAsync(side))[StateFields.Id].Should().NotBe(state.Id);
            return new WitnessRepairInventory([logical, second], Complete: true);
        }
    }

    [Fact]
    public async Task Abandon_refuses_a_repair_with_a_pending_entry_checkpoint()
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var records = Records(kit, RecordSide.Dst, logical);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "new")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        await kit.RawDst.KeyDeleteAsync(records.Effect.Tokens);

        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        var reverse = TwoServerKit.Target(state, KeyMoveStates.Preparing, "rev") with { NPop = 1 };
        (await kit.RunAsync(state, reverse, options)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;
        var paused = options with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.BarrierStuck)) };
        (await witness.RepairAsync(kit.Group, logical, RecordSide.Dst, pending, kit.Sequence, paused, Ct)).Outcome
            .Should().Be(TransitionOutcome.BarrierStuck);
        var repair = (await kit.ReadStateAsync())!;
        repair.Field(StateFields.CommitBegun).Should().NotBe(repair.Id);

        (await kit.Sequence.AbandonAsync(kit.Group, false, 0, options, Ct)).Outcome.Should().Be(TransitionOutcome.AbandonRefused);
        var stillPending = (await kit.ReadStateAsync())!;
        stillPending.Id.Should().Be(repair.Id);
        stillPending.Durable.Should().BeFalse();
        stillPending.Field(InstanceWitness.EntryCheckpoint).Should().Be(repair.Id);

        (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        await AssertCheckpointAsync(kit, (await kit.ReadStateAsync())!.Id);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task An_incomplete_checkpoint_inventory_leaves_the_witness_and_state_pending(bool loseState, bool interruptQuarantine)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var preparing = await PrepareAsync(kit);
        (await kit.RunAsync(preparing, TwoServerKit.Target(preparing, KeyMoveStates.Copying) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        var copying = (await kit.ReadStateAsync())!;
        (await kit.RunAsync(copying, TwoServerKit.Target(copying, KeyMoveStates.Copied) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "pre-checkpoint";
        var omitted = kit.LibraryPrefix + "omitted";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var dst = witness.Keys(kit.Group, logical, RecordSide.Dst).Checkpoints;
        var src = witness.Keys(kit.Group, logical, RecordSide.Src).Checkpoints;
        await kit.RawDst.StringSetAsync(logical, "stale");
        await kit.RawDst.StringSetAsync(omitted, "also stale");
        await kit.RawDst.KeyDeleteAsync(dst.Tokens);

        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, ReadWitnessRepairInventory: (_, _, _) => Task.FromResult(new WitnessRepairInventory([logical], Complete: false)));
        (await witness.RepairCheckpointAsync(kit.Group, RecordSide.Dst, 0, state, kit.Sequence, options, Ct)).Outcome
            .Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        (await kit.RawSrc.SetLengthAsync(src.PeerWitnesses)).Should().Be(1);
        (await kit.RawDst.StringGetAsync(omitted)).Should().Be((RedisValue)"also stale");
        (await witness.ReadAsync(kit.Group, omitted, pending, Ct)).IsNull.Should().BeTrue();

        if (loseState)
        {
            await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        }

        var reassert = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct, options);
        reassert.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        if (loseState)
        {
            reassert.Transition.Detail.Should().Contain("repair state was lost");
            (await kit.ReadStateAsync()).Should().BeNull();
            var staleConfirmation = await recovery.StateRecovery.ReassertAsync(kit.Group, "quarantine witness repair another-id", null, null, null, Ct, options);
            staleConfirmation.Outcome.Should().Be(RecoveryOutcome.StateChanged);
            (await kit.ReadStateAsync()).Should().BeNull();
            if (interruptQuarantine)
            {
                kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Src, "CTLSYNC", TwoServerKit.CutMode.Down));
            }

            var stopped = await recovery.StateRecovery.ReassertAsync(kit.Group, "quarantine witness repair " + pending.Id, null, null, null, Ct, options);
            if (interruptQuarantine)
            {
                stopped.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
                kit.Cuts.Clear();
                (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.WitnessRepairQuarantined);
            }
            else
            {
                stopped.Outcome.Should().Be(RecoveryOutcome.Quarantined);
            }

            var quarantined = (await kit.ReadStateAsync())!;
            quarantined.Id.Should().NotBe(pending.Id);
            quarantined.Durable.Should().BeFalse();
            kit.Trace.Clear();
            (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.WitnessRepairQuarantined);
            kit.Trace.Should().BeEmpty();
            kit.Reports.Should().ContainSingle(entry => entry.Kind == "witness_repair_quarantined");
            foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
            {
                var control = await kit.RecordAsync(side);
                control[StateFields.Id].Should().Be(quarantined.Id);
                control[StateFields.Durable].Should().Be("0");
            }
            (await new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version).DurableAsync(kit.StateKey, quarantined.Id)).Should().Be(MoveScripts.ExpectationFailed);
            (await new MoveScripts(kit.RawDst, false, kit.DstCapabilities.Version).DurableAsync(kit.StateKey, quarantined.Id)).Should().Be(MoveScripts.ExpectationFailed);
            (await kit.ReadStateAsync())!.Durable.Should().BeFalse();

            var staleRelease = await recovery.StateRecovery.ReassertAsync(kit.Group, "release witness quarantine " + pending.Id, null, null, null, Ct, options);
            staleRelease.Outcome.Should().Be(RecoveryOutcome.StateChanged);
            var confirmation = "release witness quarantine " + quarantined.Id;
            var incompleteRelease = await recovery.StateRecovery.ReassertAsync(kit.Group, confirmation, null, null, null, Ct, options);
            incompleteRelease.Transition!.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
            (await kit.ReadStateAsync())!.Id.Should().Be(quarantined.Id);
            (await kit.RawDst.KeyExistsAsync([logical, omitted])).Should().Be(2);

            var inventory = options with { ReadWitnessRepairInventory = (_, _, _) => Task.FromResult(new WitnessRepairInventory([logical, omitted], Complete: true)) };
            var released = await recovery.StateRecovery.ReassertAsync(kit.Group, confirmation, null, null, null, Ct, inventory);
            released.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
            var rebuilt = (await kit.ReadStateAsync())!;
            rebuilt.Ep.Should().Be(quarantined.Ep + 1);
            rebuilt.Durable.Should().BeTrue();
            await AssertCheckpointAsync(kit, rebuilt.Id);
            (await kit.RawDst.KeyExistsAsync([logical, omitted])).Should().Be(0);
            return;
        }

        reassert.Transition.Detail.Should().Contain("repair must be resumed");
        (await kit.ReadStateAsync())!.Id.Should().Be(pending.Id);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();

        var complete = options with { ReadWitnessRepairInventory = (_, _, _) => Task.FromResult(new WitnessRepairInventory([logical, omitted], Complete: true)) };
        (await kit.Sequence.ResumeAsync(kit.Group, complete, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RawDst.KeyExistsAsync([logical, omitted])).Should().Be(0);
    }

    [Theory]
    [InlineData("fwd", "S5", "fwd")]
    [InlineData("rev", "S0", "none")]
    public async Task A_published_exit_can_repair_a_rolled_key(string direction, string terminal, string terminalDirection)
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copied, direction) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        var copied = (await kit.ReadStateAsync())!;
        var exit = TwoServerKit.Target(copied, terminal, terminalDirection);
        await CommitWithoutAdoptingAsync(kit, copied, exit);
        var destination = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        (await destination.DurableAsync(kit.StateKey, exit.Id)).Should().Be(MoveScripts.Written);
        var adopted = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "rolled";
        var src = Records(kit, RecordSide.Src, logical);
        await kit.RawDst.StringSetAsync(logical, "stale");
        await kit.RawSrc.SetAddAsync(src.PeerWitnesses, adopted.Id + "/missing");
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);

        var result = await kit.Placement.Witnesses(kit.Generations, kit.Time).RepairAsync(kit.Group, logical, RecordSide.Dst, adopted, kit.Sequence, options, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        var repaired = (await kit.ReadStateAsync())!;
        repaired.State.Should().Be(terminal);
        repaired.Ep.Should().Be(adopted.Ep + 1);
        (await kit.RawDst.KeyExistsAsync(logical)).Should().BeFalse();
        var token = (await kit.RawDst.SetMembersAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens)).Should().ContainSingle().Which;
        (await kit.RawSrc.SetMembersAsync(src.PeerWitnesses)).Should().Equal(token);
    }

    [Fact]
    public async Task Abandon_refuses_a_repair_of_an_adopted_state_before_the_commit_marker()
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var adopted = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var peer = Records(kit, RecordSide.Src, logical);
        await kit.RawSrc.SetAddAsync(peer.PeerWitnesses, adopted.Id + "/missing");
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        var paused = options with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.BarrierStuck)) };
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.RepairAsync(kit.Group, logical, RecordSide.Dst, adopted, kit.Sequence, paused, Ct)).Outcome
            .Should().Be(TransitionOutcome.BarrierStuck);
        var repairing = (await kit.ReadStateAsync())!;
        repairing.Field(StateFields.CommitBegun).Should().NotBe(repairing.Id);

        (await kit.Sequence.AbandonAsync(kit.Group, false, 0, options, Ct)).Outcome.Should().Be(TransitionOutcome.AbandonRefused);
        (await kit.ReadStateAsync())!.Id.Should().Be(repairing.Id);
        (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RawSrc.SetContainsAsync(peer.PeerWitnesses, adopted.Id + "/missing")).Should().BeFalse();
    }

    private static async Task CommitAsync(MoveScripts scripts, RedisKey control, StateRecord state)
    {
        await scripts.ControlSyncAsync(control, state.ToControlRecord([]));
        await scripts.ControlCommitAsync(control, state.Ep, state.Id);
    }

    private static async IAsyncEnumerable<RedisValue> RefuseSetScanAsync()
    {
        yield return await Task.FromException<RedisValue>(
            new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown command 'SSCAN'"));
    }

    private static async Task<(string Logical, LeaderLease Lease, SequenceOptions Options, StateRecord Quarantined)> QuarantineWitnessRepairAsync(
        InstanceRecoveryKit recovery, bool safeguardsIntact)
    {
        var kit = recovery.Kit;
        var off = await kit.SeedAsync();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await kit.RunAsync(off, TwoServerKit.Target(off, KeyMoveStates.Off, "none"))).Outcome.Should().Be(TransitionOutcome.Completed);
        off = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "recovered-off-repair";
        (await EffectAsync(witness, kit, off.Id, logical, RecordSide.Dst, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        if (!safeguardsIntact)
        {
            await kit.RawDst.KeyDeleteAsync(witness.Keys(kit.Group, logical, RecordSide.Dst).Key.Effect.Tokens);
        }

        var repair = witness.CreateRepairTarget(off, logical, RecordSide.Dst);
        await CommitWithoutAdoptingAsync(kit, off, repair);
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var recreate = await recovery.StateRecovery.RecreateAsync(
            kit.Group, [new PeerIdentity(off.State, off.Direction, repair.Ep, repair.Id)], ["c1"], null, Ct);
        recreate.Outcome.Should().Be(RecoveryOutcome.RecordsDisagree);
        (await kit.ReadStateAsync()).Should().BeNull();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        (await recovery.StateRecovery.ReassertAsync(kit.Group, "quarantine witness repair " + repair.Id, null, null, null, Ct, options))
            .Outcome.Should().Be(RecoveryOutcome.Quarantined);
        var quarantined = (await kit.ReadStateAsync())!;
        (await kit.Sequence.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.WitnessRepairQuarantined);
        kit.Reports.Should().ContainSingle(entry => entry.Kind == "witness_repair_quarantined");
        return (logical, lease, options, quarantined);
    }

    private sealed class RepairProbeSequence(Func<StateTarget, Task<TransitionResult>> run) : ITransitionSequence
    {
        public Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            run(target);

        public Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }
}
