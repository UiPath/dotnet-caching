using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData("dst:transit")]
    [InlineData("src:ctlsync")]
    public async Task A_named_reassert_cannot_overwrite_a_control_restored_after_admission(string cut)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var adopted = await EnterCopyingAsync(kit);
        var source = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawDst.KeyDeleteAsync(kit.DstRecord);
        kit.BeforeExecAsync = step => step == cut ? kit.RawSrc.HashSetAsync(kit.SrcRecord, source) : Task.CompletedTask;

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (KeyMoveStates.Copied, "fwd"), ["c1"], null, Ct);

        result.Transition!.Outcome.Should().NotBe(TransitionOutcome.Completed);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(adopted.Id);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Fact]
    public async Task A_named_reassert_reselects_the_stage_after_the_admitted_generation_changes()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var adopted = await EnterCopyingAsync(kit);
        var source = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawDst.KeyDeleteAsync(kit.DstRecord);
        kit.BeforeExecAsync = async step =>
        {
            if (step == "dst:transit")
            {
                kit.Generations.Change(RecordSide.Src);
                await kit.RawSrc.HashSetAsync(kit.SrcRecord, source);
            }
        };

        var refused = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (KeyMoveStates.Copied, "fwd"), ["c1"], null, Ct);

        refused.Transition!.Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(adopted.Id);
        kit.BeforeExecAsync = null;
        var reselected = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (adopted.State, adopted.Direction), ["c1"], null, Ct);

        reselected.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Durable && state.State == KeyMoveStates.Copying);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Recovery_can_rebuild_off_from_a_surviving_one_copy_predecessor(bool recreate)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var preparing = await PrepareAsync(kit);
        (await kit.RunAsync(preparing, TwoServerKit.Target(preparing, KeyMoveStates.Off, "none"))).Outcome.Should().Be(TransitionOutcome.Completed);
        var off = (await kit.ReadStateAsync())!;
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);

        var result = recreate
            ? await recovery.StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(off.State, off.Direction, off.Ep, off.Id)], ["c1"], null, Ct)
            : await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        var rebuilt = (await kit.ReadStateAsync())!;
        rebuilt.Durable.Should().BeTrue();
        rebuilt.State.Should().Be(KeyMoveStates.Off);
    }

    [Fact]
    public async Task Recreate_can_recover_the_proven_off_predecessor_of_uncommitted_controls()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var off = await kit.SeedAsync();
        var options = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)));
        var next = TwoServerKit.Target(off);
        (await kit.RunAsync(off, next, options)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);

        var result = await recovery.StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(off.State, off.Direction, off.Ep, off.Id)], ["c1"], null, Ct);

        result.Transition.Should().NotBeNull();
        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.State == KeyMoveStates.Off && state.Durable && state.Ep > next.Ep);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task First_enable_cannot_replace_surviving_instance_control_evidence(bool scripts, bool sourceOnly)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var state = await PrepareAsync(kit);
        (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        if (sourceOnly)
        {
            await kit.RawDst.KeyDeleteAsync(kit.DstRecord);
        }
        else
        {
            await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
            var dst = (await kit.RecordAsync(RecordSide.Dst))[StateFields.Id];
            await kit.RawDst.HashSetAsync(kit.DstRecord, InstanceWitness.RepairIdentity, dst);
        }

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().BeLessThan(0);
        (await kit.ReadStateAsync()).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task First_enable_consumes_both_enrollments_and_the_next_init_refreshes_off_in_place(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;

        (await recovery.Store.InitAsync(kit.Group, ["c1"], Ct)).Code.Should().Be(MoveScripts.StateNotInitial);

        var created = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        created.Code.Should().Be(MoveScripts.StateCreated);
        var stored = (await kit.ReadStateAsync())!;
        stored.Durable.Should().BeTrue();
        stored.Id.Should().Be(created.Id);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(created.Id);
        (await kit.RecordAsync(RecordSide.Dst))[StateFields.Id].Should().Be(created.Id);
        var used = $"used:{created.Id}:{stored.CacheSet}";
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).Should().Be((RedisValue)used);
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).Should().Be((RedisValue)used);
        var refreshed = await recovery.Store.InitAsync(kit.Group, ["c1", "c2"], Ct);
        refreshed.Code.Should().Be(MoveScripts.StateRefreshed);
        refreshed.Id.Should().Be(created.Id);
        (await kit.ReadStateAsync())!.CacheIds.Should().Equal("c1", "c2");
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).Should().Be((RedisValue)used);
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).Should().Be((RedisValue)used);
    }

    [Fact]
    public async Task First_enable_cannot_overwrite_a_control_that_reappears_after_the_freshness_read()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        kit.BeforeExecAsync = step => step == "dst:transit"
            ? kit.RawSrc.HashSetAsync(kit.SrcRecord, InstanceWitness.RepairIdentity, "surviving-repair")
            : Task.CompletedTask;

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().BeLessThan(0);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        (await kit.RecordAsync(RecordSide.Src)).Should().ContainSingle().Which.Value.Should().Be("surviving-repair");
    }

    [Fact]
    public async Task Abandon_cannot_overwrite_a_two_copy_control_that_reappears_during_first_enable()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        HashEntry[] control =
        [
            new(StateFields.Ep, 5), new(StateFields.Id, "surviving-copy"), new(StateFields.State, KeyMoveStates.Copying),
            new(StateFields.Direction, "fwd"), new(StateFields.Durable, "1"), new(StateFields.RecordNPop, "1"),
        ];
        kit.BeforeExecAsync = step => step == "dst:transit" ? kit.RawSrc.HashSetAsync(kit.SrcRecord, control) : Task.CompletedTask;
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().BeLessThan(0);
        kit.BeforeExecAsync = null;
        var pending = (await kit.ReadStateAsync())!;

        var abandoned = await kit.Sequence.AbandonAsync(kit.Group, false, 0, null, Ct);

        abandoned.Outcome.Should().Be(TransitionOutcome.AbandonRefused);
        (await kit.ReadStateAsync())!.Id.Should().Be(pending.Id);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be("surviving-copy");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Named_reassert_requires_durable_evidence_and_cannot_replace_pending_state(bool pending)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        string? pendingId = null;
        if (pending)
        {
            var source = await OpenCopyingAsync();
            var target = TwoServerKit.Target(source, KeyMoveStates.Copied) with { NPop = 1 };
            var stop = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)));
            (await kit.RunAsync(source, target, stop)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
            pendingId = target.Id;
            await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
            await kit.RawDst.KeyDeleteAsync(kit.DstRecord);
        }

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (KeyMoveStates.Copying, "rev"), ["c1"], null, Ct);

        (result.Transition?.Outcome).Should().NotBe(TransitionOutcome.Completed);
        ((await kit.ReadStateAsync())?.Id).Should().Be(pendingId);

        async Task<StateRecord> OpenCopyingAsync()
        {
            var prior = await PrepareAsync(kit);
            (await kit.RunAsync(prior, TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 }))
                .Outcome.Should().Be(TransitionOutcome.Completed);
            return (await kit.ReadStateAsync())!;
        }
    }

    [Fact]
    public async Task Abandon_refuses_a_newer_uncommitted_control_before_writing_state()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await PrepareAsync(kit);
        var target = TwoServerKit.Target(state, KeyMoveStates.Switching);
        var stopped = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)));
        (await kit.RunAsync(state, target, stopped)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Ep, target.Ep + 2);

        (await kit.Sequence.AbandonAsync(kit.Group, false, 0, null, Ct)).Outcome.Should().Be(TransitionOutcome.AbandonRefused);
        (await kit.ReadStateAsync())!.Id.Should().Be(target.Id);
    }

    [Fact]
    public async Task Abandon_refuses_a_reassert_interrupted_before_its_commit_marker()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await PrepareAsync(kit);
        var stopped = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)));
        var request = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct, stopped);
        request.Transition!.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;
        pending.Field(StateFields.RecoveryHoldIdentity).Should().Be(pending.Id);
        pending.Field(StateFields.CommitBegun).Should().NotBe(pending.Id);

        (await kit.Sequence.AbandonAsync(kit.Group, false, 0, null, Ct)).Outcome.Should().Be(TransitionOutcome.AbandonRefused);
        (await kit.ReadStateAsync())!.Id.Should().Be(pending.Id);
    }

    [Theory]
    [InlineData(KeyMoveStates.Copied)]
    [InlineData(KeyMoveStates.Switching)]
    public async Task Named_reassert_refuses_a_different_stage_while_a_control_survives(string named)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var preparing = await PrepareAsync(kit);
        var copying = TwoServerKit.Target(preparing, KeyMoveStates.Copying) with { NPop = 1 };
        (await kit.RunAsync(preparing, copying)).Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawDst.KeyDeleteAsync([kit.StateKey, kit.DstRecord]);
        kit.Trace.Clear();

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (named, "fwd"), ["c1"], null, Ct);

        result.Outcome.Should().Be(RecoveryOutcome.StateChanged);
        result.Detail.Should().Contain("surviving control");
        (await kit.ReadStateAsync()).Should().BeNull();
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(copying.Id);
        kit.Trace.Should().BeEmpty();
    }

    [Fact]
    public async Task Named_reassert_refuses_an_unreadable_surviving_control()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var stored = await PrepareAsync(kit);
        await kit.RawDst.KeyDeleteAsync(kit.DstRecord);
        await kit.RawSrc.HashDeleteAsync(kit.SrcRecord, StateFields.Ep);

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (KeyMoveStates.Copying, "fwd"), ["c1"], null, Ct);

        result.Outcome.Should().Be(RecoveryOutcome.RecordsDisagree);
        (await kit.ReadStateAsync())!.Id.Should().Be(stored.Id);
    }

    [Theory]
    [InlineData("S4", "fwd", "S1", "fwd")]
    [InlineData("S3", "fwd", "S2", "fwd")]
    [InlineData("S2", "fwd", "S4", "fwd")]
    [InlineData("S1", "fwd", "S4", "rev")]
    public async Task Reassert_rejects_named_stages_that_are_not_legal_successors(string prior, string direction, string target, string targetDirection)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seed = await kit.SeedAsync();
        (await kit.RunAsync(seed, TwoServerKit.Target(seed, prior, direction))).Outcome.Should().Be(TransitionOutcome.Completed);
        var adopted = (await kit.ReadStateAsync())!;
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawDst.KeyDeleteAsync(kit.DstRecord);

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (target, targetDirection), ["c1"], null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Id.Should().Be(adopted.Id);
    }

    [Theory]
    [InlineData("S0", "S5", "fwd")]
    [InlineData("S1", "S5", "fwd")]
    [InlineData("S2", "S5", "fwd")]
    [InlineData("S1", "S0", "none")]
    [InlineData("S2", "S0", "none")]
    public async Task Reassert_cannot_adopt_an_operator_named_terminal_stage_without_matching_adoption(string prior, string target, string direction)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seeded = await kit.SeedAsync();
        if (prior != KeyMoveStates.Off)
        {
            (await kit.RunAsync(seeded, TwoServerKit.Target(seeded, prior))).Outcome.Should().Be(TransitionOutcome.Completed);
        }

        var adopted = (await kit.ReadStateAsync())!;
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawDst.KeyDeleteAsync(kit.DstRecord);

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (target, direction), ["c1"], null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Id.Should().Be(adopted.Id);
    }

    [Theory]
    [InlineData("S3", "fwd")]
    [InlineData("S4", "fwd")]
    [InlineData("S2", "rev")]
    [InlineData("S4", "rev")]
    public async Task Reassert_checkpoints_an_operator_named_two_copy_state(string stage, string direction)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seed = await kit.SeedAsync();
        (await kit.RunAsync(seed, TwoServerKit.Target(seed, stage, direction) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawDst.KeyDeleteAsync(kit.DstRecord);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (stage, direction), ["c1"], null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        var rebuilt = (await kit.ReadStateAsync())!;
        await AssertCheckpointAsync(kit, rebuilt.Id);
    }

    [Fact]
    public async Task An_uncommitted_successor_cannot_prove_that_a_lost_terminal_predecessor_was_adopted()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seed = await kit.SeedAsync();
        var successor = TwoServerKit.Target(seed, KeyMoveStates.Off, "none") with
        {
            Prev = StateRecord.FormatPrev(KeyMoveStates.Done, "fwd", 1, seed.Ep, seed.Id),
        };
        await CommitWithoutAdoptingAsync(kit, seed, successor);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Durable, "0");
        await kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Durable, "0");
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync()).Should().BeNull();
    }

    [Theory]
    [InlineData("S5", true)]
    [InlineData("S3", false)]
    public async Task Removing_operator_text_does_not_remove_a_pending_recoverys_witness_requirement(string stage, bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var previous = await PrepareAsync(kit);
        var pending = TwoServerKit.Target(previous, stage) with
        {
            Prev = StateRecord.FormatPrev(stage, "fwd", 1, previous.Ep, previous.Id),
            NPop = 1,
            HoldOp = "recreated",
        };
        await CommitWithoutAdoptingAsync(kit, previous, pending);
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.HoldOp);

        var result = await kit.ResumeAsync(kit.Group, null, Ct);
        if (stage == KeyMoveStates.Done)
        {
            result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
            (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        }
        else
        {
            result.Outcome.Should().Be(TransitionOutcome.Completed);
            await AssertCheckpointAsync(kit, pending.Id);
        }
    }

    [Theory]
    [InlineData("S1", "fwd", "S3", "fwd", true)]
    [InlineData("S3", "fwd", "S1", "rev", true)]
    [InlineData("S4", "fwd", "S5", "fwd", false)]
    [InlineData("S4", "rev", "S0", "none", false)]
    public async Task Recreate_requires_witness_proof_for_a_lost_state(string prior, string direction, string stage, string targetDirection, bool entry)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seed = await kit.SeedAsync();
        (await kit.RunAsync(seed, TwoServerKit.Target(seed, prior, direction) with { NPop = prior == KeyMoveStates.Preparing ? 0 : 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        var adopted = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(adopted, stage, targetDirection) with { NPop = 1 };
        await CommitWithoutAdoptingAsync(kit, adopted, target);
        await kit.RawDst.HashSetAsync(kit.DstRecord, "c:c1", "open");
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, "c:c1", "open");
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);

        var result = await recovery.StateRecovery.RecreateAsync(
            kit.Group, [new PeerIdentity(stage, targetDirection, target.Ep, target.Id)], ["c1"], null, Ct);

        if (entry)
        {
            result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
            var rebuilt = (await kit.ReadStateAsync())!;
            rebuilt.Durable.Should().BeTrue();
            await AssertCheckpointAsync(kit, rebuilt.Id);
        }
        else
        {
            result.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
            (await kit.ReadStateAsync()).Should().BeNull();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_state_rebuilt_from_the_controls_goes_on_with_the_allowed_keys_of_the_record_and_never_stores_them(bool recreate)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seed = await kit.SeedAsync();
        await kit.WriteAllowedAsync(keys: ("v1:AA", "v1:BB"));
        (await kit.RunAsync(seed, TwoServerKit.Target(seed))).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        var copying = TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 };
        (await kit.RunAsync(state, copying)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RecordAsync(RecordSide.Src)).Keys.Should().NotContain(["ak:src", "ak:dst"], "the control record holds no allowed keys");
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);

        var result = recreate
            ? await recovery.StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(copying.State, copying.Direction, copying.Ep, copying.Id)], ["c1"], null, Ct)
            : await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        var rebuilt = (await kit.ReadStateAsync())!;
        rebuilt.State.Should().Be(KeyMoveStates.Copying);
        rebuilt.FieldNames.Should().NotContain(["ak:src", "ak:dst"], "recovery never restores the allowed keys into the state");
        (await kit.AllowedRecords.ReadAsync(kit.Group, Ct))!.Signature.Should().Be("AA|BB", "the move goes on with the keys of the record, not the ones a current leader would approve");
    }

    [Theory]
    [InlineData(true, true, "")]
    [InlineData(true, false, "")]
    [InlineData(true, true, "differs")]
    [InlineData(false, true, "")]
    [InlineData(false, false, "")]
    [InlineData(false, true, "differs")]
    [InlineData(false, false, "differs")]
    public async Task Recovery_of_a_move_in_flight_is_refused_while_its_allowed_keys_record_is_missing_or_differs_between_the_servers(bool recreate, bool onSource, string change)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seed = await kit.SeedAsync();
        await kit.WriteAllowedAsync(keys: ("v1:AA", "v1:BB"));
        (await kit.RunAsync(seed, TwoServerKit.Target(seed))).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        var copying = TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 };
        (await kit.RunAsync(state, copying)).Outcome.Should().Be(TransitionOutcome.Completed);
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        var raw = onSource ? kit.RawSrc : kit.RawDst;
        if (change.Length == 0)
        {
            await raw.KeyDeleteAsync(kit.AllowedKey(side));
        }
        else
        {
            await raw.HashSetAsync(kit.AllowedKey(side), "dst", "v1:CC");
        }

        await kit.RawDst.KeyDeleteAsync(kit.StateKey);

        var result = recreate
            ? await recovery.StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(copying.State, copying.Direction, copying.Ep, copying.Id)], ["c1"], null, Ct)
            : await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct);

        result.Outcome.Should().Be(RecoveryOutcome.RecordsDisagree);
        result.Detail.Should().Be(InstanceMover.AllowedKeysWait);
        (await kit.ReadStateAsync()).Should().BeNull("nothing is rebuilt over a record that cannot be read");
    }

    [Fact]
    public async Task Recovery_of_an_off_state_needs_no_allowed_keys_record()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seed = await kit.SeedAsync();
        await kit.AllowedRecords.DeleteAsync(kit.Group, Ct);
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);

        var result = await recovery.StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(seed.State, seed.Direction, seed.Ep, seed.Id)], ["c1"], null, Ct);

        result.Outcome.Should().Be(RecoveryOutcome.Done);
    }
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_lost_previously_adopted_exit_has_a_distinct_recovery_alert(bool reassert)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seed = await kit.SeedAsync();
        (await kit.RunAsync(seed, TwoServerKit.Target(seed, KeyMoveStates.Copied) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        var copied = (await kit.ReadStateAsync())!;
        var exit = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        await CommitWithoutAdoptingAsync(kit, copied, exit);
        await kit.RawDst.HashSetAsync(kit.DstRecord, "c:c1", "open");
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, "c:c1", "open");
        await kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst").DurableAsync(kit.StateKey, exit.Id);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        kit.Reports.Clear();

        var result = reassert
            ? await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct)
            : await recovery.StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(exit.State, exit.Direction, exit.Ep, exit.Id)], ["c1"], null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        result.Transition.Detail.Should().Contain("no surviving proof of adoption");
        kit.Reports.Should().ContainSingle(entry => entry.Kind == "witness_exit_recovery_unproven");
        (await kit.ReadStateAsync()).Should().BeNull();
    }

    [Theory]
    [InlineData(KeyMoveStates.Copying, true)]
    [InlineData(KeyMoveStates.Done, false)]
    public async Task Resume_of_a_rebuilt_target_without_a_witness_marker_applies_the_same_requirements(string stage, bool entry)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var previous = await PrepareAsync(kit);
        var pending = TwoServerKit.Target(previous, stage) with
        {
            Prev = StateRecord.FormatPrev(stage, "fwd", 1, previous.Ep, previous.Id),
            NPop = 1,
            HoldOp = "recreated",
        };
        await CommitWithoutAdoptingAsync(kit, previous, pending);

        var result = await kit.ResumeAsync(kit.Group, null, Ct);

        result.Outcome.Should().Be(entry ? TransitionOutcome.Completed : TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Durable.Should().Be(entry);
        if (entry)
        {
            await AssertCheckpointAsync(kit, pending.Id);
        }
    }

    [Fact]
    public async Task Cold_start_can_return_a_surviving_adopted_done_state_to_off()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seed = await kit.SeedAsync();
        var done = TwoServerKit.Target(seed, KeyMoveStates.Done) with { NPop = 1 };
        await CommitWithoutAdoptingAsync(kit, seed, done);
        var dst = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        await dst.DurableAsync(kit.StateKey, done.Id);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ColdStart, "-");
        var adopted = (await kit.ReadStateAsync())!;
        var off = TwoServerKit.Target(adopted, KeyMoveStates.Off, "none");

        (await kit.RunAsync(adopted, off)).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        state.State.Should().Be(KeyMoveStates.Off);
        state.Durable.Should().BeTrue();
        state.Field(StateFields.ColdStart).Should().Be("-");
    }

    [Fact]
    public async Task A_failover_during_the_checkpoint_leaves_it_unproven()
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.CheckpointShardsAsync(kit.Group, state.Id, [0], null, Ct)).Should().BeTrue();
        var reads = 0;
        kit.Generations.Rewrite = (side, _, real) =>
            side == RecordSide.Dst && Interlocked.Increment(ref reads) == 2 && real is { } generation ? generation with { RunId = generation.RunId + "#moved" } : real;

        (await witness.CheckpointShardsAsync(kit.Group, state.Id, [0], null, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task Retrying_a_checkpoint_confirms_existing_proofs_without_writing_them_again()
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var writes = 0;
        var witness = WithDatabases(kit, Observe(kit.RawSrc), Observe(kit.RawDst));

        (await witness.CheckpointShardsAsync(kit.Group, state.Id, [0], null, Ct)).Should().BeTrue();
        writes.Should().Be(0);

        IDatabase Observe(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string script &&
                script.Contains("local limit = tonumber", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref writes);
            }

            return InterceptingProxy.Proceed;
        });
    }

    [Theory]
    [InlineData(true, true, false)]
    [InlineData(false, false, false)]
    [InlineData(true, false, true)]
    [InlineData(false, true, true)]
    public async Task Entry_checkpoints_a_pre_move_value_even_without_per_key_tokens(bool srcScripts, bool dstScripts, bool switching)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: srcScripts, DstScripts: dstScripts));
        var state = await PrepareAsync(kit);
        if (switching)
        {
            (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Switching))).Outcome.Should().Be(TransitionOutcome.Completed);
            state = (await kit.ReadStateAsync())!;
        }

        var logical = kit.LibraryPrefix + "value";
        var src = Records(kit, RecordSide.Src, logical);
        var keys = kit.Placement.Witnesses(kit.Generations, kit.Time).Keys(kit.Group, logical, RecordSide.Src);
        await kit.RawSrc.StringSetAsync(src.Effect.Data, "latest");

        (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var entered = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.ReadAsync(kit.Group, logical, entered, Ct)).Should().Be((RedisValue)"latest");
        (await kit.RawSrc.SetLengthAsync(keys.Checkpoints.Tokens)).Should().Be(1);
        (await kit.RawSrc.SetLengthAsync(src.Effect.Tokens)).Should().Be(0);

        await kit.RawSrc.KeyDeleteAsync(keys.Checkpoints.Tokens);
        await kit.RawSrc.StringSetAsync(src.Effect.Data, "old");
        (await witness.ReadAsync(kit.Group, logical, entered, Ct)).IsNull.Should().BeTrue();
    }

    [Fact]
    public async Task The_entry_checkpoint_runs_after_both_control_commits_and_before_publication()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var previous = await PrepareAsync(kit);
        var enter = TwoServerKit.Target(previous, KeyMoveStates.Copying) with { NPop = 1 };
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var logical = kit.LibraryPrefix + "value";
        var src = witness.Keys(kit.Group, logical, RecordSide.Src).Checkpoints;
        var dst = witness.Keys(kit.Group, logical, RecordSide.Dst).Checkpoints;
        var sawCommit = false;
        kit.OnExec = step =>
        {
            if (step == "src:ctlcommit")
            {
                kit.RawSrc.KeyExists(src.Tokens).Should().BeFalse();
                kit.RawDst.KeyExists(dst.Tokens).Should().BeFalse();
                sawCommit = true;
            }
        };
        var observed = false;
        var options = new SequenceOptions(BeforeDurable: async _ =>
        {
            (await kit.RecordAsync(RecordSide.Src))[StateFields.Durable].Should().Be("1");
            (await kit.RecordAsync(RecordSide.Dst))[StateFields.Durable].Should().Be("1");
            (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
            (await kit.RawSrc.SetLengthAsync(src.Tokens)).Should().Be(1);
            (await kit.RawDst.SetLengthAsync(dst.Tokens)).Should().Be(1);
            observed = true;
            return null;
        });

        (await kit.RunAsync(previous, enter, options)).Outcome.Should().Be(TransitionOutcome.Completed);
        sawCommit.Should().BeTrue();
        observed.Should().BeTrue();
    }

    [Fact]
    public async Task Each_destination_control_slot_gets_its_own_checkpoint_witness()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await PrepareAsync(kit);
        var placement = new MovePlacement(kit.Views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: true);
        var destination = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        var witness = placement.Witnesses(kit.Generations, kit.Time);
        string[] logical = [kit.LibraryPrefix + "{first}:key", kit.LibraryPrefix + "{second}:key"];
        var slots = Array.ConvertAll(logical, key => placement.Names(RecordSide.Dst).SlotOfContractKey(key));
        slots.Distinct().Should().HaveCount(2);
        foreach (var slot in slots)
        {
            var control = placement.Names(RecordSide.Dst).Control(kit.Group, slot);
            await destination.ControlSyncAsync(control, state.ToControlRecord([]));
            await destination.ControlCommitAsync(control, state.Ep, state.Id);
        }

        (await witness.CheckpointShardsAsync(kit.Group, state.Id, slots, null, Ct)).Should().BeTrue();
        (await witness.CheckpointShardsAsync(kit.Group, state.Id, slots, null, Ct)).Should().BeTrue();
        var local = witness.Keys(kit.Group, logical[0], RecordSide.Src).Checkpoints;
        var sourceToken = (await kit.RawSrc.SetMembersAsync(local.Tokens)).Should().ContainSingle().Which;
        foreach (var data in logical)
        {
            var src = witness.Keys(kit.Group, data, RecordSide.Src).Checkpoints;
            var dst = witness.Keys(kit.Group, data, RecordSide.Dst).Checkpoints;
            HashSlot.Of((string)dst.Tokens!).Should().Be(HashSlot.Of(data));
            var token = (await kit.RawDst.SetMembersAsync(dst.Tokens)).Should().ContainSingle().Which;
            (await kit.RawDst.SetMembersAsync(dst.PeerWitnesses)).Should().Equal(sourceToken);
            (await kit.RawSrc.SetMembersAsync(src.PeerWitnesses)).Should().Equal(token);
        }
    }

    [Theory]
    [InlineData("S4", "fwd", "S5", "fwd", false)]
    [InlineData("S3", "fwd", "S5", "fwd", true)]
    [InlineData("S4", "rev", "S0", "none", true)]
    [InlineData("S3", "rev", "S0", "none", false)]
    public async Task Two_copy_exit_cannot_deliver_or_resume_before_the_staged_protocol(string prior, string direction, string target, string targetDirection, bool marker)
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        (await kit.RunAsync(state, TwoServerKit.Target(state, prior, direction) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var copied = (await kit.ReadStateAsync())!;
        kit.Reports.Clear();
        var exit = TwoServerKit.Target(copied, target, targetDirection) with { NPop = target == KeyMoveStates.Done ? 1 : 0 };
        (await kit.RunAsync(copied, exit)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Id.Should().Be(copied.Id);

        kit.Reports.Should().ContainSingle(entry => entry.Kind == "barrier_stuck");
        kit.Reports.Clear();

        var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
        (await scripts.TransitAsync(kit.StateKey, StateExpectation.Holding(copied.Ep, copied.Id, 1), exit)).Should().Be(MoveScripts.Written);
        if (marker)
        {
            (await scripts.CommitBeginAsync(kit.StateKey, exit.Id)).Should().Be(MoveScripts.Written);
        }

        (await kit.ResumeAsync(kit.Group, null, Ct)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        kit.Reports.Should().ContainSingle(entry => entry.Kind == "barrier_stuck");
    }

    [Fact]
    public async Task Reassert_cannot_publish_an_operator_named_exit_from_a_stored_two_copy_state()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await PrepareAsync(kit);
        (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var copying = (await kit.ReadStateAsync())!;
        (await kit.RunAsync(copying, TwoServerKit.Target(copying, KeyMoveStates.Copied) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var copied = (await kit.ReadStateAsync())!;
        await kit.RawDst.KeyDeleteAsync(kit.DstRecord);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        kit.Trace.Clear();
        kit.Reports.Clear();

        var result = await rk.StateRecovery.ReassertAsync(kit.Group, "confirmed", (KeyMoveStates.Done, "fwd"), ["c1"], null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Id.Should().Be(copied.Id);
        kit.Trace.Should().BeEmpty();
        kit.Reports.Should().ContainSingle(entry => entry.Kind == "barrier_stuck");
    }

    [Fact]
    public async Task Reassert_requires_evidence_before_recreating_a_closed_instance_state()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;

        var result = await rk.StateRecovery.ReassertAsync(kit.Group, "confirmed", (KeyMoveStates.Done, "fwd"), ["c1"], null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync()).Should().BeNull();
        kit.Trace.Should().BeEmpty();
        kit.Reports.Should().ContainSingle(entry => entry.Kind == "witness_exit_recovery_unproven");
    }

    [Theory]
    [InlineData("fwd", "S5", "fwd", false)]
    [InlineData("rev", "S0", "none", false)]
    [InlineData("fwd", "S5", "fwd", true)]
    [InlineData("rev", "S0", "none", true)]
    public async Task Reassert_cannot_adopt_an_exit_with_committed_controls(string direction, string target, string targetDirection, bool loseState)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var seed = await kit.SeedAsync();
        (await kit.RunAsync(seed, TwoServerKit.Target(seed, KeyMoveStates.Copied, direction) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        var adopted = (await kit.ReadStateAsync())!;
        var exit = TwoServerKit.Target(adopted, target, targetDirection);
        await CommitWithoutAdoptingAsync(kit, adopted, exit);
        if (loseState)
        {
            await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        }

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        var stillPending = await kit.ReadStateAsync();
        if (loseState)
        {
            stillPending.Should().BeNull();
        }
        else
        {
            stillPending!.Id.Should().Be(exit.Id);
            stillPending.Durable.Should().BeFalse();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task Reassert_checkpoints_an_entry_whose_controls_committed_before_adoption(bool reverse, bool loseState)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var adopted = await PrepareAsync(kit);
        if (reverse)
        {
            (await kit.RunAsync(adopted, TwoServerKit.Target(adopted, KeyMoveStates.Copying) with { NPop = 1 }))
                .Outcome.Should().Be(TransitionOutcome.Completed);
            adopted = (await kit.ReadStateAsync())!;
        }

        var entry = TwoServerKit.Target(adopted, reverse ? KeyMoveStates.Preparing : KeyMoveStates.Copying, reverse ? "rev" : "fwd") with { NPop = 1 };
        await CommitWithoutAdoptingAsync(kit, adopted, entry);
        if (loseState)
        {
            await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        }

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct);

        if (!loseState)
        {
            result.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
            (await kit.ReadStateAsync())!.Id.Should().Be(entry.Id);
            (await kit.ResumeAsync(kit.Group, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        }
        else
        {
            result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        }

        var rebuilt = (await kit.ReadStateAsync())!;
        if (loseState)
        {
            rebuilt.Id.Should().NotBe(entry.Id);
        }

        rebuilt.Durable.Should().BeTrue();
        await AssertCheckpointAsync(kit, rebuilt.Id);
    }

    [Fact]
    public async Task Checkpoint_stops_when_the_destination_fence_is_taken_after_control_commit()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var adopted = await PrepareAsync(kit);
        var entry = TwoServerKit.Target(adopted, KeyMoveStates.Copying) with { NPop = 1 };
        await CommitWithoutAdoptingAsync(kit, adopted, entry);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        kit.OnExec = step =>
        {
            if (step == "src:ctlcommit")
            {
                kit.RawDst.StringSet(lease.Fence.Key, "successor");
            }
        };
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);

        (await kit.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.LeaseLost);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        var keys = kit.Placement.Witnesses(kit.Generations, kit.Time).Keys(kit.Group, kit.LibraryPrefix + "value", RecordSide.Src);
        (await kit.RawSrc.KeyExistsAsync(keys.Checkpoints.Tokens)).Should().BeFalse();
    }

    [Fact]
    public async Task Checkpoint_checks_the_fence_again_before_dispatching_peer_witnesses()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var adopted = await PrepareAsync(kit);
        var entry = TwoServerKit.Target(adopted, KeyMoveStates.Copying) with { NPop = 1 };
        await CommitWithoutAdoptingAsync(kit, adopted, entry);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var logical = kit.LibraryPrefix + "value";
        var src = witness.Keys(kit.Group, logical, RecordSide.Src).Checkpoints;
        var dst = witness.Keys(kit.Group, logical, RecordSide.Dst).Checkpoints;

        (await witness.CheckpointShardsAsync(kit.Group, entry.Id, [0], StillHeldAsync, Ct)).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(src.Tokens)).Should().BeTrue();
        (await kit.RawDst.KeyExistsAsync(dst.Tokens)).Should().BeTrue();
        (await kit.RawSrc.KeyExistsAsync(src.PeerWitnesses)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(dst.PeerWitnesses)).Should().BeFalse();

        async Task<bool> StillHeldAsync() => !await kit.RawDst.KeyExistsAsync(dst.Tokens);
    }

    [Fact]
    public async Task Exit_gate_checks_the_stored_state_when_the_target_predecessor_does_not_name_a_two_copy_state()
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var adopted = (await kit.ReadStateAsync())!;
        var exit = TwoServerKit.Target(adopted, KeyMoveStates.Done) with { Prev = "S5:fwd:1:1:prior" };
        kit.Trace.Clear();
        kit.Reports.Clear();

        (await kit.RunAsync(adopted, exit)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Id.Should().Be(adopted.Id);
        kit.Trace.Should().BeEmpty();
        kit.Reports.Should().ContainSingle(entry => entry.Kind == "barrier_stuck");
    }

    [Fact]
    public async Task Reconciliation_of_an_already_durable_entry_does_not_reissue_its_checkpoint()
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var adopted = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var src = witness.Keys(kit.Group, kit.LibraryPrefix + "value", RecordSide.Src).Checkpoints;
        var dst = witness.Keys(kit.Group, kit.LibraryPrefix + "value", RecordSide.Dst).Checkpoints;
        await kit.RawDst.HashSetAsync(kit.StateKey, InstanceWitness.EntryCheckpoint, adopted.Id);
        await kit.RawSrc.KeyDeleteAsync([kit.SrcRecord, src.Tokens, src.PeerWitnesses]);
        await kit.RawDst.KeyDeleteAsync([dst.Tokens, dst.PeerWitnesses]);

        (await kit.ResumeAsync(kit.Group, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(adopted.Id);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
        (await kit.RawSrc.KeyExistsAsync(src.Tokens)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(dst.Tokens)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_checkpoint_never_writes_to_another_groups_control_hash(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var adopted = await PrepareAsync(kit);
        var src = kit.Placement.Names(RecordSide.Src).Control(kit.Group + ":checkpoints", 0);
        var dst = kit.Placement.Names(RecordSide.Dst).Control(kit.Group + ":checkpoints", 0);
        await kit.RawSrc.HashSetAsync(src, StateFields.Id, "other");
        await kit.RawDst.HashSetAsync(dst, StateFields.Id, "other");

        (await kit.RunAsync(adopted, TwoServerKit.Target(adopted, KeyMoveStates.Copying) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.RawSrc.HashGetAsync(src, StateFields.Id)).Should().Be((RedisValue)"other");
        (await kit.RawDst.HashGetAsync(dst, StateFields.Id)).Should().Be((RedisValue)"other");
        await AssertCheckpointAsync(kit, (await kit.ReadStateAsync())!.Id);
    }

    private static async Task AssertCheckpointAsync(TwoServerKit kit, string id)
    {
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var logical = kit.LibraryPrefix + "checkpoint";
        var src = witness.Keys(kit.Group, logical, RecordSide.Src).Checkpoints;
        var dst = witness.Keys(kit.Group, logical, RecordSide.Dst).Checkpoints;
        var atSource = await kit.RawSrc.SetMembersAsync(src.Tokens);
        var atDestination = await kit.RawDst.SetMembersAsync(dst.Tokens);
        atSource.Should().ContainSingle(token => token.ToString().StartsWith(id + "/", StringComparison.Ordinal));
        atDestination.Should().ContainSingle(token => token.ToString().StartsWith(id + "/", StringComparison.Ordinal));
        (await kit.RawDst.SetMembersAsync(dst.PeerWitnesses)).Should().BeEquivalentTo(atSource);
        (await kit.RawSrc.SetMembersAsync(src.PeerWitnesses)).Should().BeEquivalentTo(atDestination);
    }

    private static async Task CommitWithoutAdoptingAsync(TwoServerKit kit, StateRecord adopted, StateTarget target)
    {
        var destination = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        var source = kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src");
        (await destination.TransitAsync(kit.StateKey, StateExpectation.Holding(adopted.Ep, adopted.Id, 1), target)).Should().Be(MoveScripts.Written);
        (await destination.CommitBeginAsync(kit.StateKey, target.Id)).Should().Be(MoveScripts.Written);
        var pending = (await kit.ReadStateAsync())!;
        var record = pending.ToControlRecord([]);
        (await destination.ControlSyncAsync(kit.DstRecord, record)).Should().Be(MoveScripts.Written);
        (await source.ControlSyncAsync(kit.SrcRecord, record)).Should().Be(MoveScripts.Written);
        (await destination.ControlCommitAsync(kit.DstRecord, target.Ep, target.Id)).Should().Be(MoveScripts.Written);
        (await source.ControlCommitAsync(kit.SrcRecord, target.Ep, target.Id)).Should().Be(MoveScripts.Written);
        pending.Durable.Should().BeFalse();
    }

    private static async Task<StateRecord> PrepareAsync(TwoServerKit kit)
    {
        var seed = await kit.SeedAsync();
        (await kit.RunAsync(seed, TwoServerKit.Target(seed))).Outcome.Should().Be(TransitionOutcome.Completed);
        return (await kit.ReadStateAsync())!;
    }

    private static async Task<StateRecord> EnterCopyingAsync(TwoServerKit kit)
    {
        var state = await PrepareAsync(kit);
        (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        return (await kit.ReadStateAsync())!;
    }

    private async Task<TwoServerKit> OpenCheckpointedAsync(bool scripts)
    {
        var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        try
        {
            await EnterCopyingAsync(kit);
            return kit;
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }
}
