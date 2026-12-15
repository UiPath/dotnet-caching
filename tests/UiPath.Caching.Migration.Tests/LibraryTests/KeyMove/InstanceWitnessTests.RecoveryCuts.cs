using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Reassert_does_not_install_on_a_source_generation_that_changed_at_dispatch(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await PrepareAsync(kit);
        var admitted = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        var promoted = false;
        kit.BeforeExecAsync = step =>
        {
            if (step == "src:ctlsync" && !promoted)
            {
                promoted = true;
                kit.Generations.Change(RecordSide.Src);
            }

            return Task.CompletedTask;
        };

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirm", (KeyMoveStates.Preparing, "fwd"), null, null, Ct);

        promoted.Should().BeTrue();
        (await kit.RawSrc.HashGetAllAsync(kit.SrcRecord)).Should().BeEquivalentTo(admitted);
        result.Transition!.Outcome.Should().Be(TransitionOutcome.StateChanged);
        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        pending.Field(StateFields.CommitBegun).Should().NotBe(pending.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Reassert_resumes_after_installing_controls_before_commit_begin(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var prepared = await PrepareAsync(kit);
        (await kit.RunAsync(prepared, TwoServerKit.Target(prepared, KeyMoveStates.Copying) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawDst.KeyDeleteAsync(kit.DstRecord);
        var stop = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)));

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirm", (KeyMoveStates.Copying, "fwd"), ["c1"], null, Ct, stop);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;
        pending.Field(StateFields.CommitBegun).Should().NotBe(pending.Id);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Id].Should().Be(pending.Id);
        (await kit.RecordAsync(RecordSide.Dst))[StateFields.Id].Should().Be(pending.Id);
        (await kit.ResumeAsync(kit.Group, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == pending.Id && state.Durable);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Resuming_a_partial_install_checks_the_untouched_source_against_its_admission(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await PrepareAsync(kit);
        var original = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var stopped = false;
        kit.BeforeExecAsync = step =>
        {
            stopped |= step == "dst:ctlsync";
            return Task.CompletedTask;
        };
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => !stopped && lease.HoldsLease);

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirm", (KeyMoveStates.Preparing, "fwd"), null, null, Ct, options);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        var pending = (await kit.ReadStateAsync())!;
        (await kit.RecordAsync(RecordSide.Dst))[StateFields.Id].Should().Be(pending.Id);
        (await kit.RawSrc.HashGetAllAsync(kit.SrcRecord)).Should().BeEquivalentTo(original);
        kit.BeforeExecAsync = null;
        stopped = false;
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, InstanceWitness.RepairIdentity, "unexpected-marker");
        (await kit.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await kit.RawSrc.HashGetAsync(kit.SrcRecord, InstanceWitness.RepairIdentity)).Should().Be((RedisValue)"unexpected-marker");
        await kit.RawSrc.HashDeleteAsync(kit.SrcRecord, InstanceWitness.RepairIdentity);

        (await kit.ResumeAsync(kit.Group, options, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == pending.Id && state.Durable);
    }

    [Theory]
    [InlineData(true, true, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, true)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, false, true)]
    [InlineData(false, false, true)]
    [InlineData(true, false, false, true)]
    [InlineData(false, false, false, true)]
    public async Task Reassert_resumes_after_commit_begin_only_across_an_admitted_predecessor(bool scripts, bool source, bool withMarker, bool dstPrefixed = false)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts, DstPrefixed: dstPrefixed));
        var kit = recovery.Kit;
        var prepared = await PrepareAsync(kit);
        (await kit.RunAsync(prepared, TwoServerKit.Target(prepared, KeyMoveStates.Copying) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var database = source ? kit.RawSrc : kit.RawDst;
        var control = source ? kit.SrcRecord : kit.DstRecord;
        var predecessor = await database.HashGetAllAsync(control);
        var (stop, unpause) = await PauseAfterCommitBeginAsync(kit, async () =>
        {
            kit.Generations.Change(side);
            await database.KeyDeleteAsync(control);
            await database.HashSetAsync(control, predecessor);
            if (withMarker)
            {
                await database.HashSetAsync(control, InstanceWitness.RepairIdentity, "unadmitted-repair");
            }
        });

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirm", (KeyMoveStates.Copying, "fwd"), ["c1"], null, Ct, stop);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        var pending = (await kit.ReadStateAsync())!;
        pending.Field(StateFields.CommitBegun).Should().Be(pending.Id);
        unpause();
        if (withMarker)
        {
            (await kit.ResumeAsync(kit.Group, stop, Ct)).Outcome.Should().NotBe(TransitionOutcome.Completed);
            (await database.HashGetAsync(control, InstanceWitness.RepairIdentity)).Should().Be((RedisValue)"unadmitted-repair");
            (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
            return;
        }

        (await kit.ResumeAsync(kit.Group, stop, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == pending.Id && state.Durable);
        await AssertCheckpointAsync(kit, pending.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Reassert_without_an_entry_checkpoint_resumes_across_the_admitted_source_predecessor(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var prepared = await PrepareAsync(kit);
        var predecessor = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        var (stop, unpause) = await PauseAfterCommitBeginAsync(kit, async () =>
        {
            kit.Generations.Change(RecordSide.Src);
            await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
            await kit.RawSrc.HashSetAsync(kit.SrcRecord, predecessor);
        });

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirm", (prepared.State, prepared.Direction), ["c1"], null, Ct, stop);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        var pending = (await kit.ReadStateAsync())!;
        pending.Field(StateFields.CommitBegun).Should().Be(pending.Id);
        InstanceWitness.NeedsCheckpoint(pending).Should().BeFalse("a single-copy stage takes no entry checkpoint");
        unpause();
        (await kit.ResumeAsync(kit.Group, stop, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == pending.Id && state.Durable);
    }

    [Fact]
    public void Destination_admission_proofs_bind_the_control_to_its_slot()
    {
        var predecessor = new RecoveryControlIdentity(true, "5", "predecessor", "1", null, null, null);

        RecoveryAdmission.DestinationProof(12, predecessor).Should().NotBe(RecoveryAdmission.DestinationProof(13, predecessor));
    }

    [Fact]
    public void Destination_admission_round_trips_multiple_slots_and_rejects_an_oversized_field()
    {
        var predecessor = new RecoveryControlIdentity(true, "5", "predecessor", "1", null, null, null);
        var generations = new GenerationPair(new("src", "src-repl"), new("dst", "dst-repl"));
        var admission = new RecoveryAdmission(
            generations,
            [],
            new() { [2] = predecessor, [42] = predecessor, [16383] = predecessor },
            new Dictionary<(RecordSide Side, int Slot), ServerGeneration>());
        var recovering = new StateTarget(KeyMoveStates.Copying, "fwd", 1, 6, "target", "S3:fwd:1:5:predecessor", 0, Recovery: true);

        var field = admission.Apply(recovering).Set!.Single(pair => pair.Field == StateFields.RecoveryDestinationAdmission).Value;
        var proofs = RecoveryAdmission.ReadDestinationProofs(field);

        proofs.Should().BeEquivalentTo([.. admission.Dst.Keys.Select(slot => RecoveryAdmission.DestinationProof(slot, predecessor))]);
        proofs.Should().NotContain(RecoveryAdmission.DestinationProof(41, predecessor));
        field.Length.Should().BeLessThan(3 * 64);
        RecoveryAdmission.ReadDestinationProofs("b:" + new string('A', 700_000)).Should().BeEmpty();
    }

    [Theory]
    [InlineData("current")]
    [InlineData("identity")]
    [InlineData("generation")]
    public async Task A_copying_checkpoint_rechecks_an_expired_gate_against_the_verified_identity(string approvalKind)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await PrepareAsync(kit);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var options = kit.WithGateRecovery(new SequenceOptions(BeforeDurable: _ =>
        {
            kit.Time.Advance(TimeSpan.FromMinutes(2));
            return Task.FromResult<TransitionResult?>(null);
        }));
        var checks = new List<string>();
        var original = options.RecheckInstanceGate!;
        var result = await kit.RunAsync(prior, target, options with { RecheckInstanceGate = RecheckAsync });

        result.Outcome.Should().Be(approvalKind == "current" ? TransitionOutcome.Completed : TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Durable.Should().Be(approvalKind == "current");
        checks.Should().Equal(target.Id);
        await AssertCheckpointAsync(kit, target.Id);

        async Task<InstanceGateDecision> RecheckAsync(string group, StateRecord pending, CancellationToken cancellationToken)
        {
            checks.Add(pending.Id);
            var fresh = await original(group, pending, cancellationToken);
            var approval = fresh.Approval ?? throw new InvalidOperationException("The fixture could not read its current generations.");
            return approvalKind switch
            {
                "identity" => fresh with { Approval = approval with { Id = "another-entry" } },
                "generation" => fresh with { Approval = approval with { Generations = approval.Generations with { Dst = new("another-primary", "another-replication") } } },
                _ => fresh,
            };
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_copying_checkpoint_refreshes_a_gate_that_expires_between_the_final_checks_and_the_write(bool claimGuard)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await PrepareAsync(kit);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var advanced = false;
        Func<ConnectionProof?, CancellationToken, Task<TransitionResult?>>? guard = claimGuard ? static (_, _) => Task.FromResult<TransitionResult?>(null) : null;
        var options = kit.WithGateRecovery(new SequenceOptions(AfterMarker: guard, BeforeDurable: _ =>
        {
            if (!advanced)
            {
                advanced = true;
                kit.Time.Advance(TimeSpan.FromSeconds(59));
            }

            return Task.FromResult<TransitionResult?>(null);
        }));
        var checks = new List<string>();
        var original = options.RecheckInstanceGate!;
        var result = await kit.RunAsync(prior, target, options with { RecheckInstanceGate = RecheckAsync });

        result.Outcome.Should().Be(TransitionOutcome.Completed, result.Detail ?? string.Empty);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == target.Id && state.Durable);
        checks.Should().Equal(target.Id);

        Task<InstanceGateDecision> RecheckAsync(string group, StateRecord pending, CancellationToken cancellationToken)
        {
            checks.Add(pending.Id);
            return original(group, pending, cancellationToken);
        }
    }

    [Fact]
    public async Task Checkpoint_verification_limits_source_index_callbacks_to_the_requested_destination_slots()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await PrepareAsync(kit);
        var placement = new MovePlacement(kit.Views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: true);
        var names = placement.Names(RecordSide.Dst);
        var commands = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        var selected = names.SlotOfContractKey(kit.LibraryPrefix + "{selected}:key");
        var logical = kit.LibraryPrefix + "{excluded}:key";
        var excluded = names.SlotOfContractKey(logical);
        selected.Should().NotBe(excluded);
        foreach (var slot in new[] { selected, excluded })
        {
            var control = names.Control(kit.Group, slot);
            await commands.ControlSyncAsync(control, state.ToControlRecord([]));
            await commands.ControlCommitAsync(control, state.Ep, state.Id);
        }

        var witness = placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        await kit.RawDst.KeyDeleteAsync(names.WitnessIndex(kit.Group, excluded));
        await kit.RawSrc.KeyDeleteAsync(witness.Keys(kit.Group, logical, RecordSide.Src).Key.Effect.Tokens);

        (await witness.CheckpointShardsAsync(kit.Group, state.Id, [selected], null, Ct)).Should().BeTrue();
        (await witness.CheckpointShardsAsync(kit.Group, state.Id, [excluded], null, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_new_identity_cannot_replace_the_pending_gate_for_copying_entry()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await PrepareAsync(kit);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var stop = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.CommitIncomplete)));
        (await kit.RunAsync(prior, target, stop)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        var pending = (await kit.ReadStateAsync())!;
        pending.Field(StateFields.GatedTransit).Should().Be(pending.Id);
        var replacement = ControlUpkeep.SameState(pending, null, kit.Time);
        kit.Trace.Clear();

        var result = await kit.Sequence.RunAsync(kit.Group, StateExpectation.Holding(pending.Ep, pending.Id, 0), replacement, null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        kit.Trace.Should().BeEmpty();
        (await kit.ReadStateAsync())!.Id.Should().Be(pending.Id);
        (await kit.ResumeAsync(kit.Group, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        await AssertCheckpointAsync(kit, pending.Id);
    }

    [Fact]
    public async Task Copying_entry_refuses_a_multislot_source_before_any_transition_write()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await PrepareAsync(kit);
        var placement = new MovePlacement(kit.Views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: false, srcCluster: true);
        var names = placement.Names(RecordSide.Src);
        var first = names.ControlFor(kit.Group, "{one}:key");
        var second = names.ControlFor(kit.Group, "{two}:key");
        var source = await kit.RawSrc.HashGetAllAsync(kit.SrcRecord);
        var destination = await kit.RawDst.HashGetAllAsync(kit.DstRecord);
        await kit.RawSrc.HashSetAsync(first, source);
        await kit.RawSrc.HashSetAsync(second, source);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var sequence = new InstanceTransitionSequence(placement, kit.Conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, kit.Options, kit.Time);
        // Bound the old failure to TRANSIT. The held lease is lost only if the wrong write is sent.
        var dispatched = false;
        kit.Trace.Clear();
        kit.OnExec = step => dispatched |= step == "dst:transit";
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease && !dispatched);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };

        var result = await sequence.RunAsync(kit.Group, StateExpectation.Holding(prior.Ep, prior.Id, 1), target, options, Ct);

        kit.Trace.Should().BeEmpty();
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == prior.Id && state.Durable);
        (await kit.RawSrc.HashGetAllAsync(first)).Should().BeEquivalentTo(source);
        (await kit.RawSrc.HashGetAllAsync(second)).Should().BeEquivalentTo(source);
        (await kit.RawDst.HashGetAllAsync(kit.DstRecord)).Should().BeEquivalentTo(destination);
        result.Detail.Should().Contain("single Src control slot");
    }
    private static async Task<(SequenceOptions Options, Action Unpause)> PauseAfterCommitBeginAsync(TwoServerKit kit, Func<Task> promote)
    {
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var paused = false;
        kit.AfterCommitBeginAsync = async () =>
        {
            await promote();
            paused = true;
        };
        return (new SequenceOptions(Fence: lease.Fence, HoldsLease: () => !paused && lease.HoldsLease), Unpause);

        void Unpause()
        {
            kit.AfterCommitBeginAsync = null;
            paused = false;
        }
    }
}
