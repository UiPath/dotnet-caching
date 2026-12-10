using System.Globalization;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    private const long FencedThroughEpoch = 8_000_000_000_000_000;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Bootstrap_cannot_publish_across_a_destination_promotion_that_restores_a_pending_control(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var promoted = false;
        kit.BeforeExecAsync = async step =>
        {
            if (step == "dst:durable" && !promoted)
            {
                var pending = (await kit.ReadStateAsync())!;
                pending.Durable.Should().BeFalse();
                pending.Field(StateFields.CommitBegun).Should().Be(pending.Id);
                (await kit.RecordAsync(RecordSide.Dst))[StateFields.Durable].Should().Be("1");
                (await ReadEnrollmentAsync(kit, RecordSide.Dst)).ToString().Should().StartWith($"used:{pending.Id}:");
                promoted = true;
                kit.Generations.Change(RecordSide.Dst);
                await kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Durable, "0");
            }
        };

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        promoted.Should().BeTrue();
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        (await kit.RecordAsync(RecordSide.Dst))[StateFields.Durable].Should().Be("0");
        result.Code.Should().Be(MoveScripts.StateNotInitial);
    }

    [Fact]
    public async Task Bootstrap_watch_publication_refuses_a_destination_control_that_is_uncommitted_before_the_watch()
    {
        // Without a promotion the generation still matches, so only the control check refuses.
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: false, DstScripts: false));
        var kit = recovery.Kit;
        var reset = false;
        kit.BeforeExecAsync = async step =>
        {
            if (step == "dst:watch" && !reset)
            {
                reset = true;
                await kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Durable, "0");
            }
        };

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        reset.Should().BeTrue();
        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_bound_publication_accepts_its_primary_among_several_destination_masters(bool listed)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var server = kit.DstMux.GetServer(kit.DstMux.GetEndPoints()[0]);
        var actual = RedisGenerationInfo.Parse(await RedisGenerationInfo.ReadAsync(server, Ct))!.Value;
        var id = MoveScripts.NewNonce();
        HashEntry[] pending =
        [
            new(StateFields.Id, id), new(StateFields.Ep, 5), new(StateFields.State, KeyMoveStates.Off), new(StateFields.Direction, "none"),
            new(StateFields.NPop, 0), new(StateFields.Durable, "0"), new(StateFields.CommitBegun, id), new(StateFields.FreshInstance, id),
        ];
        HashEntry[] control =
        [
            new(StateFields.Id, id), new(StateFields.Ep, 5), new(StateFields.Durable, "1"), new(StateFields.State, KeyMoveStates.Off),
            new(StateFields.Direction, "none"), new(StateFields.RecordNPop, 0),
        ];
        await kit.RawDst.HashSetAsync(kit.StateKey, pending);
        await kit.RawDst.HashSetAsync(kit.DstRecord, control);
        var generation = listed
            ? new ServerGeneration("other-run," + actual.RunId, "other-replication," + actual.ReplicationId)
            : new ServerGeneration("other-run,another-run", "other-replication,another-replication");
        var op = MoveScripts.BoundDurableOp(new BoundPublication(kit.StateKey, kit.DstRecord, null, 5, id, generation));

        var transaction = kit.RawDst.CreateTransaction();
        var reply = op.Script(transaction);
        (await transaction.ExecuteAsync()).Should().BeTrue();

        ((long)await reply).Should().Be(listed ? MoveScripts.Written : MoveScripts.DurableOwnerChanged);
        (await kit.ReadStateAsync())!.Durable.Should().Be(listed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_first_enable_cut_at_its_commit_marker_is_finished_by_the_next_send(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        if (!scripts)
        {
            kit.AfterCommitBeginAsync = () => Task.CompletedTask;
        }

        var cut = new TwoServerKit.Cut(RecordSide.Dst, scripts ? "CMT" : "cmt", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        cut.Fired.Should().BePositive();
        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        pending.Field(StateFields.CommitBegun).Should().BeEmpty();
        (await kit.RawDst.HashGetAsync(kit.DstRecord, StateFields.Id)).Should().Be((RedisValue)pending.Id, "the control sync ran before the cut");
        kit.Cuts.Clear();

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().Be(MoveScripts.StateCreated);
        result.Id.Should().Be(pending.Id);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task Bootstrap_resumes_its_identity_after_a_promotion_past_commit_begin(bool scripts, bool source)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var (_, leaseKey) = kit.Placement.Lead(kit.Group);
        var promoted = false;
        kit.AfterCommitBeginAsync = async () =>
        {
            promoted = true;
            kit.Generations.Change(source ? RecordSide.Src : RecordSide.Dst);
            await kit.RawDst.StringSetAsync(leaseKey, "successor");
        };

        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.LeaseNotHeld, "the successor holds the lease");
        promoted.Should().BeTrue();
        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        pending.Field(StateFields.CommitBegun).Should().Be(pending.Id);
        kit.AfterCommitBeginAsync = null;
        await kit.RawDst.KeyDeleteAsync(leaseKey);

        var result = await recovery.Store.InitAsync(kit.Group, ["c1"], Ct);

        result.Code.Should().Be(MoveScripts.StateCreated);
        result.Id.Should().Be(pending.Id);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Durable].Should().Be("1");
        (await kit.RecordAsync(RecordSide.Dst))[StateFields.Durable].Should().Be("1");
    }

    [Theory]
    [InlineData(true, "intact")]
    [InlineData(false, "intact")]
    [InlineData(true, "fresh-spend")]
    [InlineData(false, "fresh-spend")]
    [InlineData(true, "foreign-control")]
    [InlineData(false, "foreign-control")]
    [InlineData(true, "other-id")]
    [InlineData(false, "other-id")]
    [InlineData(true, "other-cache-set")]
    [InlineData(false, "other-cache-set")]
    [InlineData(true, "absent")]
    [InlineData(false, "absent")]
    [InlineData(true, "dst-fresh")]
    [InlineData(false, "dst-fresh")]
    public async Task Bootstrap_readmits_its_pending_identity_after_promotion_only_with_exact_evidence(bool scripts, string evidence)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var promoted = false;
        kit.BeforeExecAsync = async step =>
        {
            if (step == "src:ctlsync" && !promoted)
            {
                (await ReadEnrollmentAsync(kit, RecordSide.Src)).ToString().Should().StartWith("used:");
                (await ReadEnrollmentAsync(kit, RecordSide.Dst)).ToString().Should().StartWith("used:");
                (await kit.RecordAsync(RecordSide.Src)).Should().BeEmpty();
                promoted = true;
                kit.Generations.Change(RecordSide.Src);
            }
        };

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        promoted.Should().BeTrue();
        (await kit.RecordAsync(RecordSide.Src)).Should().BeEmpty();
        result.Code.Should().Be(MoveScripts.StateNotInitial);
        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        pending.Field(StateFields.CommitBegun).Should().NotBe(pending.Id);
        kit.Trace.Should().NotContain("dst:durable");
        pending.Field(StateFields.BootstrapGenerations).Should().NotBeEmpty();
        kit.Trace.Clear();
        await PlantReadmissionEvidenceAsync(kit, pending, evidence);
        var sourceEnrollment = await ReadEnrollmentAsync(kit, RecordSide.Src);
        var destinationEnrollment = await ReadEnrollmentAsync(kit, RecordSide.Dst);

        var resumed = await recovery.Store.InitAsync(kit.Group, ["c1"], Ct);

        if (evidence is not ("intact" or "fresh-spend" or "dst-fresh"))
        {
            resumed.Code.Should().Be(MoveScripts.StateNotInitial);
            (await kit.RecordAsync(RecordSide.Src)).Should().BeEmpty();
            (await kit.ReadStateAsync())!.Field(StateFields.BootstrapGenerations).Should().Be(pending.Field(StateFields.BootstrapGenerations));
            (await ReadEnrollmentAsync(kit, RecordSide.Src)).Should().Be(sourceEnrollment);
            (await ReadEnrollmentAsync(kit, RecordSide.Dst)).Should().Be(destinationEnrollment);
            return;
        }

        resumed.Code.Should().Be(MoveScripts.StateCreated);
        resumed.Id.Should().Be(pending.Id);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == pending.Id && state.Durable);
        (await kit.RecordAsync(RecordSide.Src))[StateFields.Durable].Should().Be("1");
        (await kit.RecordAsync(RecordSide.Dst))[StateFields.Durable].Should().Be("1");
    }

    [Fact]
    public async Task Bootstrap_readmission_finishes_the_same_enrollment_spend_after_a_source_promotion_before_it()
    {
        // The cut matches the enrollment script, so the scripted path is the one under test.
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var cut = new TwoServerKit.Cut(RecordSide.Src, "ENROLLMENT", TwoServerKit.CutMode.Down, skip: 1);
        kit.Cuts.Add(cut);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        cut.Fired.Should().BePositive();
        kit.Cuts.Clear();
        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).ToString().Should().Be($"used:{pending.Id}:{pending.CacheSet}");
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).ToString().Should().Be($"fresh:{pending.Id}:{pending.CacheSet}");
        kit.Generations.Change(RecordSide.Src);
        await kit.RawSrc.HashDeleteAsync(EnrollmentKey(kit, RecordSide.Src), "bootstrap");

        var resumed = await recovery.Store.InitAsync(kit.Group, ["c1"], Ct);

        resumed.Code.Should().Be(MoveScripts.StateCreated);
        resumed.Id.Should().Be(pending.Id);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == pending.Id && state.Durable);
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).ToString().Should().Be($"used:{pending.Id}:{pending.CacheSet}");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task Enrollment_requires_each_eligible_replica_to_hold_the_write(bool scripts, bool lagging)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts, ExpectedReplicas: 2));
        var kit = recovery.Kit;
        kit.WaitAcknowledgments = (_, requested) => requested;
        kit.ReplicaRole = side => side == RecordSide.Dst ? FakeRoles.Master(100, (6380, 100), (6381, 100)) : SourceRole();

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).ToString().Should().StartWith("fresh:");
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).ToString().Should().StartWith("fresh:");
        if (!lagging)
        {
            var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
            (await lease.TryHoldAsync()).Should().BeTrue();
            var resumed = await kit.Sequence.ResumeAsync(kit.Group, new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease), Ct);
            resumed.Detail.Should().Contain("Src pending bootstrap promotion roster");
        }

        Role SourceRole() => lagging ? FakeRoles.Master(100, (6380, 100), (6381, 99)) : FakeRoles.Master(100, (6380, 100), (6382, 100));
    }

    [Fact]
    public async Task Enrollment_can_confirm_different_promotion_rosters_on_each_instance_without_a_global_count()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcEnrollmentReplicas: 1, DstEnrollmentReplicas: 2));
        var kit = recovery.Kit;
        kit.WaitAcknowledgments = (_, requested) => requested;
        kit.ReplicaRole = side => FakeRoles.Master(side == RecordSide.Src ? 1 : 2);

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        result.Code.Should().Be(MoveScripts.StateCreated);
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).ToString().Should().StartWith($"used:{result.Id}:");
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).ToString().Should().StartWith($"used:{result.Id}:");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Bootstrap_confirms_on_a_destination_primary_promoted_from_its_registered_nodes(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(
            fixture, new(SrcScripts: scripts, DstScripts: scripts, SrcEnrollmentReplicas: 1, DstEnrollmentReplicas: 1, DstPrimaryRegistered: true));
        var kit = recovery.Kit;
        kit.WaitAcknowledgments = (_, requested) => requested;
        var committed = false;

        // ROLE on the promoted primary lists only the other node, with new offsets from the commit marker on.
        kit.ReplicaRole = side =>
        {
            if (side != RecordSide.Dst || !kit.RawDst.HashExists(kit.StateKey, StateFields.CommitBegun))
            {
                return FakeRoles.Master(100, (6380, 100));
            }

            committed = true;
            return FakeRoles.Master(200, (6380, 200));
        };
        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        committed.Should().BeTrue("a confirmation ran after the commit marker");
        result.Code.Should().Be(MoveScripts.StateCreated);
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).ToString().Should().StartWith($"used:{result.Id}:");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Ordinary_init_refuses_after_total_loss_of_an_active_group(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await LoseActiveGroupAsync(kit);

        var result = await recovery.Store.InitAsync(kit.Group, ["c1"], Ct);

        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync()).Should().BeNull();
        (await kit.RecordAsync(RecordSide.Src)).Should().BeEmpty();
        (await kit.RecordAsync(RecordSide.Dst)).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Force_initialize_after_total_loss_records_the_operator_reason_and_time(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        await LoseActiveGroupAsync(kit);
        kit.Time.Advance(TimeSpan.FromMinutes(2));
        var commands = Commands(recovery);
        const string reason = "The backup was lost. The owners approved a cold refill.";

        kit.ForceInitEpochFloor = FencedThroughEpoch;
        var result = await commands.ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", reason, Ct);

        result.Code.Should().Be(MoveScripts.StateCreated);
        var state = (await kit.ReadStateAsync())!;
        state.State.Should().Be(KeyMoveStates.Off);
        state.Durable.Should().BeTrue();
        state.Id.Should().Be(result.Id);
        state.Ep.Should().Be(FencedThroughEpoch + 1);
        state.Field(StateFields.ForceInitIdentity).Should().Be(state.Id);
        state.Field(StateFields.ForceInitOperator).Should().Be("on-call");
        state.Field(StateFields.ForceInitReason).Should().Be(reason);
        state.Field(StateFields.ForceInitAt).Should().Be(kit.Time.GetUtcNow().ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture));
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var control = await kit.RecordAsync(side);
            control[StateFields.Id].Should().Be(state.Id);
            control[StateFields.Durable].Should().Be("1");
        }

        kit.Reports.Should().ContainSingle(entry => entry.Kind == ApprovalKinds.ForceInit && entry.Detail.Contains(state.Id, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Force_initialize_refuses_total_loss_without_a_surviving_epoch_floor()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await LoseActiveGroupAsync(kit);

        var result = await Commands(recovery).ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "reason", Ct);

        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync()).Should().BeNull();
        kit.Reports.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true, StateFields.Ep)]
    [InlineData(false, StateFields.Ep)]
    [InlineData(true, InstanceWitness.RepairIdentity)]
    [InlineData(false, InstanceWitness.RepairIdentity)]
    [InlineData(true, InstanceWitness.QuarantineIdentity)]
    [InlineData(false, InstanceWitness.QuarantineIdentity)]
    public async Task Force_initialize_refuses_any_surviving_control_or_marker(bool source, string field)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var database = source ? kit.RawSrc : kit.RawDst;
        var control = source ? kit.SrcRecord : kit.DstRecord;
        await database.HashSetAsync(control, field, "4");

        kit.ForceInitEpochFloor = FencedThroughEpoch;
        var result = await Commands(recovery).ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "reason", Ct);

        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync()).Should().BeNull();
        (await database.HashGetAsync(control, field)).Should().Be((RedisValue)"4");
        kit.Reports.Should().NotContain(entry => entry.Kind == ApprovalKinds.ForceInit);
        kit.Reports.Should().Contain(entry => entry.Kind == InstanceTransitionSequence.ForceInitRefusedAlert && entry.Detail == $"{kit.Group}: record_survives");
    }

    [Fact]
    public async Task Force_initialize_refuses_a_surviving_quarantine_state_marker()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await kit.RawDst.HashSetAsync(kit.StateKey, InstanceWitness.QuarantineIdentity, "q");

        kit.ForceInitEpochFloor = FencedThroughEpoch;
        var result = await Commands(recovery).ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "reason", Ct);

        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.RawDst.HashGetAsync(kit.StateKey, InstanceWitness.QuarantineIdentity)).Should().Be((RedisValue)"q");
        (await kit.RecordAsync(RecordSide.Src)).Should().BeEmpty();
        (await kit.RecordAsync(RecordSide.Dst)).Should().BeEmpty();
    }

    [Fact]
    public async Task Force_initialize_cannot_publish_if_a_marker_reappears_after_its_preflight()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        kit.BeforeExecAsync = step => step == "dst:transit"
            ? kit.RawSrc.HashSetAsync(kit.SrcRecord, InstanceWitness.RepairIdentity, "survives")
            : Task.CompletedTask;

        kit.ForceInitEpochFloor = FencedThroughEpoch;
        var result = await Commands(recovery).ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "reason", Ct);

        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        (await kit.RawSrc.HashGetAsync(kit.SrcRecord, InstanceWitness.RepairIdentity)).Should().Be((RedisValue)"survives");
        kit.Reports.Should().NotContain(entry => entry.Kind == ApprovalKinds.ForceInit, "a force init is reported only once its state is written");
    }

    [Theory]
    [InlineData("generation", "generation_unreadable")]
    [InlineData("control-read", "redis_unavailable")]
    public async Task Force_initialize_names_why_its_admission_failed(string fault, string reason)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await LoseActiveGroupAsync(kit);
        kit.ForceInitEpochFloor = FencedThroughEpoch;
        if (fault == "generation")
        {
            kit.Generations.Unknown(RecordSide.Src, true);
        }
        else
        {
            kit.BeforeHashGetAllOf = (side, key) =>
            {
                if (side == RecordSide.Src && key == kit.SrcRecord)
                {
                    throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the source is down");
                }
            };
        }

        var result = await Commands(recovery).ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "reason", Ct);

        result.Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync()).Should().BeNull();
        kit.Reports.Should().Contain(entry => entry.Kind == InstanceTransitionSequence.ForceInitRefusedAlert && entry.Detail == $"{kit.Group}: {reason}");
    }

    [Fact]
    public async Task Force_initialize_reads_its_floor_once_so_a_floor_raised_during_the_run_does_not_strand_it()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await LoseActiveGroupAsync(kit);
        kit.ForceInitEpochFloor = FencedThroughEpoch;
        kit.BeforeExecAsync = step =>
        {
            if (step == "dst:transit")
            {
                kit.ForceInitEpochFloor = FencedThroughEpoch + 10;
            }

            return Task.CompletedTask;
        };

        var result = await Commands(recovery).ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "reason", Ct);

        result.Code.Should().Be(MoveScripts.StateCreated, "the enrollment spend checks the floor the command read at its start");
        (await kit.ReadStateAsync())!.Ep.Should().Be(FencedThroughEpoch + 1);
    }

    [Theory]
    [InlineData("same", true)]
    [InlineData("other-reason", false)]
    [InlineData("raised-floor", false)]
    public async Task A_force_init_resent_with_the_same_texts_finishes_its_pending_off(string resend, bool finishes)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        await LoseActiveGroupAsync(kit);
        kit.ForceInitEpochFloor = FencedThroughEpoch;
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "ENROLLMENT", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(cut);
        var commands = Commands(recovery);
        (await commands.ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "reason", Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        cut.Fired.Should().BePositive();
        var pending = (await kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        kit.Reports.Should().NotContain(entry => entry.Kind == ApprovalKinds.ForceInit, "nothing is reported before the state is written");
        kit.Cuts.Clear();
        if (resend == "raised-floor")
        {
            kit.ForceInitEpochFloor = pending.Ep;
        }

        var result = await commands.ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", resend == "other-reason" ? "another reason" : "reason", Ct);

        var state = (await kit.ReadStateAsync())!;
        if (finishes)
        {
            result.Code.Should().Be(MoveScripts.StateCreated);
            result.Id.Should().Be(pending.Id);
            state.Durable.Should().BeTrue();
            kit.Reports.Should().ContainSingle(entry => entry.Kind == ApprovalKinds.ForceInit);
        }
        else
        {
            result.Code.Should().Be(MoveScripts.StateNotInitial);
            state.Durable.Should().BeFalse();
            var why = resend == "other-reason" ? "pending_mismatch" : "floor_above_pending";
            kit.Reports.Should().Contain(entry => entry.Kind == InstanceTransitionSequence.ForceInitRefusedAlert && entry.Detail == $"{kit.Group}: {why}");
        }
    }

    [Theory]
    [InlineData("accept", "reason")]
    [InlineData(ApprovalKinds.ForceInitConfirmation, " ")]
    public async Task Force_initialize_requires_confirmation_and_a_reason(string confirmation, string reason)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var commands = Commands(recovery);

        Func<Task> command = () => commands.ForceInitializeAsync(kit.Group, ["c1"], confirmation, "on-call", reason, Ct);

        await command.Should().ThrowAsync<ArgumentException>();
        (await kit.ReadStateAsync()).Should().BeNull();
        kit.Reports.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task Ordinary_init_refuses_after_total_loss_following_enrollment(bool scripts, bool loseEnrollmentRecords)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var created = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);
        created.Code.Should().Be(MoveScripts.StateCreated);
        await kit.RawDst.KeyDeleteAsync([kit.StateKey, kit.DstRecord]);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        if (loseEnrollmentRecords)
        {
            await kit.RawDst.KeyDeleteAsync(EnrollmentKey(kit, RecordSide.Dst));
            await kit.RawSrc.KeyDeleteAsync(EnrollmentKey(kit, RecordSide.Src));
        }

        (await recovery.Store.InitAsync(kit.Group, ["c1"], Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync()).Should().BeNull();
        if (!loseEnrollmentRecords)
        {
            (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
            (await kit.ReadStateAsync()).Should().BeNull();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Enable_after_total_loss_alerts_that_it_created_another_enrollment_pair(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var first = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);
        first.Code.Should().Be(MoveScripts.StateCreated);
        await kit.RawDst.KeyDeleteAsync([kit.StateKey, kit.DstRecord, EnrollmentKey(kit, RecordSide.Dst)]);
        await kit.RawSrc.KeyDeleteAsync([kit.SrcRecord, EnrollmentKey(kit, RecordSide.Src)]);
        kit.Reports.Clear();

        var redelivered = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        redelivered.Code.Should().Be(MoveScripts.StateCreated);
        redelivered.Id.Should().NotBe(first.Id);
        kit.Reports.Should().ContainSingle(entry => entry.Kind == "enrollment_created" && entry.Detail.Contains(redelivered.Id, StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Enrollment_is_spent_on_all_promotion_targets_before_off_is_published(bool scripts)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts, ExpectedReplicas: 2));
        var kit = recovery.Kit;
        var id = MoveScripts.NewNonce();
        var cacheSet = StateRecord.HashOfCaches(StateRecord.EncodeCaches(["c1"]));
        var fresh = $"fresh:{id}:{cacheSet}";
        await kit.RawDst.HashSetAsync(EnrollmentKey(kit, RecordSide.Dst), MoveScripts.EnrollmentField, fresh);
        await kit.RawSrc.HashSetAsync(EnrollmentKey(kit, RecordSide.Src), MoveScripts.EnrollmentField, fresh);
        var srcRequests = new List<int>();
        kit.WaitAcknowledgments = (side, requested) =>
        {
            if (side == RecordSide.Dst)
            {
                return requested;
            }

            srcRequests.Add(requested);
            return Math.Min(requested, 1);
        };

        (await recovery.Store.InitAsync(kit.Group, ["c1"], Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync())?.Durable.Should().BeFalse();
        srcRequests.Should().Contain(2);

        // A lagging promotion target restores the tickets. The same pending bootstrap can retry its spend.
        await kit.RawDst.HashSetAsync(EnrollmentKey(kit, RecordSide.Dst), MoveScripts.EnrollmentField, fresh);
        await kit.RawSrc.HashSetAsync(EnrollmentKey(kit, RecordSide.Src), MoveScripts.EnrollmentField, fresh);
        kit.WaitAcknowledgments = (_, requested) => requested;
        var result = await recovery.Store.InitAsync(kit.Group, ["c1"], Ct);

        result.Code.Should().Be(
            MoveScripts.StateCreated,
            "the restored ticket can resume. Steps {0}. Alerts {1}",
            string.Join(", ", kit.Trace),
            string.Join(", ", kit.Reports));
        result.Id.Should().Be(id);
        var spentDst = await ReadEnrollmentAsync(kit, RecordSide.Dst);
        var spentSrc = await ReadEnrollmentAsync(kit, RecordSide.Src);
        spentDst.Should().Be((RedisValue)$"used:{id}:{cacheSet}");
        spentSrc.Should().Be(spentDst);

        // The promoted replicas after confirmation can lose the state and controls, but both retain the spend.
        await kit.RawDst.KeyDeleteAsync([kit.StateKey, kit.DstRecord]);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawDst.HashSetAsync(EnrollmentKey(kit, RecordSide.Dst), MoveScripts.EnrollmentField, spentDst);
        await kit.RawSrc.HashSetAsync(EnrollmentKey(kit, RecordSide.Src), MoveScripts.EnrollmentField, spentSrc);
        (await recovery.Store.InitAsync(kit.Group, ["c1"], Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync()).Should().BeNull();
    }

    [Theory]
    [InlineData(false, "ENROLLMENT", true, 1)]
    [InlineData(true, "ENROLLMENT", true, 1)]
    [InlineData(false, "TRANSIT", false, 0)]
    public async Task Init_resumes_the_exact_bootstrap_after_an_interrupted_first_enable(bool source, string operation, bool loseReply, int skip)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var cut = new TwoServerKit.Cut(source ? RecordSide.Src : RecordSide.Dst, operation, loseReply ? TwoServerKit.CutMode.Lost : TwoServerKit.CutMode.Down, skip: skip);
        kit.Cuts.Add(cut);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        cut.Fired.Should().BePositive();
        kit.Cuts.Clear();
        var id = (await ReadEnrollmentAsync(kit, RecordSide.Dst)).ToString().Split(':')[1];

        var created = await recovery.Store.InitAsync(kit.Group, ["c1"], Ct);

        created.Code.Should().Be(MoveScripts.StateCreated);
        created.Id.Should().Be(id);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_bootstrap_under_the_node_lease_waits_out_a_driver_step_of_the_group_and_keeps_the_lease()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(NodeLease: true));
        var kit = recovery.Kit;
        (await kit.NodeLease!.TryHoldAsync()).Should().BeTrue();
        kit.Groups.TryEnter(kit.Group).Should().BeTrue("a driver step of the group runs");

        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.LeaseNotHeld);
        (await kit.ReadStateAsync()).Should().BeNull();
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).Should().Be(RedisValue.Null);

        kit.Groups.Exit(kit.Group);
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateCreated);
        (await kit.RawDst.StringGetAsync(kit.Placement.Lead(kit.Group).Key)).Should().Be(kit.NodeLease.Token, "the node keeps leading the group it enabled");
        kit.Groups.TryEnter(kit.Group).Should().BeTrue("the bootstrap gave the gate back");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task A_bootstrap_whose_node_lease_is_taken_over_midway_writes_no_durable_state_and_answers_the_lost_lease(int takenAt)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(NodeLease: true));
        var kit = recovery.Kit;
        (await kit.NodeLease!.TryHoldAsync()).Should().BeTrue();
        var lead = kit.Placement.Lead(kit.Group).Key;
        var steps = new List<string>();
        kit.BeforeExecAsync = async step =>
        {
            steps.Add(step);
            if (steps.Count == takenAt)
            {
                await kit.RawDst.StringSetAsync(lead, "another-node");
            }
        };

        var result = await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct);

        steps.Should().HaveCountGreaterThanOrEqualTo(takenAt);
        result.Code.Should().Be(MoveScripts.LeaseNotHeld, "the node that took the lease over finishes it on a resend");
        (await kit.ReadStateAsync())?.Durable.Should().NotBe(true);
        (await kit.RawDst.StringGetAsync(lead)).Should().Be("another-node", "the node does not release a lease it lost");
    }

    [Fact]
    public async Task An_unregistered_group_cannot_enroll_or_initialize()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(RegisteredForInstanceMove: false));
        var kit = recovery.Kit;

        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        (await recovery.Store.InitAsync(kit.Group, ["c1"], Ct)).Code.Should().Be(MoveScripts.StateNotInitial);

        (await kit.ReadStateAsync()).Should().BeNull();
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).Should().Be(RedisValue.Null);
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).Should().Be(RedisValue.Null);
    }

    [Fact]
    public async Task Ordinary_init_consumes_a_complete_enrollment_left_by_interrupted_first_enable()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        // Allow Dst to write the ticket, but stop its first attempt to consume it.
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "ENROLLMENT", TwoServerKit.CutMode.Down, skip: 1));
        (await recovery.Store.EnableInstanceMoveAsync(kit.Group, Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        var ticket = await ReadEnrollmentAsync(kit, RecordSide.Dst);
        ticket.ToString().Should().StartWith("fresh:");
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).Should().Be(ticket);
        kit.Cuts.Clear();

        var created = await recovery.Store.InitAsync(kit.Group, ["c1"], Ct);

        created.Code.Should().Be(MoveScripts.StateCreated);
        ticket.ToString().Should().StartWith($"fresh:{created.Id}:");
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("fresh:{1}:{2}")]
    [InlineData("fresh:{0}:different-cache-set")]
    [InlineData("used:{0}:{2}")]
    public async Task Ordinary_init_refuses_a_torn_mismatched_or_partly_consumed_enrollment(string? source)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var id = MoveScripts.NewNonce();
        var cacheSet = StateRecord.HashOfCaches(StateRecord.EncodeCaches(["c1"]));
        var dstValue = $"fresh:{id}:{cacheSet}";
        await kit.RawDst.HashSetAsync(EnrollmentKey(kit, RecordSide.Dst), MoveScripts.EnrollmentField, dstValue);
        RedisValue srcValue = RedisValue.Null;
        if (source is not null)
        {
            srcValue = string.Format(CultureInfo.InvariantCulture, source, id, MoveScripts.NewNonce(), cacheSet);
            await kit.RawSrc.HashSetAsync(EnrollmentKey(kit, RecordSide.Src), MoveScripts.EnrollmentField, srcValue);
        }

        (await recovery.Store.InitAsync(kit.Group, ["c1"], Ct)).Code.Should().Be(MoveScripts.StateNotInitial);

        (await kit.ReadStateAsync()).Should().BeNull();
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).Should().Be((RedisValue)dstValue);
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).Should().Be(srcValue);
    }

    [Fact]
    public async Task Force_initialize_retires_any_enrollment_that_could_outlive_its_state()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var cacheSet = StateRecord.HashOfCaches(StateRecord.EncodeCaches(["c1"]));
        var unspent = $"fresh:{MoveScripts.NewNonce()}:{cacheSet}";
        await kit.RawDst.HashSetAsync(EnrollmentKey(kit, RecordSide.Dst), MoveScripts.EnrollmentField, unspent);
        await kit.RawSrc.HashSetAsync(EnrollmentKey(kit, RecordSide.Src), MoveScripts.EnrollmentField, unspent);

        kit.ForceInitEpochFloor = FencedThroughEpoch;
        var result = await Commands(recovery).ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "reason", Ct);

        result.Code.Should().Be(MoveScripts.StateCreated);
        (await ReadEnrollmentAsync(kit, RecordSide.Src)).Should().Be((RedisValue)$"used:{result.Id}:{cacheSet}");
        (await ReadEnrollmentAsync(kit, RecordSide.Dst)).Should().Be((RedisValue)$"used:{result.Id}:{cacheSet}");
        await kit.RawDst.KeyDeleteAsync([kit.StateKey, kit.DstRecord]);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        (await recovery.Store.InitAsync(kit.Group, ["c1"], Ct)).Code.Should().Be(MoveScripts.StateNotInitial);
    }

    // A promotion can leave the spend unrun, a foreign value, or no value at all.
    private static async Task PlantReadmissionEvidenceAsync(TwoServerKit kit, StateRecord pending, string evidence)
    {
        var source = EnrollmentKey(kit, RecordSide.Src);
        switch (evidence)
        {
            case "fresh-spend":
                await kit.RawSrc.HashSetAsync(source, MoveScripts.EnrollmentField, $"fresh:{pending.Id}:{pending.CacheSet}");
                break;
            case "other-id":
                await kit.RawSrc.HashSetAsync(source, MoveScripts.EnrollmentField, $"fresh:other-{pending.Id}:{pending.CacheSet}");
                break;
            case "other-cache-set":
                await kit.RawSrc.HashSetAsync(source, MoveScripts.EnrollmentField, $"fresh:{pending.Id}:other-{pending.CacheSet}");
                break;
            case "absent":
                await kit.RawSrc.HashDeleteAsync(source, MoveScripts.EnrollmentField);
                break;
            case "dst-fresh":
                await kit.RawDst.HashSetAsync(EnrollmentKey(kit, RecordSide.Dst), MoveScripts.EnrollmentField, $"fresh:{pending.Id}:{pending.CacheSet}");
                break;
            case "foreign-control":
                await kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Id, "foreign-bootstrap");
                break;
        }
    }

    private static RedisKey EnrollmentKey(TwoServerKit kit, RecordSide side) =>
        kit.Placement.Names(side).InstanceEnrollment(kit.Group, side);

    private static Task<RedisValue> ReadEnrollmentAsync(TwoServerKit kit, RecordSide side) =>
        (side == RecordSide.Src ? kit.RawSrc : kit.RawDst).HashGetAsync(EnrollmentKey(kit, side), MoveScripts.EnrollmentField);

    private static StageCommands Commands(InstanceRecoveryKit recovery) =>
        new(recovery.Store, recovery.Kit.DstCapabilities.MoveScriptsOn(recovery.Kit.RawDst, "dst"), recovery.Kit.Placement.Names(RecordSide.Dst));

    private static async Task LoseActiveGroupAsync(TwoServerKit kit)
    {
        var preparing = await PrepareAsync(kit);
        (await kit.RunAsync(preparing, TwoServerKit.Target(preparing, KeyMoveStates.Copying) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawDst.KeyDeleteAsync([kit.StateKey, kit.DstRecord]);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
    }
}
