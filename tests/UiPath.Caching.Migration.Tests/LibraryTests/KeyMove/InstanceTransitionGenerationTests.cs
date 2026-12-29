using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The final verification records the records of both servers and both generations, and the generations are rechecked as a step of their own just before DURABLE.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceTransitionGenerationTests(TwoServerFixture fixture)
{
    private const string ExpiredDeadline = "deadline";

    [Theory]
    [InlineData(true, false, false, StateFields.HoldOp)]
    [InlineData(true, true, false, StateFields.HoldAuto)]
    [InlineData(true, false, true, StateFields.HoldAuto)]
    [InlineData(true, true, true, StateFields.HoldOp)]
    [InlineData(false, false, false, StateFields.HoldAuto)]
    [InlineData(false, true, false, StateFields.HoldOp)]
    [InlineData(false, false, true, StateFields.HoldOp)]
    [InlineData(false, true, true, StateFields.HoldAuto)]
    public async Task A_hold_placed_after_approval_refuses_the_gated_state_write(bool scripts, bool durable, bool close, string hold)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var prior = await kit.SeedAsync();
        if (close)
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, [new HashEntry(StateFields.State, KeyMoveStates.Copied), new HashEntry(StateFields.Direction, "fwd"), new HashEntry(StateFields.NPop, 1)]);
            prior = (await kit.ReadStateAsync())!;
        }

        var target = close ? TwoServerKit.Target(prior, KeyMoveStates.Done) with { NPop = 1 } : TwoServerKit.Target(prior);
        var pair = (await ((IGenerationSource)kit.Generations).ReadPairAsync(TestContext.Current.CancellationToken))!.Value;
        var approval = Approve(kit, prior, target, pair);
        var write = durable ? "dst:durable" : "dst:transit";
        kit.BeforeExecAsync = step => step == write ? kit.RawDst.HashSetAsync(kit.StateKey, hold, "paused") : Task.CompletedTask;

        var applied = close
            ? await ApplyGatedCloseAsync(kit, prior, target, approval.Approval!, durable)
            : (await kit.RunAsync(prior, target, approval.Bind(new SequenceOptions()))).Outcome == TransitionOutcome.Completed;

        kit.Trace.Should().Contain(write);
        var stored = (await kit.ReadStateAsync())!;
        stored.Field(hold).Should().Be("paused");
        stored.Id.Should().Be(durable ? target.Id : prior.Id);
        stored.Durable.Should().Be(!durable);
        applied.Should().BeFalse();
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task A_hold_placed_before_an_ungated_TRANSIT_refuses_only_a_write_that_expects_no_hold(bool scripts, bool unheld)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        _ = await kit.SeedAsync();
        // The reverse copy is the one transition without a gate, which would refuse the hold by itself.
        await kit.RawDst.HashSetAsync(kit.StateKey, [new HashEntry(StateFields.State, KeyMoveStates.Preparing), new HashEntry(StateFields.Direction, "rev")]);
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying, "rev") with { NPop = 1 };
        var options = await kit.ApproveAsync(prior, target);
        kit.BeforeExecAsync = step => step == "dst:transit" ? kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "paused") : Task.CompletedTask;

        var result = await kit.Sequence.RunAsync(kit.Group, StateExpectation.Holding(prior.Ep, prior.Id, 1) with { Unheld = unheld }, target, options, TestContext.Current.CancellationToken);

        kit.Trace.Should().Contain("dst:transit");
        (result.Outcome == TransitionOutcome.Completed).Should().Be(!unheld);
        (await kit.ReadStateAsync())!.Id.Should().Be(unheld ? prior.Id : target.Id);
    }

    [Theory]
    [InlineData(true, false, StateFields.CanaryAt)]
    [InlineData(true, true, StateFields.CopiedAt)]
    [InlineData(false, false, StateFields.CopiedAt)]
    [InlineData(false, true, StateFields.CanaryAt)]
    [InlineData(true, false, "res:c1")]
    [InlineData(false, true, "res:unexpected")]
    public async Task Close_refuses_when_approved_fields_change_before_a_state_write(bool scripts, bool durable, string field)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        _ = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(
            kit.StateKey,
            [
                new HashEntry(StateFields.State, KeyMoveStates.Copied),
                new HashEntry(StateFields.Direction, "fwd"),
                new HashEntry(StateFields.NPop, 1),
                new HashEntry(StateFields.CanaryAt, "10"),
                new HashEntry(StateFields.CopiedAt, "8"),
                new HashEntry("res:c1", "0"),
            ]);
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior, KeyMoveStates.Done) with { NPop = 1 };
        var ct = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
        var approval = Approve(kit, prior, target, generations);
        var write = durable ? "dst:durable" : "dst:transit";
        kit.BeforeExecAsync = step => step == write ? kit.RawDst.HashSetAsync(kit.StateKey, field, "11") : Task.CompletedTask;

        var applied = await ApplyGatedCloseAsync(kit, prior, target, approval.Approval!, durable);

        kit.Trace.Should().Contain(write);
        applied.Should().BeFalse();
        var stored = (await kit.ReadStateAsync())!;
        stored.Id.Should().Be(durable ? target.Id : prior.Id);
        stored.Durable.Should().Be(!durable);
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, "none", 0, KeyMoveStates.Preparing, 0)]
    [InlineData(KeyMoveStates.Switching, "fwd", 0, KeyMoveStates.Copying, 1)]
    public async Task A_claim_lost_during_the_open_hook_never_crosses_the_commit_marker(string from, string direction, int population, string to, int nextPopulation)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        _ = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(
            kit.StateKey,
            [new HashEntry(StateFields.State, from), new HashEntry(StateFields.Direction, direction), new HashEntry(StateFields.NPop, population)]);
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior, to) with { NPop = nextPopulation };
        var ct = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
        var open = true;
        var approval = Approve(kit, prior, target, generations).Approval! with { ReadOpenClaims = _ => Task.FromResult(open) };

        var result = await kit.RunAsync(prior, target, new SequenceOptions(BeforeCommit: _ =>
        {
            open = false;
            return Task.FromResult<TransitionResult?>(null);
        }) { GateApproval = approval });

        open.Should().BeFalse();
        kit.Trace.Should().NotContain("dst:cmt").And.NotContain("dst:durable");
        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        var state = (await kit.ReadStateAsync())!;
        state.Id.Should().Be(target.Id);
        state.Field(StateFields.CommitBegun).Should().BeEmpty();
    }

    [Theory]
    [InlineData(false, KeyMoveStates.Off, "none", 0, KeyMoveStates.Preparing, 0)]
    [InlineData(true, KeyMoveStates.Off, "none", 0, KeyMoveStates.Preparing, 0)]
    [InlineData(false, KeyMoveStates.Preparing, "fwd", 0, KeyMoveStates.Switching, 0)]
    [InlineData(true, KeyMoveStates.Preparing, "fwd", 0, KeyMoveStates.Switching, 0)]
    [InlineData(false, KeyMoveStates.Switching, "fwd", 0, KeyMoveStates.Copying, 1)]
    [InlineData(true, KeyMoveStates.Switching, "fwd", 0, KeyMoveStates.Copying, 1)]
    [InlineData(false, KeyMoveStates.Copied, "fwd", 1, KeyMoveStates.Done, 1)]
    [InlineData(true, KeyMoveStates.Copied, "fwd", 1, KeyMoveStates.Done, 1)]
    public async Task A_gated_transition_without_approval_or_marker_never_publishes(bool resume, string from, string direction, int population, string to, int nextPopulation)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        _ = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(kit.StateKey, [new HashEntry("st", from), new HashEntry("dir", direction), new HashEntry("nPop", population)]);
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior, to) with { NPop = nextPopulation };
        var cancellation = TestContext.Current.CancellationToken;
        StateRecord expected = prior;
        if (resume)
        {
            var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
            (await scripts.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
            expected = (await kit.ReadStateAsync())!;
        }

        var result = resume
            ? await kit.Sequence.ResumeAsync(kit.Group, null, cancellation)
            : await kit.Sequence.RunAsync(kit.Group, StateExpectation.Holding(prior.Ep, prior.Id, 1), target, null, cancellation);

        var stagedExit = to == KeyMoveStates.Done;
        result.Outcome.Should().Be(resume || stagedExit ? TransitionOutcome.BarrierStuck : TransitionOutcome.StateChanged);
        if (stagedExit && !resume)
        {
            result.Detail.Should().Be(InstanceTransitionSequence.ExitOutsideSettle);
        }

        kit.Trace.Should().NotContain("dst:transit").And.NotContain("dst:durable");
        (await kit.ReadStateAsync())!.Id.Should().Be(expected.Id);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_destination_promotion_at_publication_requires_a_new_verification(bool duringBarrierRetry)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var cancellation = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(cancellation))!.Value;
        var approved = Approve(kit, prior, target, generations);
        var sourceReads = 0;
        var armed = false;
        if (duringBarrierRetry)
        {
            kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "DURABLE", TwoServerKit.CutMode.Down, times: 1));
            kit.OnExec = step =>
            {
                if (step == "dst:durable" && !armed)
                {
                    armed = true;
                    kit.Generations.Change(RecordSide.Dst);
                }
            };
        }
        else
        {
            kit.Generations.Rewrite = (side, _, real) =>
            {
                if (armed && side == RecordSide.Src && ++sourceReads == 2)
                {
                    kit.Generations.Rewrite = null;
                    kit.Generations.Change(RecordSide.Dst);
                }

                return real;
            };
        }

        var result = await kit.RunAsync(prior, target, approved.Bind(new SequenceOptions(BeforeDurable: _ =>
        {
            armed = !duringBarrierRetry;
            return Task.FromResult<TransitionResult?>(null);
        })));

        result.Outcome.Should().NotBe(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
        (await kit.Sequence.ResumeAsync(kit.Group, Recovery(kit), cancellation)).Outcome.Should().Be(TransitionOutcome.Completed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_source_change_between_publication_retries_does_not_publish_on_the_old_approval(bool unreadable)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var cancellation = TestContext.Current.CancellationToken;
        var approved = Approve(kit, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(cancellation))!.Value);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "DURABLE", TwoServerKit.CutMode.Down, times: 1));
        kit.OnExec = step =>
        {
            if (step == "dst:durable")
            {
                kit.OnExec = null;
                if (unreadable)
                {
                    kit.Generations.Unknown(RecordSide.Src, true);
                }
                else
                {
                    kit.Generations.Change(RecordSide.Src);
                }
            }
        };

        var result = await kit.RunAsync(prior, target, approved.Bind(new SequenceOptions()));

        result.Outcome.Should().NotBe(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Theory]
    [InlineData(true, false, -1000, true)]
    [InlineData(true, true, 1000, true)]
    [InlineData(false, false, 1000, true)]
    [InlineData(false, true, -1000, true)]
    [InlineData(true, false, 1000, false)]
    [InlineData(true, true, -1000, false)]
    [InlineData(false, false, -1000, false)]
    [InlineData(false, true, 1000, false)]
    public async Task A_gated_mutation_enforces_the_deadline_at_exec_with_clock_skew(bool scripts, bool durable, int skew, bool expired)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
        var initial = kit.Time.GetUtcNow();
        kit.Time.StepUtc(TimeSpan.FromMilliseconds(skew));
        var approved = Approve(kit, prior, target, generations);
        var write = durable ? "dst:durable" : "dst:transit";
        kit.ScriptTimeOffset = step => step == write && expired ? 4500 : 0;
        kit.BeforeExecAsync = async step =>
        {
            if (step != write || !expired)
            {
                return;
            }

            kit.Time.Advance(TimeSpan.FromSeconds(7));
            if (!scripts)
            {
                // Model the Redis deadline expiring while the already-dispatched write is waiting for EXEC.
                kit.WriteDeadlineKey.Should().NotBeNull();
                await kit.RawDst.KeyExpireAsync(kit.WriteDeadlineKey!.Value, initial.UtcDateTime.AddSeconds(-1));
            }
        };

        var result = await kit.RunAsync(prior, target, approved.Bind(new SequenceOptions()));

        kit.Trace.Should().Contain(write);
        (result.Outcome == TransitionOutcome.Completed).Should().Be(!expired);
        var stored = (await kit.ReadStateAsync())!;
        stored.Id.Should().Be(expired && !durable ? prior.Id : target.Id);
        stored.Durable.Should().Be(!expired || !durable);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_repeat_reports_the_applied_write_only_while_the_destination_lease_is_held(bool scripts, bool commit)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var expected = StateExpectation.Holding(prior.Ep, prior.Id, 1);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var plain = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
        (await plain.TransitAsync(kit.StateKey, expected, target)).Should().Be(MoveScripts.Written);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.CommitBegun, target.Id);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "stop");
        var expired = new InstanceGateWrite(1, null);
        var resend = commit
            ? MoveScripts.CommitBeginOp(kit.StateKey, target.Id, lease.Fence, gate: expired)
            : MoveScripts.TransitOp(kit.StateKey, expected, target, lease.Fence, bindPredecessor: true, gate: expired);
        var before = await kit.ReadStateAsync();

        (await kit.DstState.RunAsync(resend, wayBack: false)).Code.Should().Be(MoveScripts.Repeated);
        await kit.RawDst.StringSetAsync(lease.Fence.Key, "successor");
        (await kit.DstState.RunAsync(resend, wayBack: false)).Code.Should().Be(MoveScripts.LeaseNotHeld);
        (await kit.ReadStateAsync()).Should().BeEquivalentTo(before);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_marker_resend_after_a_lost_reply_stops_at_a_hold_placed_after_the_approval(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var approval = Approve(kit, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value);
        // The script plan names the marker by its script, the WATCH plan by its queued command.
        var lost = new TwoServerKit.Cut(RecordSide.Dst, scripts ? "CMT" : "cmt", TwoServerKit.CutMode.Lost, times: 1);
        kit.Cuts.Add(lost);
        kit.AfterCommitBeginAsync = () => Task.CompletedTask;
        var resent = false;
        kit.BeforeExecAsync = async step =>
        {
            if (step == "dst:cmt" && lost.Fired > 0 && !resent)
            {
                resent = true;
                await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "stop");
            }
        };

        var first = await kit.RunAsync(prior, target, approval.Bind(new SequenceOptions()));
        var resumed = await kit.ResumeAsync(kit.Group, null, ct);

        lost.Fired.Should().Be(1);
        resent.Should().BeTrue("the marker was sent again after its lost reply");
        kit.Trace.Should().NotContain("dst:ctlcommit").And.NotContain("src:ctlcommit");
        first.Outcome.Should().NotBe(TransitionOutcome.Completed);
        resumed.Outcome.Should().NotBe(TransitionOutcome.Completed);
        var stored = (await kit.ReadStateAsync())!;
        stored.Field(StateFields.HoldOp).Should().Be("stop");
        stored.Durable.Should().BeFalse();
    }

    [Theory]
    [InlineData(true, StateFields.HoldOp)]
    [InlineData(false, StateFields.HoldAuto)]
    [InlineData(true, ExpiredDeadline)]
    [InlineData(false, ExpiredDeadline)]
    public async Task A_hold_or_expired_deadline_at_the_commit_marker_stops_the_gated_sequence(bool scripts, string change)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var initial = kit.Time.GetUtcNow();
        var approval = Approve(kit, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value);
        var expire = change == ExpiredDeadline;
        kit.AfterCommitBeginAsync = () => Task.CompletedTask;
        kit.ScriptTimeOffset = step => step == "dst:cmt" && expire ? 4500 : 0;
        kit.BeforeExecAsync = async step =>
        {
            if (step != "dst:cmt")
            {
                return;
            }

            if (!expire)
            {
                await kit.RawDst.HashSetAsync(kit.StateKey, change, "paused");
                return;
            }

            kit.Time.Advance(TimeSpan.FromSeconds(7));
            if (!scripts)
            {
                await kit.RawDst.KeyExpireAsync(kit.WriteDeadlineKey!.Value, initial.UtcDateTime.AddSeconds(-1));
            }
        };

        var result = await kit.RunAsync(prior, target, approval.Bind(new SequenceOptions()));

        kit.Trace.Should().Contain("dst:cmt");
        result.Outcome.Should().NotBe(TransitionOutcome.Completed);
        var stored = (await kit.ReadStateAsync())!;
        stored.Field(StateFields.CommitBegun).Should().NotBe(target.Id);
        stored.Durable.Should().BeFalse();
    }

    [Theory]
    [InlineData(true, StateFields.CanaryAt)]
    [InlineData(false, StateFields.CopiedAt)]
    public async Task A_close_field_changed_at_the_commit_marker_refuses_the_gated_marker(bool scripts, string field)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        _ = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(
            kit.StateKey,
            [
                new HashEntry(StateFields.State, KeyMoveStates.Copied),
                new HashEntry(StateFields.Direction, "fwd"),
                new HashEntry(StateFields.NPop, 1),
                new HashEntry(StateFields.CanaryAt, "10"),
                new HashEntry(StateFields.CopiedAt, "8"),
            ]);
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior, KeyMoveStates.Done) with { NPop = 1 };
        var ct = TestContext.Current.CancellationToken;
        var approval = Approve(kit, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value).Approval!;
        var plain = new MoveScripts(kit.RawDst, useScripts: true, kit.DstCapabilities.Version);
        (await plain.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
        kit.AfterCommitBeginAsync = () => Task.CompletedTask;
        kit.BeforeExecAsync = step => step == "dst:cmt" ? kit.RawDst.HashSetAsync(kit.StateKey, field, "11") : Task.CompletedTask;
        var gate = approval.ForWrite((await kit.DstState.ReadOwnerTimeAsync(ct))!.Value)!;

        var written = await kit.DstState.RunAsync(MoveScripts.CommitBeginOp(kit.StateKey, target.Id, null, gate: gate), wayBack: false);

        kit.Trace.Should().Contain("dst:cmt");
        written.Code.Should().NotBe(MoveScripts.Written);
        (await kit.ReadStateAsync())!.Field(StateFields.CommitBegun).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true, true, "sum")]
    [InlineData(false, true, "sum")]
    [InlineData(true, false, "sum")]
    [InlineData(false, false, "sum")]
    [InlineData(true, true, "")]
    [InlineData(false, false, "")]
    public async Task An_allowed_keys_record_changed_or_deleted_at_the_commit_marker_refuses_the_gated_marker(bool scripts, bool close, string field)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        _ = await kit.SeedAsync();
        await kit.WriteAllowedAsync(keys: ("v1:AA", "v1:BB"));
        await kit.RawDst.HashSetAsync(
            kit.StateKey,
            [
                new HashEntry(StateFields.State, close ? KeyMoveStates.Copied : KeyMoveStates.Preparing),
                new HashEntry(StateFields.Direction, "fwd"),
                new HashEntry(StateFields.NPop, close ? 1 : 0),
                new HashEntry(StateFields.CanaryAt, "10"),
                new HashEntry(StateFields.CopiedAt, "8"),
            ]);
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior, close ? KeyMoveStates.Done : KeyMoveStates.Switching) with { NPop = close ? 1 : 0 };
        var ct = TestContext.Current.CancellationToken;
        var approval = InstanceGateApproval.ForTarget(kit.Group, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value, kit.Time.GetUtcNow().AddSeconds(6), kit.Time, TimeSpan.FromSeconds(2), kit.AllowedBinding(keys: ("v1:AA", "v1:BB"))) with { ReadOpenClaims = _ => Task.FromResult(true) };
        var plain = new MoveScripts(kit.RawDst, useScripts: true, kit.DstCapabilities.Version);
        (await plain.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
        kit.AfterCommitBeginAsync = () => Task.CompletedTask;
        kit.BeforeExecAsync = step => step != "dst:cmt" ? Task.CompletedTask
            : field.Length == 0 ? kit.RawDst.KeyDeleteAsync(kit.AllowedKey(RecordSide.Dst))
            : kit.RawDst.HashSetAsync(kit.AllowedKey(RecordSide.Dst), field, "00");
        var gate = approval.ForWrite((await kit.DstState.ReadOwnerTimeAsync(ct))!.Value)!;

        var written = await kit.DstState.RunAsync(MoveScripts.CommitBeginOp(kit.StateKey, target.Id, null, gate: gate), wayBack: false);

        kit.Trace.Should().Contain("dst:cmt");
        written.Code.Should().NotBe(MoveScripts.Written);
        if (scripts)
        {
            written.Code.Should().NotBe(RecordWrite.NoCode, "the script's own guard refused the write; the transaction did not fail");
        }
        (await kit.ReadStateAsync())!.Field(StateFields.CommitBegun).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_gated_commit_marker_goes_through_while_the_allowed_keys_record_still_holds_the_approved_sum(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        _ = await kit.SeedAsync();
        await kit.WriteAllowedAsync(keys: ("v1:AA", "v1:BB"));
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior, KeyMoveStates.Switching);
        var ct = TestContext.Current.CancellationToken;
        var approval = InstanceGateApproval.ForTarget(kit.Group, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value, kit.Time.GetUtcNow().AddSeconds(6), kit.Time, TimeSpan.FromSeconds(2), kit.AllowedBinding(keys: ("v1:AA", "v1:BB"))) with { ReadOpenClaims = _ => Task.FromResult(true) };
        var plain = new MoveScripts(kit.RawDst, useScripts: true, kit.DstCapabilities.Version);
        (await plain.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
        kit.AfterCommitBeginAsync = () => Task.CompletedTask;
        var gate = approval.ForWrite((await kit.DstState.ReadOwnerTimeAsync(ct))!.Value)!;

        var written = await kit.DstState.RunAsync(MoveScripts.CommitBeginOp(kit.StateKey, target.Id, null, gate: gate), wayBack: false);

        written.Code.Should().Be(MoveScripts.Written);
    }
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_gated_marker_rewrite_stopped_by_a_hold_reports_no_write_over_the_marker_it_already_showed(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var approval = Approve(kit, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value).Approval!;
        var plain = new MoveScripts(kit.RawDst, useScripts: true, kit.DstCapabilities.Version);
        (await plain.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.CommitBegun, target.Id);
        kit.AfterCommitBeginAsync = () => Task.CompletedTask;
        kit.BeforeExecAsync = step => step == "dst:cmt" ? kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "stop") : Task.CompletedTask;
        var gate = approval.ForWrite((await kit.DstState.ReadOwnerTimeAsync(ct))!.Value)!;

        var written = await kit.DstState.RunAsync(MoveScripts.CommitBeginOp(kit.StateKey, target.Id, null, gate: gate, refreshMarkerProof: true), wayBack: false);

        kit.Trace.Should().Contain("dst:cmt");
        written.Code.Should().NotBe(MoveScripts.Written, "the marker was there before the rewrite, and the hold stopped the rewrite");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_failed_time_read_refuses_the_gated_state_write(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var approval = Approve(kit, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value);
        kit.FailTime = side => side == RecordSide.Dst;

        var result = await kit.RunAsync(prior, target, approval.Bind(new SequenceOptions()));

        result.Outcome.Should().NotBe(TransitionOutcome.Completed);
        var stored = (await kit.ReadStateAsync())!;
        stored.Id.Should().Be(prior.Id);
        stored.Durable.Should().Be(prior.Durable);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_shared_backward_step_within_the_bound_cannot_extend_a_queued_transit(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
        var approval = Approve(kit, prior, target, generations).Approval! with { ClockRegressionBound = TimeSpan.FromSeconds(5) };
        var redisElapsed = TimeSpan.FromSeconds(2);
        kit.ScriptTimeOffset = step => step == "dst:transit" ? (int)redisElapsed.TotalMilliseconds : 0;
        kit.BeforeExecAsync = async step =>
        {
            if (step != "dst:transit")
            {
                return;
            }

            kit.BeforeExecAsync = null;
            kit.Time.Advance(TimeSpan.FromSeconds(7));
            kit.Time.StepUtc(TimeSpan.FromSeconds(-5));
            if (!scripts)
            {
                var key = kit.WriteDeadlineKey!.Value;
                if (await kit.RawDst.KeyTimeToLiveAsync(key) is { } ttl)
                {
                    await kit.RawDst.KeyExpireAsync(key, ttl - redisElapsed);
                }
            }
        };

        var result = await kit.RunAsync(prior, target, new SequenceOptions { GateApproval = approval });

        result.Outcome.Should().NotBe(TransitionOutcome.Completed);
        kit.Trace.Should().Contain("dst:transit");
        (await kit.ReadStateAsync())!.Id.Should().Be(prior.Id);
    }

    [Fact]
    public async Task A_destination_that_denies_scripts_still_publishes_a_gated_transition_through_the_fenced_watch_path()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: false));
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var approved = Approve(kit, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(TestContext.Current.CancellationToken))!.Value);
        var server = kit.DstMux.GetServer(kit.DstMux.GetEndPoints()[0]);
        await server.ExecuteAsync("ACL", "SETUSER", "default", "-@scripting");
        try
        {
            var result = await kit.RunAsync(prior, target, approved.Bind(new SequenceOptions()));

            result.Outcome.Should().Be(TransitionOutcome.Completed);
        }
        finally
        {
            await server.ExecuteAsync("ACL", "SETUSER", "default", "+@scripting");
        }

        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_durable_script_checks_its_own_primary_identity_before_writing(bool process)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
        (await scripts.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
        var generation = (await kit.Generations.ReadAsync(RecordSide.Dst, TestContext.Current.CancellationToken))!.Value;
        var other = process ? generation with { RunId = "different" } : generation with { ReplicationId = "different" };
        var operation = MoveScripts.DurableOp(kit.StateKey, target.Id, string.Empty, null, other);

        var refused = await kit.DstState.RunFencedAsync(operation, _ => Task.FromResult(true));

        refused.Code.Should().Be(MoveScripts.DurableOwnerChanged);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_guarded_or_gated_durable_write_refuses_a_destination_control_that_is_not_committed(bool scripts, bool gated)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var approval = Approve(kit, prior, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value).Approval!;
        var transit = new MoveScripts(kit.RawDst, useScripts: true, kit.DstCapabilities.Version);
        (await transit.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.CommitBegun, target.Id);
        var pending = (await kit.ReadStateAsync())!;
        HashEntry[] uncommitted =
        [
            new(StateFields.Id, target.Id),
            new(StateFields.Ep, pending.Ep),
            new(StateFields.Durable, "0"),
            new(StateFields.State, pending.State),
            new(StateFields.Direction, pending.Direction),
            new(StateFields.RecordNPop, pending.NPop),
        ];
        await kit.RawDst.HashSetAsync(kit.DstRecord, uncommitted);
        var control = new BoundControl(kit.DstRecord, pending.Ep, pending.State, pending.Direction, pending.NPop);
        var generation = (await kit.Generations.ReadAsync(RecordSide.Dst, ct))!.Value;

        // Without scripts a claim-guarded write refuses before any write, because WATCH cannot pin a generation.
        var refused = await kit.DstState.RunAsync(await OperationAsync(), wayBack: false);
        var pendingAfterRefusal = !(await kit.ReadStateAsync())!.Durable;
        await kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Durable, "1");
        _ = await kit.DstState.RunAsync(await OperationAsync(), wayBack: false);

        refused.Code.Should().NotBe(MoveScripts.Written);
        if (scripts)
        {
            refused.Code.Should().Be(MoveScripts.ExpectationFailed);
        }

        pendingAfterRefusal.Should().BeTrue();
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue("the same write lands once the control is committed");

        async Task<RecordOp> OperationAsync() => gated
            ? MoveScripts.DurableOp(kit.StateKey, target.Id, string.Empty, null, gate: approval.ForWrite((await kit.DstState.ReadOwnerTimeAsync(ct))!.Value)!, control: control)
            : MoveScripts.DurableOp(kit.StateKey, target.Id, string.Empty, null, generation: new ConnectionProof(1, generation.RunId, generation.ReplicationId), control: control);
    }

    [Fact]
    public async Task The_durable_script_refuses_a_replica_that_reports_the_approved_run_and_replication_ids()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
        (await scripts.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
        var generation = (await kit.Generations.ReadAsync(RecordSide.Dst, TestContext.Current.CancellationToken))!.Value;

        // An unreachable master turns the server into a replica without changing its run id or replication id; the script runs directly, as it would after a role change that the barrier has not seen.
        await kit.RawDst.ExecuteAsync("REPLICAOF", "127.0.0.1", "1");
        long code;
        try
        {
            var transaction = kit.RawDst.CreateTransaction();
            var reply = MoveScripts.DurableCall(kit.StateKey, target.Id, string.Empty, null, generation).SendAsync(transaction);
            await transaction.ExecuteAsync();
            code = (long)await reply;
        }
        finally
        {
            await kit.RawDst.ExecuteAsync("REPLICAOF", "NO", "ONE");
        }

        code.Should().Be(MoveScripts.DurableOwnerChanged);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Fact]
    public async Task The_final_verification_records_every_record_of_both_servers_and_both_generations()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();

        (await kit.RunAsync(seeded, TwoServerKit.Target(seeded))).Outcome.Should().Be(TransitionOutcome.Completed);

        var final = kit.Sequence.LastFinal!;
        final.Records.Where(r => r.Side == RecordSide.Src).Select(r => r.Key).Should().BeEquivalentTo(kit.Placement.Control(RecordSide.Src, kit.Group).Select(r => r.Key));
        final.Records.Where(r => r.Side == RecordSide.Dst).Select(r => r.Key).Should().BeEquivalentTo(kit.Placement.Control(RecordSide.Dst, kit.Group).Select(r => r.Key));
        final.Records.Should().NotBeEmpty();
        IGenerationSource source = kit.Generations;
        final.Generations.Should().Be((await source.ReadPairAsync(TestContext.Current.CancellationToken))!.Value);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_gate_approval_is_rechecked_before_transit_on_either_side(bool destination)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        IGenerationSource reader = kit.Generations;
        var generations = (await reader.ReadPairAsync(TestContext.Current.CancellationToken))!.Value;
        var decision = Approve(kit, seeded, target, generations);
        var changedSide = destination ? RecordSide.Dst : RecordSide.Src;
        kit.Generations.Rewrite = (side, _, real) => side == changedSide && real is { } current ? current with { RunId = "promoted" } : real;
        kit.Trace.Clear();

        var result = await kit.RunAsync(seeded, target, decision.Bind(new SequenceOptions()));

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Trace.Should().NotContain("dst:transit");
        (await kit.ReadStateAsync())!.Id.Should().Be(seeded.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_generation_change_during_transit_leaves_the_pending_record_for_reconciliation(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(TestContext.Current.CancellationToken))!.Value;
        var decision = Approve(kit, seeded, target, generations);
        var sourceReadDuringTransit = kit.Generations.Reads(RecordSide.Src) + 2;
        kit.Generations.Rewrite = (side, read, real) =>
            side == RecordSide.Src && read >= sourceReadDuringTransit && real is { } current ? current with { RunId = "promoted" } : real;

        var result = await kit.RunAsync(seeded, target, decision.Bind(new SequenceOptions()));

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        kit.Trace.Should().NotContain("dst:cmt");
        var pending = (await kit.ReadStateAsync())!;
        pending.Id.Should().Be(target.Id);
        pending.Durable.Should().BeFalse();

        var cancellation = TestContext.Current.CancellationToken;
        kit.Trace.Clear();
        (await kit.Sequence.ResumeAsync(kit.Group, decision.Bind(new SequenceOptions()), cancellation)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.Sequence.ResumeAsync(kit.Group, null, cancellation)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        kit.Trace.Should().BeEmpty();

        (await kit.Sequence.ResumeAsync(kit.Group, Recovery(kit), cancellation)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task Recovery_can_finish_a_gated_transition_after_the_commit_marker()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var cancellation = TestContext.Current.CancellationToken;
        var target = TwoServerKit.Target(seeded);
        var reader = (IGenerationSource)kit.Generations;
        var approved = Approve(kit, seeded, target, (await reader.ReadPairAsync(cancellation))!.Value);
        var stopAfterMarker = new SequenceOptions(AfterMarker: (_, _) => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck)));
        (await kit.RunAsync(seeded, target, approved.Bind(stopAfterMarker))).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Field(StateFields.CommitBegun).Should().Be(target.Id);

        kit.Generations.Rewrite = (side, _, real) => side == RecordSide.Src && real is { } current ? current with { RunId = "promoted" } : real;
        (await kit.Sequence.ResumeAsync(kit.Group, null, cancellation)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.Sequence.ResumeAsync(kit.Group, Recovery(kit), cancellation)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task An_expired_start_approval_cannot_resume_a_suspended_transition()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        var cancellation = TestContext.Current.CancellationToken;
        var approved = Approve(kit, seeded, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(cancellation))!.Value);
        var pause = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck)));
        (await kit.RunAsync(seeded, target, approved.Bind(pause))).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        kit.Time.Advance(TimeSpan.FromMinutes(1));
        kit.Trace.Clear();

        (await kit.Sequence.ResumeAsync(kit.Group, approved.Bind(new SequenceOptions()), cancellation)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        kit.Trace.Should().NotContain("dst:cmt").And.NotContain("dst:durable");
    }

    [Fact]
    public async Task An_approval_for_one_target_cannot_authorize_another_target()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        var differentTarget = target with { Id = MoveScripts.NewNonce() };
        var approved = Approve(kit, seeded, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(TestContext.Current.CancellationToken))!.Value);
        kit.Trace.Clear();

        (await kit.RunAsync(seeded, differentTarget, approved.Bind(new SequenceOptions()))).Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Trace.Should().NotContain("dst:transit");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_approval_cannot_be_reused_for_another_group_or_predecessor(bool groupChanged)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        var cancellation = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(cancellation))!.Value;
        var approved = Approve(kit, seeded, target, generations);
        var group = groupChanged ? kit.Group + "other" : kit.Group;
        var expected = StateExpectation.Holding(seeded.Ep, groupChanged ? seeded.Id : MoveScripts.NewNonce(), 1);
        kit.Trace.Clear();

        (await kit.Sequence.RunAsync(group, expected, target, approved.Bind(new SequenceOptions()), cancellation)).Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Trace.Should().NotContain("dst:transit");
    }

    [Fact]
    public async Task Approval_expiry_before_durable_can_be_recovered_with_a_new_gate()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        var cancellation = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(cancellation))!.Value;
        var approved = Approve(kit, seeded, target, generations);
        var options = new SequenceOptions(BeforeDurable: _ =>
        {
            kit.Time.Advance(TimeSpan.FromSeconds(6));
            return Task.FromResult<TransitionResult?>(null);
        });

        (await kit.RunAsync(seeded, target, approved.Bind(options))).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        kit.Trace.Should().NotContain("dst:durable");
        (await kit.Sequence.ResumeAsync(kit.Group, Recovery(kit), cancellation)).Outcome.Should().Be(TransitionOutcome.Completed);
    }

    [Fact]
    public async Task Source_promotion_during_commitbegin_leaves_the_marker_without_publishing()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var target = TwoServerKit.Target(seeded);
        var cancellation = TestContext.Current.CancellationToken;
        var approved = Approve(kit, seeded, target, (await ((IGenerationSource)kit.Generations).ReadPairAsync(cancellation))!.Value);
        kit.OnExec = step =>
        {
            if (step == "dst:cmt")
            {
                kit.Generations.Change(RecordSide.Src);
            }
        };

        (await kit.RunAsync(seeded, target, approved.Bind(new SequenceOptions()))).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        var pending = (await kit.ReadStateAsync())!;
        pending.Field(StateFields.CommitBegun).Should().Be(target.Id);
        pending.Durable.Should().BeFalse();
        kit.Trace.Should().NotContain("dst:durable");
    }

    [Theory]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(true, true, true)]
    public void A_verification_of_one_server_alone_does_not_cover_both(bool src, bool dst, bool expected)
    {
        RedisKey srcKey = "s";
        RedisKey dstKey = "d";
        var records = new List<(RecordSide, RedisKey)>();
        if (src)
        {
            records.Add((RecordSide.Src, srcKey));
        }

        if (dst)
        {
            records.Add((RecordSide.Dst, dstKey));
        }

        var final = new FinalVerification(records, default);

        final.Covers([srcKey], [dstKey]).Should().Be(expected);
    }

    [Fact]
    public void A_verification_does_not_cover_a_server_with_no_expected_record_or_a_record_it_missed()
    {
        RedisKey dstKey = "d";
        var dstOnly = new FinalVerification([(RecordSide.Dst, dstKey)], default);

        dstOnly.Covers([], [dstKey]).Should().BeFalse("both servers are required");
        new FinalVerification([(RecordSide.Src, "s1"), (RecordSide.Dst, dstKey)], default).Covers(["s1", "s2"], [dstKey]).Should().BeFalse("a record of the Src was not verified");
    }

    [Fact]
    public async Task A_generation_that_differs_at_the_recheck_repeats_the_commit_and_verification_and_then_completes()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var failedOver = false;

        // Reads of the Dst: 1 and 2 bracket the first verification, 3 is the recheck, which finds another generation.
        kit.Generations.Rewrite = (side, count, real) =>
        {
            if (side == RecordSide.Dst && count == 3 && real is { } g)
            {
                failedOver = true;
                return g with { RunId = g.RunId + "#failover" };
            }

            return real;
        };

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded, KeyMoveStates.Switching));

        failedOver.Should().BeTrue();
        result.Outcome.Should().Be(TransitionOutcome.Completed);
        kit.Trace.Count(t => t == "dst:ctlcommit").Should().Be(2, "the commit is sent again");
        kit.Trace.Count(t => t == "src:ctlcommit").Should().Be(2);
        kit.Trace.Count(t => t == "dst:durable").Should().Be(1);
        kit.Trace.IndexOf("dst:durable").Should().BeGreaterThan(kit.Trace.LastIndexOf("src:ctlcommit"), "DURABLE follows the second verification");
        kit.Generations.Reads(RecordSide.Dst).Should().Be(6, "the verification is bracketed and rechecked again");
        kit.Reports.Should().BeEmpty();
    }

    [Fact]
    public async Task An_unknown_generation_at_the_recheck_counts_as_a_mismatch()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        kit.Generations.Rewrite = (side, count, real) => side == RecordSide.Src && count == 3 ? null : real;

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded, KeyMoveStates.Switching));

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        kit.Trace.Count(t => t == "src:ctlcommit").Should().Be(2, "an unknown generation sent the sequence back");
        kit.Generations.Reads(RecordSide.Src).Should().Be(6);
    }

    [Fact]
    public async Task A_generation_that_stays_unreadable_ends_resumable_with_one_alert_and_never_writes_durable()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        kit.Generations.Unknown(RecordSide.Dst, true);

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded, KeyMoveStates.Switching));

        result.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        kit.Reports.Count(r => r.Kind == "barrier_stuck").Should().Be(1, "one alert for the attempt");
        kit.Trace.Should().NotContain("dst:durable");
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();

        kit.Generations.Unknown(RecordSide.Dst, false);
        (await kit.Sequence.ResumeAsync(kit.Group, null, TestContext.Current.CancellationToken)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_generation_that_differs_at_every_recheck_ends_resumable_with_one_alert_and_never_writes_durable()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        kit.Generations.Rewrite = (side, count, real) => side == RecordSide.Dst && count % 3 == 0 && real is { } g ? g with { RunId = g.RunId + "#" + count } : real;

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded, KeyMoveStates.Switching));

        result.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        kit.Reports.Count(r => r.Kind == "barrier_stuck").Should().Be(1);
        kit.Trace.Should().NotContain("dst:durable");
    }

    [Fact]
    public async Task A_generation_that_moves_during_the_verification_is_not_recorded()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        // The Src read before the verification differs from the one after it, in every round.
        kit.Generations.Rewrite = (side, count, real) => side == RecordSide.Src && count % 3 == 1 && real is { } g ? g with { RunId = g.RunId + "#" + count } : real;

        var result = await kit.RunAsync(seeded, TwoServerKit.Target(seeded, KeyMoveStates.Switching));

        result.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        kit.Sequence.LastFinal.Should().BeNull();
        kit.Trace.Should().NotContain("dst:durable");
    }

    [Fact]
    public async Task A_recheck_that_fails_after_the_certificate_was_written_leaves_a_certificate_that_grants_nothing()
    {
        const string token = "0123456789abcdef0123456789abcdef";
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var claim = NewClaim(kit);
        await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken);
        var target = TwoServerKit.Target(seeded, KeyMoveStates.Switching);
        var failOver = true;
        var options = new SequenceOptions(
            Release: $"{token}:{target.Ep}:S0",
            BeforeCommit: async ct => await claim.OpenAsync(kit.Group, token, restore: false, null, ct) == ClaimOutcome.Done ? null : new TransitionResult(TransitionOutcome.BarrierStuck),
            BeforeDurable: async ct =>
            {
                var certified = await claim.CertifyAsync(kit.Group, token, target.Ep, "S0", null, ct);

                // The Dst fails over after the certificate was written: the recheck that follows finds another generation.
                if (failOver)
                {
                    kit.Generations.Change(RecordSide.Dst);
                }

                return certified == ClaimOutcome.Failed ? new TransitionResult(TransitionOutcome.BarrierStuck) : null;
            });

        var result = await kit.RunAsync(seeded, target, options);

        result.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        await AssertUnpublishedCertificateAsync(kit, claim, token, target.Ep);

        // The certificate takes effect only with the DURABLE of the same identity.
        failOver = false;
        (await kit.Sequence.ResumeAsync(kit.Group, options, TestContext.Current.CancellationToken)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Release.Should().Be($"{token}:{target.Ep}:S0");
        (await claim.ReleaseIdleAsync(kit.Group, token, null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Done);
    }

    [Fact]
    public async Task The_operator_does_not_certify_a_claim_from_a_committed_record_while_the_state_is_not_published()
    {
        const string token = "0123456789abcdef0123456789abcdef";
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var claim = NewClaim(kit);
        await claim.PendAsync(kit.Group, token, "inst", null, TestContext.Current.CancellationToken);
        var target = TwoServerKit.Target(seeded, KeyMoveStates.Switching);
        var failOver = true;
        var down = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down);
        var added = false;
        var options = new SequenceOptions(
            Release: $"{token}:{target.Ep}:S0",
            BeforeCommit: OpenOnce(kit, claim, token),
            BeforeDurable: async ct =>
            {
                // The Src certificate is written, the mirror's is not (the Dst cannot be written), and the recheck then finds another Dst generation.
                if (!added)
                {
                    added = true;
                    kit.Cuts.Add(down);
                }

                await claim.CertifyAsync(kit.Group, token, target.Ep, "S0", null, ct);
                if (failOver)
                {
                    kit.Generations.Change(RecordSide.Dst);
                }

                return null;
            });
        (await kit.RunAsync(seeded, target, options)).Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        (await kit.RecordAsync(RecordSide.Src))["dur"].Should().Be("1", "the control record is committed");
        down.Lift();
        var operatorClaim = await AssertOperatorRefusesUnpublishedCertificateAsync(kit, token);

        // The DURABLE of the same identity publishes the state; only then may the operator settle the mirror that stayed certless.
        failOver = false;
        down = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Down);
        kit.Cuts.Add(down);
        (await kit.Sequence.ResumeAsync(kit.Group, options with { BeforeCommit = null }, TestContext.Current.CancellationToken)).Outcome.Should().Be(TransitionOutcome.Completed);
        down.Lift();
        (await operatorClaim.CertifyAsync("imd:" + kit.Group, $"open|{token}|inst|", "n", TestContext.Current.CancellationToken)).Should().Be(ClaimCommandOutcome.Done);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Publication_requires_a_live_exact_claim_reader(bool? bothOpen)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
        var approval = Approve(kit, prior, target, generations).Approval! with
        {
            ReadOpenClaims = bothOpen is { } open ? _ => Task.FromResult(open) : null,
        };

        var result = await kit.RunAsync(prior, target, new SequenceOptions { GateApproval = approval });

        var publishes = bothOpen == true;
        result.Outcome.Should().Be(publishes ? TransitionOutcome.Completed : TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Id.Should().Be(bothOpen is null ? prior.Id : target.Id);
        (await kit.ReadStateAsync())!.Durable.Should().Be(publishes || bothOpen is null);
        kit.Trace.Contains("dst:durable").Should().Be(publishes);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Copy_cannot_name_a_different_stored_predecessor(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: scripts));
        _ = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(kit.StateKey, [new HashEntry(StateFields.State, KeyMoveStates.Preparing), new HashEntry(StateFields.Direction, "fwd")]);
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior with { State = KeyMoveStates.Copied }, KeyMoveStates.Copying) with { NPop = 1 };

        (await kit.RunAsync(prior, target)).Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await kit.ReadStateAsync())!.Id.Should().Be(prior.Id);
    }

    [Fact]
    public async Task Recovery_refuses_a_pending_copy_that_names_copied_as_its_predecessor()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior with { State = KeyMoveStates.Copied, Direction = "fwd" }, KeyMoveStates.Copying) with { NPop = 1 };
        var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
        (await scripts.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.GatedTransit, target.Id);

        var result = await kit.ResumeAsync(kit.Group, null, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        result.Detail.Should().Be("the pending predecessor is invalid");
        kit.Trace.Should().NotContain("dst:durable");
    }

    [Theory]
    [InlineData(KeyMoveStates.Switching, 1, false)]
    [InlineData(KeyMoveStates.Copying, 0, false)]
    [InlineData(KeyMoveStates.Switching, 1, true)]
    [InlineData(KeyMoveStates.Copying, 0, true)]
    public async Task Gated_forward_stage_pairs_reject_malformed_population_on_entry_and_recovery(string stage, int population, bool resume)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        _ = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(kit.StateKey, [new HashEntry(StateFields.State, KeyMoveStates.Preparing), new HashEntry(StateFields.Direction, "fwd")]);
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior, stage) with { NPop = population };
        var ct = TestContext.Current.CancellationToken;
        if (resume)
        {
            var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
            (await scripts.TransitAsync(kit.StateKey, StateExpectation.Holding(prior.Ep, prior.Id, 1), target)).Should().Be(MoveScripts.Written);
        }

        var result = resume
            ? await kit.Sequence.ResumeAsync(kit.Group, null, ct)
            : await kit.Sequence.RunAsync(kit.Group, StateExpectation.Holding(prior.Ep, prior.Id, 1), target, null, ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Trace.Should().BeEmpty();
        (await kit.ReadStateAsync())!.Id.Should().Be(resume ? target.Id : prior.Id);
        (await kit.ReadStateAsync())!.Durable.Should().Be(!resume);
    }

    [Theory]
    [InlineData(KeyMoveStates.Copied, "fwd", 1, KeyMoveStates.Done, "none", 1, false)]
    [InlineData(KeyMoveStates.Copied, "fwd", 1, KeyMoveStates.Done, "rev", 1, false)]
    [InlineData(KeyMoveStates.Preparing, "fwd", 0, KeyMoveStates.Switching, "none", 0, false)]
    [InlineData(KeyMoveStates.Preparing, "fwd", 0, KeyMoveStates.Copying, "rev", 1, false)]
    [InlineData(KeyMoveStates.Off, "none", 0, KeyMoveStates.Preparing, "rev", 0, false)]
    [InlineData(KeyMoveStates.Copied, "fwd", 1, KeyMoveStates.Done, "none", 1, true)]
    [InlineData(KeyMoveStates.Preparing, "fwd", 0, KeyMoveStates.Copying, "rev", 1, true)]
    public async Task A_gated_stage_pair_with_the_wrong_direction_is_refused_before_any_write(
        string from, string fromDirection, int fromPopulation, string to, string direction, int population, bool resume)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        _ = await kit.SeedAsync();
        await kit.RawDst.HashSetAsync(kit.StateKey,
        [
            new HashEntry(StateFields.State, from),
            new HashEntry(StateFields.Direction, fromDirection),
            new HashEntry(StateFields.NPop, fromPopulation),
        ]);
        var prior = (await kit.ReadStateAsync())!;
        var target = TwoServerKit.Target(prior, to, direction) with { NPop = population };
        var expected = StateExpectation.Holding(prior.Ep, prior.Id, 1);
        if (resume)
        {
            var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
            (await scripts.TransitAsync(kit.StateKey, expected, target)).Should().Be(MoveScripts.Written);
        }

        var ct = TestContext.Current.CancellationToken;
        var result = resume
            ? await kit.Sequence.ResumeAsync(kit.Group, null, ct)
            : await kit.Sequence.RunAsync(kit.Group, expected, target, null, ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Trace.Should().BeEmpty();
        var stored = (await kit.ReadStateAsync())!;
        stored.Id.Should().Be(resume ? target.Id : prior.Id);
        stored.Durable.Should().Be(!resume);
    }

    [Fact]
    public async Task Abandon_ignores_a_carried_gate_approval()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
        var approval = Approve(kit, prior, target, generations);
        var stop = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.BarrierStuck)));
        (await kit.RunAsync(prior, target, approval.Bind(stop))).Outcome.Should().Be(TransitionOutcome.BarrierStuck);

        var abandoned = await kit.Sequence.AbandonAsync(kit.Group, false, 3, approval.Bind(new SequenceOptions()), ct);

        abandoned.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Off);
    }

    [Fact]
    public async Task A_backward_wall_clock_step_cannot_extend_gate_approval()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
        var approval = Approve(kit, prior, target, generations);
        kit.Time.Advance(TimeSpan.FromSeconds(6));
        kit.Time.StepUtc(TimeSpan.FromMinutes(-1));

        var result = await kit.RunAsync(prior, target, approval.Bind(new SequenceOptions()));

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Trace.Should().NotContain("dst:transit");
    }

    [Fact]
    public async Task Repeated_promotions_can_refresh_gate_evidence_only_once_in_a_retry_episode()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var read = (IGenerationSource)kit.Generations;
        var generations = (await read.ReadPairAsync(ct))!.Value;
        var refreshes = 0;
        var options = new SequenceOptions(BeforeDurable: _ =>
        {
            kit.Generations.Change(RecordSide.Src);
            return Task.FromResult<TransitionResult?>(null);
        })
        {
            RecheckInstanceGate = async (group, pending, cancellationToken) =>
            {
                refreshes++;
                var pair = (await read.ReadPairAsync(cancellationToken))!.Value;
                return new InstanceGateDecision([], InstanceGateApproval.ForPending(group, pending, pair, kit.Time.GetUtcNow().AddSeconds(6), kit.Time, TimeSpan.FromSeconds(2))
                    with { ReadOpenClaims = _ => Task.FromResult(true) });
            },
        };

        var result = await kit.RunAsync(prior, target, Approve(kit, prior, target, generations).Bind(options));

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        refreshes.Should().Be(1);
        kit.Trace.Should().NotContain("dst:durable");
    }

    [Fact]
    public async Task A_resumed_transition_that_its_gate_refuses_names_the_gates_and_their_reasons()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var prior = await kit.SeedAsync();
        var target = TwoServerKit.Target(prior);
        var ct = TestContext.Current.CancellationToken;
        var held = await kit.RunAsync(prior, target, new SequenceOptions(BeforeDurable: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.BarrierStuck))));
        held.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        var refusing = new SequenceOptions
        {
            RecheckInstanceGate = (_, _, _) => Task.FromResult(new InstanceGateDecision(
                [new GateFailure("start.node_list", "view_changed:stable=3s/240s"), new GateFailure("instance.broadcast_durability", "dst:wait_or_aof_unavailable:c1")])),
        };

        var result = await kit.ResumeAsync(kit.Group, refusing, ct);

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        result.Detail.Should().Be("the pending transition needs current gate evidence: start.node_list:view_changed:stable=3s/240s,instance.broadcast_durability:dst:wait_or_aof_unavailable:c1");

        // The time a view has been stable changes on every pass, so it is no part of the key of the alert.
        StartGates.WithoutTiming("transition.barrier:" + result.Detail).Should().Be(
            "transition.barrier:the pending transition needs current gate evidence: start.node_list:view_changed,instance.broadcast_durability:dst:wait_or_aof_unavailable:c1");
    }

    [Fact]
    public async Task A_transition_without_destination_barrier_admin_refuses_before_writing()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstAllowsAdmin: false));
        var prior = await kit.SeedAsync();

        var target = TwoServerKit.Target(prior);
        var generation = new ServerGeneration("test", "test");
        var approval = Approve(kit, prior, target, new GenerationPair(generation, generation));
        var result = await kit.RunAsync(prior, target, approval.Bind(new SequenceOptions()));

        result.Detail.Should().Be("destination_barrier_admin_required");
        kit.Trace.Should().BeEmpty();
        (await kit.ReadStateAsync())!.Id.Should().Be(prior.Id);
    }

    // The sequence currently refuses the two-copy exit. Exercise the close guards at the state writer.
    private static async Task<bool> ApplyGatedCloseAsync(TwoServerKit kit, StateRecord prior, StateTarget target, InstanceGateApproval approval, bool durable)
    {
        var expected = StateExpectation.Holding(prior.Ep, prior.Id, 1);
        if (durable)
        {
            var scripts = new MoveScripts(kit.RawDst, useScripts: true, kit.DstCapabilities.Version);
            (await scripts.TransitAsync(kit.StateKey, expected, target)).Should().Be(MoveScripts.Written);
        }

        var time = await kit.DstState.ReadOwnerTimeAsync(TestContext.Current.CancellationToken);
        var gate = approval.ForWrite(time!.Value)!;
        var operation = durable
            ? MoveScripts.DurableOp(kit.StateKey, target.Id, string.Empty, null, gate: gate)
            : MoveScripts.TransitOp(kit.StateKey, expected, target, null, bindPredecessor: true, gate: gate);
        return (await kit.DstState.RunAsync(operation, wayBack: false)).Code == MoveScripts.Written;
    }

    private static InstanceGateDecision Approve(TwoServerKit kit, StateRecord prior, StateTarget target, GenerationPair generations) =>
        new([], InstanceGateApproval.ForTarget(kit.Group, prior, target, generations, kit.Time.GetUtcNow().AddSeconds(6), kit.Time, TimeSpan.FromSeconds(2)) with { ReadOpenClaims = _ => Task.FromResult(true) });

    private static SequenceOptions Recovery(TwoServerKit kit) => new()
    {
        RecheckInstanceGate = async (group, pending, ct) =>
        {
            var current = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
            return new InstanceGateDecision([], InstanceGateApproval.ForPending(group, pending, current, kit.Time.GetUtcNow().AddSeconds(6), kit.Time, TimeSpan.FromSeconds(2)) with { ReadOpenClaims = _ => Task.FromResult(true) });
        },
    };

    // Later commit attempts run with the Dst unavailable.
    private static Func<CancellationToken, Task<TransitionResult?>> OpenOnce(TwoServerKit kit, InstanceMoveClaim claim, string token)
    {
        var opened = false;
        return async ct =>
        {
            if (opened)
            {
                return null;
            }

            opened = true;
            return await claim.OpenAsync(kit.Group, token, restore: false, null, ct) == ClaimOutcome.Done ? null : new TransitionResult(TransitionOutcome.BarrierStuck);
        };
    }

    private static InstanceMoveClaim NewClaim(TwoServerKit kit) =>
        new InstanceMoveClaim(
            kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities),
            kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities),
            kit.Generations,
            kit.Time,
            kit.Options,
            _ => true,
            null);

    private static async Task AssertUnpublishedCertificateAsync(TwoServerKit kit, InstanceMoveClaim claim, string token, long ep)
    {
        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeFalse("DURABLE is never written after a failed recheck");
        state.Release.Should().BeEmpty("the release certificate of the state is written by DURABLE only");
        var claimKey = kit.Placement.Claim(RecordSide.Src).Key;
        var src = ClaimGrammar.Parse((await kit.RawSrc.HashGetAsync(claimKey, "im:" + kit.Group)).ToString());
        var dst = ClaimGrammar.Parse((await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString());
        src.Cert.Should().Be($"{ep}:S0", "the certificate was written");
        new[] { src, dst }.Should().OnlyContain(v => v.Status == ClaimGrammar.Open && v.IsLive, "a certificate does not end the claim: admission still sees a live move");
        (await claim.StatusAsync(kit.Group, token, TestContext.Current.CancellationToken)).Should().Be(ClaimStatus.Open);

        // No claim step takes the certificate as release: another group's move is still refused.
        var other = NewClaim(kit);
        (await other.PendAsync(kit.Group + "x", "fedcba9876543210fedcba9876543210", "inst", null, TestContext.Current.CancellationToken)).Should().Be(ClaimOutcome.Refused);
    }

    private static async Task<ClaimOperator> AssertOperatorRefusesUnpublishedCertificateAsync(TwoServerKit kit, string token)
    {
        var mirrorKey = kit.Placement.Claim(RecordSide.Dst).Key;
        var operatorClaim = new ClaimOperator(kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities), new KitEvidence(kit));
        var shown = $"open|{token}|inst|";

        (await operatorClaim.CertifyAsync("imd:" + kit.Group, shown, "n", TestContext.Current.CancellationToken)).Should().Be(ClaimCommandOutcome.NoEvidence, "a committed record is not a published state");
        (await kit.RawDst.HashGetAsync(mirrorKey, "imd:" + kit.Group)).ToString().Should().Be(shown);
        return operatorClaim;
    }

    private sealed class KitEvidence(TwoServerKit kit) : IClaimEvidence
    {
        public async Task<ClaimTerminal?> ReadTerminalAsync(string group, CancellationToken cancellationToken)
        {
            var record = await kit.RecordAsync(RecordSide.Src);
            if (!record.TryGetValue("dur", out var durable) || durable != "1")
            {
                return null;
            }

            var state = await kit.ReadStateAsync();
            return new ClaimTerminal(long.Parse(record["ep"], System.Globalization.CultureInfo.InvariantCulture), Swept: false, state is { Durable: true } && state.Id == record["id"] ? state.Release : null);
        }

        public Task<bool> ShowsTerminalAsync(string group, CancellationToken cancellationToken) => Task.FromResult(true);

        public Task<bool> RemovableAsync(string group, CancellationToken cancellationToken) => Task.FromResult(false);
    }
}
