using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Tests taking the router group's move claim at the start, releasing it into off, and the operator abandoning a closed group from done, using a fake claim.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverClaimTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Ten = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task X1_of_a_router_group_takes_the_claim_pend_before_TRANSIT_and_open_before_COMMIT_and_stores_the_token_and_the_descriptor()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();

        var preparing = await kit.StepUntilAsync("S1");

        kit.Claim.Calls.Should().Equal("pend:rt", "open");
        preparing.Claim.Should().NotBeEmpty();
        preparing.Move.Should().Be("rt");
    }

    [Fact]
    public async Task An_instance_group_takes_no_claim_while_a_fresh_node_cannot_read_an_instance_claim()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Facts.Instance = true;
        kit.Fleet.Nodes[1].InstanceClaim = false;
        await kit.PrepareAsync();

        for (var step = 0; step < 3; step++)
        {
            await kit.StepAsync();
        }

        kit.Claim.Calls.Should().BeEmpty();
        kit.Claim.Acquired.Should().BeEmpty("no token is taken for a claim that cannot be pended");
        kit.Alerts.Should().Contain(("start_blocked", "start.instance_claim:n2"));
        (await kit.StateAsync()).State.Should().Be("S0");
    }

    [Fact]
    public async Task An_instance_group_whose_nodes_all_read_the_instance_claim_still_takes_no_claim_without_its_gates()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Facts.Instance = true;
        await kit.PrepareAsync();

        for (var step = 0; step < 3; step++)
        {
            await kit.StepAsync();
        }

        kit.Claim.Calls.Should().BeEmpty();
        kit.Alerts.Should().Contain(("instance_gate_refused", "instance.gates:unavailable"));
        kit.Alerts.Should().NotContain(alert => alert.Detail.StartsWith("start.instance_claim", StringComparison.Ordinal));
        (await kit.StateAsync()).State.Should().Be("S0");
    }

    [Fact]
    public async Task X1_takes_the_token_from_the_claim_before_the_pend_and_the_transit_clears_a_stored_pending_token()
    {
        const string stored = "0123456789abcdef0123456789abcdef";
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        kit.Claim.AcquiredToken = stored;
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.PendToken, stored);
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.PendUncertain, "1");

        var preparing = await kit.StepUntilAsync("S1");

        kit.Claim.Acquired.Should().NotBeEmpty().And.OnlyContain(t => t == stored);
        preparing.Claim.Should().Be(stored, "the state carries the token the claim handed out");
        (await kit.Kit.Db.HashExistsAsync(kit.Kit.StateKey, StateFields.PendToken)).Should().BeFalse("the TRANSIT that binds the claim ends the acquisition");
        (await kit.Kit.Db.HashExistsAsync(kit.Kit.StateKey, StateFields.PendUncertain)).Should().BeFalse("the mark goes with the token");
    }

    [Fact]
    public async Task X1_guards_the_commit_marker_with_the_claim_on_the_first_run_and_on_every_resume_until_the_mirror_is_repaired()
    {
        MarkerProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new MarkerProbeSequence(inner));
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        kit.Claim.GuardBlocks = true;

        for (var step = 0; step < 4; step++)
        {
            await kit.StepAsync(Ten);
        }

        var stuck = await kit.StateAsync();
        stuck.Should().Match<StateRecord>(s => s.State == "S1" && !s.Durable, "the guard stopped the transition after TRANSIT");
        probe!.Blocked.Should().StartWith("run").And.Contain("resume", "the resumed transition is guarded as well");
        kit.Claim.Guarded.Should().NotBeEmpty().And.OnlyContain(g => g.Token == stuck.Claim && g.Marker != null);

        kit.Claim.GuardBlocks = false;
        (await kit.StepUntilAsync("S1", advance: Ten)).Durable.Should().BeTrue("after the repair the guard lets the marker stand");
    }

    [Fact]
    public async Task A_claim_on_another_primary_than_the_state_blocks_the_start_before_the_token_or_pend()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        kit.Claim.PrimarySplit = true;

        await kit.StepAsync();

        var stored = await kit.StateAsync();
        stored.State.Should().Be("S0");
        stored.Field(StateFields.Blocked).Should().Be("start_blocked:start.claim_available:claim_primary_split");
        kit.Claim.Acquired.Should().BeEmpty();
        kit.Claim.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task A_refused_pend_starts_nothing_and_a_refused_open_abandons_X1_and_releases_the_pending_claim_idle_with_no_certificate()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        kit.Claim.Pend = ClaimOutcome.Refused;
        await kit.StepAsync();
        (await kit.StateAsync()).State.Should().Be("S0");
        kit.Alerts.Should().Contain(("start_blocked", "start.claim_available:claim_held"));
        (await kit.StateAsync()).Field(StateFields.Blocked).Should().Be("start_blocked:start.claim_available:claim_held");
        kit.Claim.Calls.Should().Equal("pend:rt");

        kit.Claim.Pend = ClaimOutcome.Done;
        kit.Claim.Open = ClaimOutcome.Refused;
        kit.Claim.Calls.Clear();
        var outcome = await kit.StepAsync();

        outcome!.Plan.Spec!.Code.Should().Be("X1");
        var after = await kit.StateAsync();
        after.Should().Match<StateRecord>(s => s.State == "S0" && s.Durable);
        kit.Claim.Calls.Should().Equal("pend:rt", "open", "idle");
        after.Claim.Should().BeEmpty("a claim that never opened has no certificate and its token is dropped");
        after.Release.Should().BeEmpty();
    }

    [Fact]
    public async Task The_driver_refuses_to_abandon_a_mixed_claim_and_reports_the_disagreement()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        var off = await kit.PrepareAsync();
        var target = StateKit.TargetFrom(off, KeyMoveStates.Preparing, "fwd", 0) with { Claim = MoveScripts.NewNonce() };
        var options = new SequenceOptions(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck)));
        var ct = TestContext.Current.CancellationToken;
        await kit.Kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(off), target, options, ct);
        kit.Fleet.All(n => n.Fl = 0);
        kit.Claim.ForcedStatus = ClaimStatus.Mixed;

        var outcome = await kit.StepAsync();

        outcome!.Plan.Kind.Should().Be(StepKind.Abandon);
        var current = await kit.StateAsync();
        current.Id.Should().Be(target.Id);
        current.Durable.Should().BeFalse();
        current.Field(StateFields.Blocked).Should().Contain("the instance claim records disagree");
    }

    [Fact]
    public async Task X1_does_not_attempt_a_claim_until_the_standard_keyspace_gate_passes()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        kit.Data.Standard = 1;

        await kit.StepAsync();

        (await kit.StateAsync()).Field(StateFields.Blocked).Should().Contain("start.standard_empty");
        kit.Claim.Calls.Should().BeEmpty();

        kit.Data.Standard = 0;
        await kit.StepUntilAsync("S1");

        kit.Claim.Calls.Should().Equal("pend:rt", "open");
    }

    [Fact]
    public async Task X6_into_S0_certifies_the_claim_before_DURABLE_copies_the_certificate_into_the_state_and_releases_idle_after()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        var preparing = await kit.StepUntilAsync("S1");
        kit.Fleet.Nodes[0].Fl = 2;
        kit.Claim.Calls.Clear();

        var off = await kit.StepUntilAsync("S0", "none", advance: Ten);

        kit.Claim.Calls.Should().Equal("cert:S0", "idle");
        off.Release.Should().Be($"{preparing.Claim}:{off.Ep}:S0");
    }

    [Fact]
    public async Task A_claim_that_cannot_be_certified_holds_the_transition_into_S0_and_it_is_retried()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Fleet.Nodes[0].Fl = 2;
        kit.Claim.Certify = ClaimOutcome.Failed;

        for (var n = 0; n < 14; n++)
        {
            await kit.StepAsync(Ten);
        }

        (await kit.StateAsync()).Durable.Should().BeFalse("DURABLE is not written without the certificate");
        kit.Claim.Certify = ClaimOutcome.Done;
        await kit.StepUntilAsync("S0", "none", advance: Ten);
    }

    [Fact]
    public async Task A_group_without_a_claim_never_calls_the_claim()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Fleet.Nodes[0].Fl = 2;
        await kit.StepUntilAsync("S0", "none", advance: Ten);

        kit.Claim.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task The_abandon_of_a_done_group_flips_to_S0_waits_for_every_ack_and_recycle_then_purges_and_releases_the_claim()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Facts.AcceptRefill = true;
        using var exceptions = new KeyMoveMeterRecorder(KeyMoveTelemetry.ExceptionOperationsInstrument, kit.Group);
        var doneState = await ToDoneAsync(kit);
        kit.Claim.Calls.Clear();

        (await kit.Commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);
        var flipped = await kit.StepUntilAsync("S0", "none");
        flipped.Should().Match<StateRecord>(s => s.NPop == 0 && s.Ep > doneState.Ep && s.Field(StateFields.ColdStart) == doneState.Claim);

        for (var n = 0; n < 4; n++)
        {
            await kit.StepAsync();
        }

        kit.Data.Calls.Should().NotContain("purge_l", "no pod has recycled its connections after the flip");
        kit.Alerts.Should().Contain(a => a.Code == "stage_pending" && a.Detail.StartsWith("recycle:", StringComparison.Ordinal));
        kit.Fleet.All(n => n.Recycles = true);
        kit.Data.Calls.Clear();

        await kit.StepAsync();

        kit.Data.Calls.Should().Equal("purge_n", "purge_l");
        kit.Data.Guards.Should().OnlyContain(g => g.Revalidate == null && g.Id == flipped.Id, "the purge after an abandon runs under the off state and asks nothing of a start");
        kit.Claim.Calls.Should().Equal("cert:S0", "idle");
        var done = await kit.StateAsync();
        done.Field(StateFields.ColdStart).Should().BeEmpty();
        done.Release.Should().Be($"{doneState.Claim}:{flipped.Ep}:S0");
        kit.Alerts.Should().ContainSingle(a => a.Code == "abandon_started" && a.Detail == ApprovalKinds.Abandon);
        exceptions.Measured.Should().ContainSingle().Which.Tags["operation"].Should().Be(ApprovalKinds.Abandon);
    }

    [Fact]
    public async Task The_abandon_reopens_the_claim_first_when_the_sweep_already_stored_lswept()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Facts.AcceptRefill = true;
        var done = await ToDoneAsync(kit);
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, done.Id, [(StateFields.Swept, done.Id)], []);
        kit.Claim.Calls.Clear();
        await kit.Commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None);

        await kit.StepUntilAsync("S0", "none");

        kit.Claim.Calls.Should().Equal("reopen");
    }

    [Fact]
    public async Task A_claim_that_cannot_be_reopened_stops_the_abandon_before_the_flip()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Facts.AcceptRefill = true;
        var done = await ToDoneAsync(kit);
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, done.Id, [(StateFields.Swept, done.Id)], []);
        kit.Claim.Reopen = ClaimOutcome.Refused;
        await kit.Commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None);

        await kit.StepAsync();

        (await kit.StateAsync()).State.Should().Be("S5");
        kit.Alerts.Should().Contain(a => a.Code == "abandon_refused");
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_stored_abandon_of_a_done_instance_move_group_is_cleared_with_one_alert_and_the_group_stays_done(bool approved, bool marked)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Facts.AcceptRefill = true;
        var done = await ToDoneAsync(kit);
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, done.Id, [(StateFields.Swept, done.Id)], []);

        // Stored by a build that does not treat the group as an instance move.
        if (approved)
        {
            (await kit.Commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);
        }

        if (marked)
        {
            await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, done.Id, [(StateFields.ColdStart, done.Claim)], []);
        }

        kit.Facts.Instance = true;
        kit.Claim.Reopen = ClaimOutcome.Failed;
        kit.Claim.Calls.Clear();

        await kit.StepAsync();

        var cleared = await kit.StateAsync();
        Approval.Of(cleared, ApprovalKinds.Abandon).Should().BeNull();
        cleared.Field(StateFields.ColdStart).Should().BeEmpty();

        await kit.StepAsync(TimeSpan.FromMinutes(2));
        await kit.StepAsync();

        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S5" && s.Ep == done.Ep && s.Id == done.Id);
        kit.Alerts.Should().ContainSingle(a => a.Code == "abandon_marker_cleared");
        kit.Alerts.Should().NotContain(a => a.Code == "abandon_refused");
        kit.Claim.Calls.Should().NotContain("reopen");
    }

    [Fact]
    public async Task An_instance_move_group_an_older_leader_flipped_off_still_purges_releases_the_claim_and_clears_the_marker()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Facts.AcceptRefill = true;
        var done = await ToDoneAsync(kit);

        // The older leader does not treat the group as an instance move, so it abandons it.
        await kit.Commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None);
        var flipped = await kit.StepUntilAsync("S0", "none");
        flipped.Field(StateFields.ColdStart).Should().Be(done.Claim);
        kit.Facts.Instance = true;
        kit.Fleet.All(n => n.Recycles = true);
        kit.Data.Calls.Clear();
        kit.Claim.Calls.Clear();

        await kit.StepAsync();

        kit.Data.Calls.Should().Equal("purge_n", "purge_l");
        kit.Claim.Calls.Should().Equal("cert:S0", "idle");
        var recovered = await kit.StateAsync();
        recovered.Field(StateFields.ColdStart).Should().BeEmpty();
        recovered.Release.Should().Be($"{done.Claim}:{flipped.Ep}:S0");
    }

    [Fact]
    public async Task A_cold_start_flip_of_a_claim_that_binds_publication_waits_for_the_claim_guard()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Facts.AcceptRefill = true;
        kit.Claim.BindsPublication = true;
        var done = await ToDoneAsync(kit);
        kit.Claim.Calls.Clear();
        kit.Claim.Guarded.Clear();
        kit.Claim.GuardBlocks = true;
        await kit.Commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None);

        for (var step = 0; step < 3; step++)
        {
            await kit.StepAsync(Ten);
        }

        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S0" && !s.Durable, "the guard holds the flip and every resume of it after its marker");
        kit.Claim.Calls.Should().Contain("reopen", "an unswept claim is checked again before the flip");
        kit.Claim.Guarded.Should().HaveCountGreaterThan(1).And.OnlyContain(g => g.Token == done.Claim && g.Marker != null);
        kit.Claim.Calls.Count(c => c == "reopen").Should().BeGreaterThan(1, "a resume has no reopen of its own, so it reopens before its guard");

        kit.Claim.Calls.Clear();
        kit.Claim.GuardBlocks = false;

        // The reopen left the claim open, which a resume reads before it decides to release.
        kit.Claim.ForcedStatus = ClaimStatus.Open;
        var flipped = await kit.StepUntilAsync("S0", "none", advance: Ten);

        flipped.Field(StateFields.ColdStart).Should().NotBeEmpty("the purge after the flip has not run");
        kit.Claim.Calls.Should().NotContain("idle", "the claim stays open until the purge after the flip");
    }

    [Fact]
    public async Task A_group_with_a_cache_that_does_not_accept_a_refill_is_never_abandoned()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        var done = await ToDoneAsync(kit);
        await kit.Commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None);

        for (var n = 0; n < 3; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S5" && s.Ep == done.Ep);
        kit.Alerts.Should().Contain(a => a.Code == "abandon_refused");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_abandon_of_X1_certifies_an_open_claim_and_only_releases_a_pending_one(bool open)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        var off = await kit.StateAsync();
        var target = StateKit.TargetFrom(off, "S1", "fwd", 0) with { Claim = "tok", Move = "rt", MoveId = off.Ep + 1 };
        await kit.Kit.Scripts.TransitAsync(kit.Kit.StateKey, StateKit.Expecting(off), target);
        kit.Claim.ForcedStatus = open ? ClaimStatus.Open : ClaimStatus.Pending;
        kit.Fleet.Nodes[0].Fl = 2;

        var outcome = await kit.StepAsync();

        outcome!.Plan.Kind.Should().Be(StepKind.Abandon);
        var after = await kit.StateAsync();
        after.Should().Match<StateRecord>(s => s.State == "S0" && s.Durable);
        if (open)
        {
            kit.Claim.Calls.Should().Equal("cert:S0", "idle");
            after.Release.Should().Be($"tok:{after.Ep}:S0");
            after.Claim.Should().Be("tok");
        }
        else
        {
            kit.Claim.Calls.Should().Equal("idle");
            after.Release.Should().BeEmpty();
            after.Claim.Should().BeEmpty();
        }
    }

    [Fact]
    public async Task Every_claim_call_carries_the_lease_fence()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        var key = kit.Kit.Names.Lead(kit.Group);
        var lease = new LeaderLease(kit.Kit.Scripts, key, kit.Kit.Options, kit.Kit.Time);
        await lease.TryHoldAsync();
        kit.Fence = lease.Fence;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Fleet.Nodes[0].Fl = 2;
        await kit.StepUntilAsync("S0", "none", advance: Ten);

        kit.Claim.Calls.Should().NotBeEmpty();
        kit.Claim.Fences.Should().OnlyContain(f => f == lease.Fence);
        await kit.Kit.Db.KeyDeleteAsync(key);
    }

    private static async Task<StateRecord> ToDoneAsync(DriverKit kit)
    {
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        await kit.StepUntilAsync("S4");
        return await kit.StepUntilAsync("S5", advance: TimeSpan.FromSeconds(30));
    }
}
