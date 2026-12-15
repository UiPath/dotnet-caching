using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A flip of the flag while a transition is in flight: abandoned before the commit, completed after it, and the operator's SkipBarrier.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverFlipTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Ten = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task A_flip_back_before_the_commit_abandons_the_transition_to_the_last_committed_state_at_once()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        var preparing = await kit.StepUntilAsync("S1");
        var inFlight = await TransitOnlyAsync(kit, preparing, "S3", "fwd", 1);
        kit.Fleet.Nodes[0].Fl = 2;

        var outcome = await kit.StepAsync();

        outcome!.Plan.Kind.Should().Be(StepKind.Abandon);
        outcome.Result!.Outcome.Should().Be(TransitionOutcome.Completed);
        var after = await kit.StateAsync();
        after.Should().Match<StateRecord>(s => s.State == "S1" && s.Direction == "fwd" && s.Durable && s.Ep > inFlight.Ep && s.NPop == 0);
    }

    [Fact]
    public async Task A_flip_after_the_commit_completes_the_transition_first_and_reads_the_flag_again_from_the_new_state()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        var preparing = await kit.StepUntilAsync("S1");
        var target = StateKit.TargetFrom(preparing, "S3", "fwd", 1);
        (await kit.Kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(preparing), target, null, CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.Completed);

        // The commit marker of the state is lost in a failover while the records show dur=1: the commit began.
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, [new HashEntry("dur", "0"), new HashEntry("prev", StateRecord.FormatPrev(preparing.State, preparing.Direction, preparing.NPop, preparing.Ep, preparing.Id))]);
        kit.Fleet.All(n => n.Fl = 2);

        (await kit.StepAsync(Ten))!.Plan.Kind.Should().Be(StepKind.None, "the commit began, so the leader neither abandons nor hurries");
        var outcome = await kit.StepAsync();

        outcome!.Plan.Kind.Should().Be(StepKind.Resume);
        var after = await kit.StateAsync();
        after.Should().Match<StateRecord>(s => s.State == "S3" && s.Id == target.Id && s.Durable, "the transition is completed and the flag is read again from the new state");
    }

    [Fact]
    public async Task X7_in_flight_is_abandoned_when_the_flag_is_raised_before_the_commit()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        var copied = await ToCopiedAsync(kit);
        var inFlight = await TransitOnlyAsync(kit, copied, "S1", "rev", 1);
        kit.Fleet.All(n => n.Fl = 4);

        var outcome = await kit.StepAsync();

        outcome!.Plan.Kind.Should().Be(StepKind.Abandon);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S4" && s.Direction == "fwd" && s.Durable && s.Ep > inFlight.Ep);
    }

    [Fact]
    public async Task A_transition_still_asked_is_resumed_only_after_DurRetry()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        var preparing = await kit.StepUntilAsync("S1");
        var inFlight = await TransitOnlyAsync(kit, preparing, "S3", "fwd", 1);

        (await kit.StepAsync(TimeSpan.FromSeconds(9)))!.Plan.Kind.Should().Be(StepKind.None);
        (await kit.StepAsync(TimeSpan.FromSeconds(1)))!.Plan.Kind.Should().Be(StepKind.None, "nine seconds have passed since the leader first saw it");
        (await kit.StateAsync()).Durable.Should().BeFalse();

        var outcome = await kit.StepAsync();

        outcome!.Plan.Kind.Should().Be(StepKind.Resume);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.Id == inFlight.Id && s.Durable);
    }

    [Theory]
    [InlineData("flag", null)]
    [InlineData("readers", "close.in_place_readers:n2")]
    [InlineData("stale", "close.node_readiness:stale:n2")]
    public async Task X5_is_abandoned_when_the_adverts_fail_a_recheck_before_commit(string change, string? gate)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        using var overrides = new KeyMoveMeterRecorder(KeyMoveTelemetry.GateOverridesInstrument, kit.Group);
        var copied = await ToCopiedAsync(kit);
        for (var n = 0; n < 4; n++)
        {
            await kit.StepAsync(TimeSpan.FromSeconds(30));
        }

        (await kit.StateAsync()).State.Should().Be("S4", "the views have shown 5 for 90 seconds, short of CloseConfirm");
        kit.Fleet.AfterReads(1, () =>
        {
            var node = kit.Fleet.Nodes[1];
            switch (change)
            {
                case "flag":
                    node.Fl = 4;
                    break;
                case "readers":
                    node.Readers = false;
                    break;
                case "stale":
                    node.Age = kit.Options.AdvertFresh + TimeSpan.FromTicks(1);
                    break;
            }
        });

        var outcome = await kit.StepAsync(TimeSpan.FromSeconds(30));

        outcome!.Plan.Spec!.Code.Should().Be("X5");
        var after = await kit.StateAsync();
        after.Should().Match<StateRecord>(s => s.State == "S4" && s.Durable && s.Ep > copied.Ep);
        after.Field(StateFields.DoneAt).Should().BeEmpty();
        overrides.Measured.Should().BeEmpty();
        if (gate is not null)
        {
            kit.Alerts.Should().Contain(("close_pending", gate));
        }
    }

    [Fact]
    public async Task A_stuck_forward_transition_resumes_only_when_the_barrier_confirms()
    {
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromMilliseconds(50), EvictionPolicy = "noeviction" };
        await using var kit = await DriverKit.CreateAsync(fixture, state: options);
        kit.Kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");
        kit.Kit.Topology.Wait = (_, _) => 0;
        await kit.PrepareAsync();

        var first = await kit.StepAsync(TimeSpan.FromSeconds(10));
        first!.Result!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        var blocked = await kit.StateAsync();
        blocked.Durable.Should().BeFalse();
        blocked.Field(StateFields.Blocked).Should().Contain("transition.barrier");
        kit.Alerts.Should().Contain(a => a.Code == "stage_pending" && a.Detail.StartsWith("transition.barrier:", StringComparison.Ordinal));
        var retried = await kit.StepAsync(TimeSpan.FromSeconds(10));
        retried!.Result!.Outcome.Should().Be(TransitionOutcome.BarrierStuck, "the leader retries and the barrier still fails");

        var state = await kit.StateAsync();
        var stale = new Approval("skip_barrier", state.Identity, string.Empty, "op", "old confirmation");
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [("appr:skip_barrier", stale.Encode())], []);
        (await kit.StepAsync(TimeSpan.FromSeconds(10)))!.Result!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);

        kit.Kit.Topology.Wait = (_, _) => 1;
        var completed = await kit.StepAsync();

        completed!.Result.Should().Be(new TransitionResult(TransitionOutcome.Completed));
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S1" && s.Durable);
        (await kit.StateAsync()).Field(StateFields.Blocked).Should().BeEmpty();
    }

    [Fact]
    public async Task The_flag_back_abandons_a_transition_that_waits_at_a_failed_barrier_with_the_barriers_skipped()
    {
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromMilliseconds(50), EvictionPolicy = "noeviction" };
        await using var kit = await DriverKit.CreateAsync(fixture, state: options);
        kit.Kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");
        kit.Kit.Topology.Wait = (_, _) => 0;
        await kit.PrepareAsync();
        (await kit.StepAsync(TimeSpan.FromSeconds(10)))!.Result!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        kit.Fleet.All(n => n.Fl = 2);

        var outcome = await kit.StepAsync();

        outcome!.Plan.Kind.Should().Be(StepKind.Abandon);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S0" && s.Durable);
    }

    [Fact]
    public async Task A_driver_whose_lease_was_taken_over_is_refused_by_the_server_even_while_it_still_believes_it_leads()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        var key = kit.Kit.Names.Lead(kit.Group);
        var old = new LeaderLease(kit.Kit.Scripts, key, kit.Kit.Options, kit.Kit.Time);
        (await old.TryHoldAsync()).Should().BeTrue();
        kit.Fence = old.Fence;
        await kit.StepUntilAsync("S1");

        // Another node takes the lease over while the first one is paused.
        await kit.Kit.Db.KeyDeleteAsync(key);
        var next = new LeaderLease(kit.Kit.Scripts, key, kit.Kit.Options, kit.Kit.Time);
        (await next.TryHoldAsync()).Should().BeTrue();
        var before = await kit.StateAsync();
        kit.HoldsLease.Should().BeTrue();

        var outcome = await kit.StepAsync();

        outcome!.Result!.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.Id == before.Id && s.Durable);

        kit.Fence = next.Fence;
        await kit.StepUntilAsync("S3");
        await kit.Kit.Db.KeyDeleteAsync(key);
    }

    [Fact]
    public async Task The_leader_stores_allAck_and_clears_the_automatic_hold_under_its_fence_and_a_stale_fence_changes_neither()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        var key = kit.Kit.Names.Lead(kit.Group);
        var lease = new LeaderLease(kit.Kit.Scripts, key, kit.Kit.Options, kit.Kit.Time);
        await lease.TryHoldAsync();
        kit.Fence = lease.Fence;
        var preparing = await kit.StepUntilAsync("S1");
        await kit.Commands.HoldAsync(kit.Group, "pause");
        await kit.Kit.Store.SetHoldAsync(kit.Group, HoldKind.Automatic, "no_km:n9");

        kit.Fence = new LeaseFence(key, "stale");
        await kit.StepAsync();
        var refused = await kit.StateAsync();
        refused.AllAck.Should().NotBe(preparing.Id);
        refused.HoldAuto.Should().Be("no_km:n9");

        kit.Fence = lease.Fence;
        await kit.StepAsync();
        var done = await kit.StateAsync();
        done.AllAck.Should().Be(preparing.Id);
        done.HoldAuto.Should().BeEmpty();
        await kit.Kit.Db.KeyDeleteAsync(key);
    }

    private static async Task<StateRecord> ToCopiedAsync(DriverKit kit)
    {
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        return await kit.StepUntilAsync("S4");
    }

    // Writes only the TRANSIT step of a transition: the state at dur=0 and no control record.
    private static async Task<StateRecord> TransitOnlyAsync(DriverKit kit, StateRecord from, string state, string direction, int nPop)
    {
        var target = StateKit.TargetFrom(from, state, direction, nPop);
        (await kit.Kit.Scripts.TransitAsync(kit.Kit.StateKey, StateKit.Expecting(from), target)).Should().Be(MoveScripts.Written);
        return await kit.StateAsync();
    }
}
