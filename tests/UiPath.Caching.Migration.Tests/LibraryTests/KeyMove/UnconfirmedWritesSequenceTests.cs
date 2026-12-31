using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.StageDriverReplicaModeTests;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>A move held because a confirmed side stopped answering, and the ways out of it.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class UnconfirmedWritesSequenceTests(TwoServerFixture fixture)
{
    [Fact]
    public async Task A_held_move_goes_on_after_the_command()
    {
        await using var run = await RunAsync(fixture);
        await HoldAsync(run);

        (await run.AcceptUnconfirmedWritesAsync(RecordSide.Dst)).Should().BeTrue();

        (await run.StepAsync())!.Result!.Outcome.Should().Be(TransitionOutcome.Completed);
        (await run.Kit.ReadStateAsync())!.Durable.Should().BeTrue();
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("unconfirmed");
        InstanceNodeTests.Alerts(run.AlertList, "replica_unconfirmed").Should().ContainSingle().Which.Detail.Should().StartWith("dst: operator alice ");
    }

    [Theory]
    [InlineData("Src")]
    [InlineData("Dst")]
    public async Task The_leader_lets_a_held_move_go_on_with_the_primary_only(string lost)
    {
        await using var run = await RunAsync(fixture);
        var side = Enum.Parse<RecordSide>(lost);
        await HoldAsync(run, side);
        run.ProbeAnswers.Clear();

        (await run.StepAsync(renew: true))!.Result!.Outcome.Should().Be(TransitionOutcome.Completed);

        (await run.ModeAsync(side)).Should().Be("unconfirmed");
        InstanceNodeTests.Alerts(run.AlertList, "replica_unconfirmed").Should().ContainSingle().Which.Detail
            .Should().StartWith($"{lost.ToLowerInvariant()}: no replica answered for ").And.EndWith("a failover can lose its last writes");
        var waits = run.ControlWaits.Count(waited => waited == side);

        await run.StepAsync();

        run.ControlWaits.Count(waited => waited == side).Should().Be(waits, "a lowered side is not waited for");
        InstanceNodeTests.Alerts(run.AlertList, "replica_unconfirmed").Should().ContainSingle();
    }

    // Each step takes 31 s, and the lease lasts 30 s without its loop.
    [Theory]
    [InlineData(true, false, "unconfirmed")]
    [InlineData(true, true, "unconfirmed")]
    [InlineData(false, false, "confirmed")]
    public async Task A_new_connection_keeps_the_count_and_a_lease_taken_again_starts_it_again(bool renew, bool rewire, string mode)
    {
        await using var run = await RunAsync(fixture);
        await run.StartAsync();
        run.Answers[RecordSide.Dst] = 0;

        for (var step = 0; step < 3; step++)
        {
            (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
            await run.StepAsync(renew: renew);
            if (rewire)
            {
                await run.RewireAsync();
            }
        }

        (await run.ModeAsync(RecordSide.Dst)).Should().Be(mode, string.Join(" | ", run.AlertList.Select(alert => alert.Code + " " + alert.Detail)));
    }

    // The token stays the same, so only the term of the lease tells that another leader may have had an answer.
    [Fact]
    public async Task A_lease_that_is_lost_and_taken_again_while_the_leader_reads_what_moves_lowers_nothing()
    {
        await using var run = await RunAsync(fixture, new TwoServerKit.KitOptions(WitnessHooks: true));
        await run.StartAsync();
        run.Answers[RecordSide.Dst] = 0;
        await run.StepAsync(renew: true);
        await run.StepAsync(renew: true);
        var retaken = 0;

        // The state is read again right after the proof of the pass.
        run.ProbeAnswers[RecordSide.Dst] = _ =>
        {
            Interlocked.CompareExchange(ref retaken, 1, 0);
            return 0;
        };
        run.Kit.BeforeHashGetAllOf = (_, key) =>
        {
            if (key == run.Kit.StateKey && Interlocked.CompareExchange(ref retaken, 2, 1) == 1)
            {
                run.LoseAndTakeLeaseAsync().GetAwaiter().GetResult();
            }
        };
        await run.StepAsync(renew: true);

        retaken.Should().Be(2);
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
    }

    [Fact]
    public async Task With_open_writes_the_side_is_lowered_after_a_longer_wait_and_an_answer_ends_it()
    {
        await using var run = await RunAsync(fixture);
        await run.StartAsync();

        // Each step takes 31 s. The replica answers again before the minute is over, and is lost once more.
        foreach (var (answer, mode) in new[] { (0L, "confirmed"), (0L, "confirmed"), (1L, "confirmed"), (0L, "confirmed"), (0L, "confirmed"), (0L, "unconfirmed") })
        {
            run.Answers[RecordSide.Dst] = answer;
            await run.StepAsync(renew: true);
            (await run.ModeAsync(RecordSide.Dst)).Should().Be(mode);
        }

        (await run.ModeAsync(RecordSide.Src)).Should().Be("confirmed");
        InstanceNodeTests.Alerts(run.AlertList, "replica_unconfirmed").Should().ContainSingle().Which.Detail.Should().StartWith("dst: no replica answered for 62 s");
    }

    [Theory]
    [InlineData(KeyMoveInstance.Source, "Src", "Dst")]
    [InlineData(KeyMoveInstance.Destination, "Dst", "Src")]
    public async Task The_public_operation_lowers_the_named_instance(KeyMoveInstance instance, string lowered, string kept)
    {
        await using var run = await RunAsync(fixture);
        await run.StartAsync();

        (await run.Operations.AcceptUnconfirmedWritesAsync(
            instance, KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.UnconfirmedWrites)!, "alice", TestContext.Current.CancellationToken)).Should().BeTrue();

        (await run.ModeAsync(Enum.Parse<RecordSide>(lowered))).Should().Be("unconfirmed");
        (await run.ModeAsync(Enum.Parse<RecordSide>(kept))).Should().Be("confirmed");
    }

    [Fact]
    public async Task A_held_move_goes_on_by_itself_when_the_replica_answers_again()
    {
        await using var run = await RunAsync(fixture);
        await HoldAsync(run);

        run.Answers[RecordSide.Dst] = 1;

        (await run.StepAsync())!.Result!.Outcome.Should().Be(TransitionOutcome.Completed);
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
    }

    [Fact]
    public async Task Before_the_marker_the_command_also_lowers_the_approved_mode()
    {
        await using var run = await RunAsync(fixture);
        run.FailOpenReads = true;
        await run.StartAsync();
        run.FailOpenReads = false;
        var pending = (await run.Kit.ReadStateAsync())!;
        pending.UncommittedApprovedModes.Should().Be((ReplicaMode.Confirmed, ReplicaMode.Confirmed));
        run.Answers[RecordSide.Dst] = 0;

        (await run.AcceptUnconfirmedWritesAsync(RecordSide.Dst)).Should().BeTrue();

        (await run.Kit.ReadStateAsync())!.UncommittedApprovedModes.Should().Be((ReplicaMode.Confirmed, ReplicaMode.Unconfirmed));
        InstanceNodeTests.Alerts(run.AlertList, "replica_unconfirmed").Should().ContainSingle("the two writes of one command are told once");
        await run.StepsAsync();
        (await run.Kit.ReadStateAsync())!.Durable.Should().BeTrue();
        (await run.ModeAsync(RecordSide.Src)).Should().Be("confirmed");
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("unconfirmed");
    }

    [Fact]
    public async Task The_command_stores_a_mode_that_was_lost()
    {
        await using var run = await RunAsync(fixture);
        await HoldAsync(run);
        await run.DeleteModeAsync(RecordSide.Dst);

        (await run.AcceptUnconfirmedWritesAsync(RecordSide.Dst)).Should().BeTrue();

        (await run.ModeAsync(RecordSide.Dst)).Should().Be("unconfirmed");
        (await run.StepAsync())!.Result!.Outcome.Should().Be(TransitionOutcome.Completed);
    }

    // The start completes with both sides confirmed, one side then stops answering right after the check before the next stage, and the nodes get ready for the next step, which makes it a transition.
    private static async Task HoldAsync(Run run, RecordSide side = RecordSide.Dst)
    {
        await run.StartAsync();
        (await run.Kit.ReadStateAsync())!.Durable.Should().BeTrue();
        run.ProbeAnswers[side] = _ => 1;
        run.Answers[side] = 0;
        await run.ReadyForNextStepAsync();

        (await run.StepAsync())!.Result!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        InstanceNodeTests.Alerts(run.AlertList, "barrier_stuck").Should().NotBeEmpty();
    }
}
