using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoverTests
{
    [Fact]
    public async Task The_sweep_deletes_every_l_then_confirms_then_retires_the_records_then_stores_lswept_and_keeps_n()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        var a = kit.LibraryPrefix + "a";
        var b = kit.LibraryPrefix + "b";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, a), "old-a");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, b), "old-b");
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, a), "n-a");
        await SeedFencesAsync(kit, a);
        var run = Run(kit);
        var sweeper = Sweeper(kit, run);

        var steps = await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Swept);

        var passes = steps.Where(step => step.Ended is not null).Select(step => step.Ended!).ToList();
        passes.Should().ContainSingle().Which.Should().Be(new InstanceMoverPass(Confirming: false, Counted: true, Restarts: 0, Moved: 2, Failed: 0));
        steps[^1].Certificate!.StateId.Should().Be(state.Id);
        (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, a))).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, b))).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, a))).Should().Be((RedisValue)"n-a");
        (await RecordsLeftAsync(kit, a)).Should().Be(0, "lswept comes after the move's records are retired on both instances");
        run.Reports.Select(report => report.Kind).Should().Contain(InstanceSweeper.SweptAlert);
        (await sweeper.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Stopped(InstanceMover.StateStop));
    }

    [Fact]
    public async Task The_sweep_deletes_a_source_hash_and_keeps_its_destination_copy()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        var hash = kit.LibraryPrefix + "h";
        await kit.RawSrc.HashSetAsync(Data(kit, RecordSide.Src, hash), "f", "old");
        await kit.RawDst.HashSetAsync(Data(kit, RecordSide.Dst, hash), "f", "new");
        var run = Run(kit, scans: [new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.String), new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.Hash)]);
        var sweeper = Sweeper(kit, run);

        var steps = await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Swept);

        steps.Where(step => step.Ended is not null).Should().ContainSingle().Which.Ended!.Moved.Should().Be(1);
        (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, hash))).Should().BeFalse();
        (await kit.RawDst.HashGetAsync(Data(kit, RecordSide.Dst, hash), "f")).Should().Be((RedisValue)"new");
    }

    // The sweep of an instance move reuses the instance mover, whose scans are the standard patterns of the move, so an in-place key that a start tolerated lies outside it.
    [Fact]
    public async Task The_sweep_to_completion_leaves_a_tolerated_leftover_on_the_source_with_its_expiry()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        var a = kit.LibraryPrefix + "a";
        const string leftover = "legacy:orders:42";
        const string leftoverHash = "legacy:orders:43";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, a), "old-a");
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, a), "n-a");
        await kit.RawSrc.StringSetAsync(leftover, "old", TimeSpan.FromHours(1));
        await kit.RawSrc.HashSetAsync(leftoverHash, "f", "old");
        await kit.RawSrc.KeyExpireAsync(leftoverHash, TimeSpan.FromHours(1));
        await SeedFencesAsync(kit, a);
        var run = Run(kit, scans: [new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.String), new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.Hash)]);
        var sweeper = Sweeper(kit, run);

        var steps = await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Swept);

        steps.Where(step => step.Ended is not null).Should().ContainSingle().Which.Ended!.Moved.Should().Be(1, "only the owned key is swept");
        (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, a))).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(leftover)).Should().Be((RedisValue)"old");
        (await kit.RawSrc.HashGetAsync(leftoverHash, "f")).Should().Be((RedisValue)"old");
        (await kit.RawSrc.KeyTimeToLiveAsync(leftover)).Should().NotBeNull();
        (await kit.RawSrc.KeyTimeToLiveAsync(leftoverHash)).Should().NotBeNull();
        (await kit.RawDst.KeyExistsAsync(leftover)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(leftoverHash)).Should().BeFalse();
    }

    // An unclaimed leftover lies under the data affix, yet no scan of the move matches it, so the sweep leaves it on the source.
    [Fact]
    public async Task The_sweep_to_completion_leaves_a_tolerated_unclaimed_leftover_under_the_data_affix_on_the_source_with_its_expiry()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        var a = kit.LibraryPrefix + "a";
        var leftover = Data(kit, RecordSide.Src, kit.LibraryPrefix + "orphan:1");
        var leftoverHash = Data(kit, RecordSide.Src, kit.LibraryPrefix + "orphan:2");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, a), "old-a");
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, a), "n-a");
        await kit.RawSrc.StringSetAsync(leftover, "old", TimeSpan.FromHours(1));
        await kit.RawSrc.HashSetAsync(leftoverHash, "f", "old");
        await kit.RawSrc.KeyExpireAsync(leftoverHash, TimeSpan.FromHours(1));
        await SeedFencesAsync(kit, a);
        var run = Run(kit, scans: [new MoveScan(kit.LibraryPrefix + "a*", KeyMoveKind.String), new MoveScan(kit.LibraryPrefix + "a*", KeyMoveKind.Hash)]);
        var sweeper = Sweeper(kit, run);

        var steps = await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Swept);

        steps.Where(step => step.Ended is not null).Should().ContainSingle().Which.Ended!.Moved.Should().Be(1, "only the owned key is swept");
        (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, a))).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(leftover)).Should().Be((RedisValue)"old");
        (await kit.RawSrc.HashGetAsync(leftoverHash, "f")).Should().Be((RedisValue)"old");
        (await kit.RawSrc.KeyTimeToLiveAsync(leftover)).Should().NotBeNull("the sweep never touched the expiry");
        (await kit.RawSrc.KeyTimeToLiveAsync(leftoverHash)).Should().NotBeNull();
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "orphan:1"))).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "orphan:2"))).Should().BeFalse();
    }

    [Theory]
    [InlineData("held")]
    [InlineData("reverse")]
    [InlineData("fence")]
    public async Task The_sweep_stores_nothing_under_a_hold_another_direction_or_a_lost_lease(string refusal)
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "a"), "old-a");
        var fence = new LeaseFence(kit.LibraryPrefix + "fence", "mine");
        await kit.RawDst.StringSetAsync(fence.Key, refusal == "fence" ? "another" : "mine");
        if (refusal == "held")
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "operator");
        }

        var run = Run(kit, readState: refusal == "reverse" ? async () => (await kit.ReadStateAsync())! with { Direction = MoverPasses.Reverse } : null);
        var sweeper = Sweeper(kit, run, fence);

        var step = refusal == "fence" ? (await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Waiting))[^1] : await sweeper.RunOnceAsync(Ct);

        step.Should().Be(refusal switch
        {
            "held" => InstanceMoverStep.Waiting(InstanceMover.HeldWait),
            "reverse" => InstanceMoverStep.Stopped(InstanceMover.StateStop),
            _ => InstanceMoverStep.Waiting(InstanceSweeper.NotStoredWait),
        });
        (await kit.ReadStateAsync())!.Swept.Should().NotBe(state.Id);
        (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "a"))).Should().Be(refusal != "fence");
    }

    [Fact]
    public async Task A_drained_copy_passes_through_the_sweeper_untouched()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "a", "v-a");
        var run = Run(kit);

        var steps = await SweepUntilAsync(kit, Sweeper(kit, run), InstanceMoverStepKind.Drained);

        steps[^1].Certificate!.StateId.Should().Be(state.Id);
        (await kit.ReadStateAsync())!.Swept.Should().BeEmpty();
    }

    [Fact]
    public async Task A_src_failover_during_the_sweep_brings_l_back_as_rolled_and_lswept_waits_for_the_repair()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        var a = kit.LibraryPrefix + "a";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, a), "old-a");
        var beforeSweep = await ImageAsync(kit, RecordSide.Src, a);
        var run = Run(kit);
        var sweeper = Sweeper(kit, run);
        (await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.PassEnded))[^1].Ended!.Moved.Should().Be(1);

        // The source fails over to an image from before the sweep's delete, which the destination already witnessed.
        await beforeSweep();
        kit.Generations.Change(RecordSide.Src);
        kit.Views.Changes.Observe(RecordSide.Src);
        var failed = await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.PassEnded);

        failed[^1].Ended!.Failed.Should().Be(1);
        run.Reports.Where(report => report.Kind == InstanceMover.RestartedAlert).Select(report => report.Detail)
            .Should().Equal($"{kit.Group}:{InstanceMover.ConnectionRestart}", $"{kit.Group}:{InstanceMover.RolledRestart}");
        run.Rolls.Count(kit.Group, RecordSide.Src).Should().Be(1);
        (await kit.ReadStateAsync())!.Swept.Should().NotBe(state.Id);

        // The leader's repair flushes the rolled copy and the witness the destination held for it.
        await kit.RawSrc.KeyDeleteAsync([Data(kit, RecordSide.Src, a), Records(kit, RecordSide.Src, a).Effect.Tokens]);
        await kit.RawDst.KeyDeleteAsync(Records(kit, RecordSide.Dst, a).PeerWitnesses);
        await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Swept);

        (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, a))).Should().BeFalse();
    }

    [Fact]
    public async Task A_dst_failover_that_loses_the_witness_of_a_delete_has_the_leader_witness_it_again_before_it_retires_and_stores_lswept()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        var a = kit.LibraryPrefix + "a";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, a), "old-a");
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, a), "n-a");
        await SeedFencesAsync(kit, a);
        var beforeSweep = await ImageAsync(kit, RecordSide.Dst, a);
        var run = Run(kit);
        var sweeper = Sweeper(kit, run);
        await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.PassEnded);

        // The destination fails over to an image from before it witnessed the delete. No scan can see it: L is gone on the source.
        await beforeSweep();
        kit.Generations.Change(RecordSide.Dst);
        kit.Views.Changes.Observe(RecordSide.Dst);
        (await kit.RawDst.KeyExistsAsync(Records(kit, RecordSide.Dst, a).PeerWitnesses)).Should().BeFalse();
        await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Swept);

        // The settle witnesses the delete again before the records are retired, so lswept stands on a pass that saw every token on both instances.
        (await RecordsLeftAsync(kit, a)).Should().Be(0);
        (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        run.Reports.Should().Contain((InstanceMover.RestartedAlert, $"{kit.Group}:{InstanceMover.ConnectionRestart}"));
        (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, a))).Should().Be((RedisValue)"n-a");
    }

    [Fact]
    public async Task A_src_rollback_that_loses_only_the_token_of_a_delete_refuses_lswept_until_the_repair()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        var a = kit.LibraryPrefix + "a";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, a), "old-a");
        var run = Run(kit);
        var sweeper = Sweeper(kit, run);
        await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.PassEnded);

        // The source loses the token of the delete but not the delete: no scan finds L, and only the witness pass sees the roll.
        await kit.RawSrc.KeyDeleteAsync(Records(kit, RecordSide.Src, a).Effect.Tokens);
        var waited = await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Waiting);

        waited[^1].Should().Be(InstanceMoverStep.Waiting(InstanceSweeper.UnverifiedWait));
        run.Reports.Should().Contain((InstanceSweeper.UnverifiedAlert, kit.Group));
        (await kit.ReadStateAsync())!.Swept.Should().NotBe(state.Id);

        // The leader's repair clears the witness the destination held for the lost token.
        await kit.RawDst.KeyDeleteAsync(Records(kit, RecordSide.Dst, a).PeerWitnesses);
        await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Swept);

        (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
    }

    [Theory]
    [InlineData("before")]
    [InlineData("during")]
    public async Task A_hold_set_after_the_mover_step_or_during_the_settle_pass_stops_lswept(string when)
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "a"), "old-a");
        var run = Run(kit);
        var asked = 0;
        var sweeper = Sweeper(
            kit,
            run,
            readState: async () =>
            {
                if (when == "before")
                {
                    await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "operator");
                }

                return await kit.ReadStateAsync();
            },
            holdsLease: () =>
            {
                asked++;
                if (when == "during")
                {
                    kit.RawDst.HashSet(kit.StateKey, StateFields.HoldAuto, "auto");
                }

                return true;
            });

        (await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Waiting))[^1].Should().Be(InstanceMoverStep.Waiting(InstanceMover.HeldWait));

        asked.Should().Match(count => when == "before" ? count == 0 : count > 0, "a hold seen before the settle pass skips it");
        (await kit.ReadStateAsync())!.Swept.Should().NotBe(state.Id);
        run.Reports.Select(report => report.Kind).Should().NotContain(InstanceSweeper.SweptAlert);
    }

    [Fact]
    public async Task A_certificate_for_another_state_id_is_stale_and_stores_nothing()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "a"), "old-a");
        var run = Run(kit);
        var sweeper = Sweeper(kit, run, readState: async () => (await kit.ReadStateAsync())! with { Id = "id-after-a-repair", Swept = string.Empty });

        (await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Waiting))[^1].Should().Be(InstanceMoverStep.Waiting(InstanceSweeper.StaleWait));

        (await kit.ReadStateAsync())!.Swept.Should().NotBe(state.Id);
    }

    [Fact]
    public async Task A_lease_lost_during_the_settle_pass_reports_unverified_and_stores_nothing()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "a"), "old-a");
        var run = Run(kit);
        var sweeper = Sweeper(kit, run, holdsLease: () => false);

        (await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Waiting))[^1].Should().Be(InstanceMoverStep.Waiting(InstanceSweeper.UnverifiedWait));

        run.Reports.Should().Contain((InstanceSweeper.UnverifiedAlert, kit.Group));
        (await kit.ReadStateAsync())!.Swept.Should().NotBe(state.Id);
    }

    [Fact]
    public async Task A_dst_failover_that_loses_lswept_reopens_the_sweep_and_lswept_is_stored_again()
    {
        await using var kit = await OpenDoneAsync();
        var state = await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "a"), "old-a");
        await SeedFencesAsync(kit, kit.LibraryPrefix + "a");
        var run = Run(kit);
        var sweeper = Sweeper(kit, run);
        await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Swept);

        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.Swept);
        run.Mover.Reset();
        var again = await SweepUntilAsync(kit, sweeper, InstanceMoverStepKind.Swept);

        again.Where(step => step.Ended is not null).Should().OnlyContain(step => step.Ended!.Moved == 0, "nothing is left to sweep");
        (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        (await RecordsLeftAsync(kit, kit.LibraryPrefix + "a")).Should().Be(0, "the reopened sweep finds no records to retire and stores lswept again");
    }

    // A capture's fence on each instance, which the completion must retire with the key's evidence.
    private static async Task SeedFencesAsync(TwoServerKit kit, string logical)
    {
        await kit.RawSrc.StringSetAsync(Records(kit, RecordSide.Src, logical).Effect.Fence, "fence", TimeSpan.FromHours(1));
        await kit.RawDst.StringSetAsync(Records(kit, RecordSide.Dst, logical).Effect.Fence, "fence", TimeSpan.FromHours(1));
    }

    // The witness evidence, fence, index and checkpoint records of one key that remain on either instance.
    private static async Task<long> RecordsLeftAsync(TwoServerKit kit, string logical)
    {
        var left = 0L;
        foreach (var (side, database) in new[] { (RecordSide.Src, kit.RawSrc), (RecordSide.Dst, kit.RawDst) })
        {
            var names = kit.Placement.Names(side);
            var records = Records(kit, side, logical);
            left += await database.KeyExistsAsync(
            [
                records.Effect.Tokens, records.PeerWitnesses, records.TokenDigest, records.PeerDigest, records.Proven, records.Effect.Fence,
                names.WitnessIndex(kit.Group, 0), names.WitnessShardKey(kit.Group, 0, "checkpoint"),
            ]);
        }

        return left;
    }

    private static InstanceSweeper Sweeper(
        TwoServerKit kit, MoverRun run, LeaseFence? fence = null, Func<Task<StateRecord?>>? readState = null, Func<bool>? holdsLease = null) => new(
        kit.Group,
        run.Mover,
        run.Witnesses,
        kit.Generations,
        readState is null ? async _ => await kit.ReadStateAsync() : _ => readState(),
        new InstanceSweepStore(kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst"), kit.StateKey, fence, holdsLease ?? (() => true), (kind, detail) => run.Reports.Add((kind, detail))));

    // Drives the sweeper until a step of the kind, and checks that lswept stays absent before a swept step.
    private static async Task<List<InstanceMoverStep>> SweepUntilAsync(TwoServerKit kit, InstanceSweeper sweeper, InstanceMoverStepKind kind)
    {
        var steps = new List<InstanceMoverStep>();
        for (var i = 0; i < MaxSteps; i++)
        {
            var step = await sweeper.RunOnceAsync(Ct);
            steps.Add(step);
            if (step.Kind == kind)
            {
                return steps;
            }

            step.Kind.Should().NotBe(InstanceMoverStepKind.Stopped);
            var state = (await kit.ReadStateAsync())!;
            state.Swept.Should().NotBe(state.Id, "lswept comes only with the swept step");
        }

        throw new InvalidOperationException($"No {kind} step after {MaxSteps} steps.");
    }

    // The close to done is gated by approvals the kit does not run, so the test sets the stage directly on the state and on both control records.
    private async Task<TwoServerKit> OpenDoneAsync()
    {
        var kit = await OpenAsync(scripts: true);
        try
        {
            foreach (var (database, key) in new[] { (kit.RawDst, kit.StateKey), (kit.RawSrc, kit.SrcRecord), (kit.RawDst, kit.DstRecord) })
            {
                await database.HashSetAsync(key, StateFields.State, KeyMoveStates.Done);
            }

            var done = (await kit.ReadStateAsync())!;
            done.Should().Match<StateRecord>(state => state.State == KeyMoveStates.Done && state.Durable && state.MoveId != null);
            return kit;
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }
}
