using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// One leader pass on the state it read: a new leader compares with the generations stored in the state, or else with the baselines it could read.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMovePassTests(TwoServerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_baseline_that_could_not_be_read_ends_the_pass_and_the_next_pass_reads_it_again()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        var src = (await kit.Generations.ReadAsync(RecordSide.Src, Ct))!.Value;
        var baselines = Substitute.For<IAdmissionBaselines>();
        baselines.ReadSrcAsync(default!, Ct).ReturnsForAnyArgs(Task.FromResult<AdmissionBaseline?>(new AdmissionBaseline(src, "t1")));
        baselines.ReadDstAsync(default!, Ct).ReturnsForAnyArgs(
            Task.FromException<AdmissionBaseline?>(new TimeoutException("the baseline read timed out")),
            Task.FromResult<AdmissionBaseline?>(new AdmissionBaseline(new ServerGeneration("gone", "gone"), "t1")));
        await using var pass = Pass(kit, baselines);

        (await pass.RunAsync(kit.Group, state, fence, Ct)).Should().Be(InstancePassOutcome.Unseeded);
        (await pass.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct)).Should().Be(InstancePassOutcome.Written);

        (await kit.ReadStateAsync())!.HoldAuto.Should().Be("failure:dst:generation");
    }

    [Fact]
    public async Task A_malformed_baseline_seeds_nothing_and_the_pass_goes_on()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        await kit.RawDst.StringSetAsync(kit.Placement.Names(RecordSide.Dst).Baseline(TwoServerKit.App, "dst"), "malformed");
        await using var pass = Pass(kit, rk.Baselines);

        (await pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct)).Should().Be(InstancePassOutcome.Unchanged);
    }

    [Fact]
    public async Task A_failover_seen_under_a_hold_of_another_cause_still_counts_for_the_next_leader()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        await using (var first = Pass(kit, rk.Baselines))
        {
            await first.RunAsync(kit.Group, state, fence, Ct);
            kit.Generations.Change(RecordSide.Src);
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldAuto, "contract_broken:c1");
            (await first.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct)).Should().Be(InstancePassOutcome.Unchanged);
        }

        // The upkeep already moved the baseline to the new generation.
        var now = (await kit.Generations.ReadAsync(RecordSide.Src, Ct))!.Value;
        await rk.SeedBaselineAsync("src", new AdmissionBaseline(now, InstanceRecoveryKit.Token));
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.HoldAuto);
        await using var next = Pass(kit, rk.Baselines);

        await next.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct);

        (await kit.ReadStateAsync())!.HoldAuto.Should().Be("failure:src:generation");
    }

    [Fact]
    public async Task A_group_that_stopped_moving_closes_its_pause()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        await using var pass = Pass(kit, rk.Baselines);
        await pass.RunAsync(kit.Group, state, fence, Ct);
        pass.Kept.Should().Be(1);

        await pass.RunAsync(kit.Group, state with { State = KeyMoveStates.Done }, fence, Ct);

        pass.Kept.Should().Be(0);
    }

    // A move started by its first transition carries a move id, which the pause stores its generations under.
    private static async Task<StateRecord> MoveAsync(InstanceRecoveryKit rk)
    {
        var moved = await rk.MoveToS1Async();
        await rk.Kit.RawDst.HashSetAsync(rk.Kit.StateKey, StateFields.MoveId, moved.Ep);
        return (await rk.Kit.ReadStateAsync())!;
    }

    private static async Task<LeaseFence> FenceAsync(TwoServerKit kit)
    {
        var fence = new LeaseFence(kit.Placement.Lead(kit.Group).Key, MoveScripts.NewNonce());
        await kit.RawDst.StringSetAsync(fence.Key, fence.Token);
        return fence;
    }

    private static InstanceMovePass Pass(TwoServerKit kit, IAdmissionBaselines baselines) =>
        new(new InstanceMovePassParts(
            kit.Placement,
            kit.DstCapabilities.MoveScriptsOn(kit.Views.Destination, "dst"),
            kit.Generations,
            new InstanceRollWatch(),
            baselines,
            _ => Substitute.For<IStateTopology>(),
            _ => false,
            _ => true,
            _ => new InstanceMovePauseSettings(),
            kit.Time));
}
