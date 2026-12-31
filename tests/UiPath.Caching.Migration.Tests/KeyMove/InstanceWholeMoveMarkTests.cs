using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.InstanceMoveEndToEndTests;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>The same moves between servers whose failovers only the mark shows, and a failover that leaves a server without a replica for longer than the quiet time.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceWholeMoveMarkTests() : InstanceWholeMoveTests(TwoServerFixture.ByMark())
{
    private const int StepsWithoutReplica = 60;
    private const int RoundsAfterReplica = 3;
    private const int Keys = 4;

    // Ten seconds each. The hold lasts five minutes.
    private const int RoundsWithoutReplica = 33;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // The server comes back as another process with older data, as the replica that was cut off would, and has no replica until the old primary is back.
    // Any second failure in the hour would stop the move for an operator, so a move that goes on shows that the return of the replica is none.
    [Theory]
    [InlineData(true, KeyMoveStates.Preparing)]
    [InlineData(false, KeyMoveStates.Preparing)]
    [InlineData(true, KeyMoveStates.Copying)]
    [InlineData(false, KeyMoveStates.Copying)]
    [InlineData(true, KeyMoveStates.Copied)]
    [InlineData(false, KeyMoveStates.Copied)]
    public async Task A_failover_that_loses_writes_and_leaves_no_replica_holds_the_move_as_one_failure_and_it_goes_on_with_the_primary_only(bool source, string stage)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas != "0", "Only a server with a replica can lose one.");
        var settings = new Dictionary<string, string> { ["KeyMove:Pause:FailureLimit"] = "2" };
        await using var fleet = await InstanceMoveFleet.StartAsync(TwoServerFixture.ByMark(), new InstanceMoveFleet.FleetOptions { UnsetReplicaCount = true, RouterSettings = settings });
        var keys = Enumerable.Range(0, Keys).Select(i => $"items:cut:{i}").ToArray();
        await WriteKeysAsync(fleet, keys, "old");
        var at = Array.FindIndex(Forward, step => step.Stage == stage);
        await fleet.SetFlagAsync(Forward[0].Flag);
        await fleet.StampDryRunAsync();
        foreach (var (next, flag) in Forward[..(at + 1)])
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(next);
        }

        await WriteKeysAsync(fleet, keys, "saved");
        var endpoint = source ? TwoServerFixture.Src! : TwoServerFixture.Dst!;
        var replica = await InstanceMoveFleet.ReplicaOfAsync(endpoint);
        var attach = await InstanceMoveFleet.DetachReplicaAsync(endpoint);
        var (target, targetFlag) = at + 1 < Forward.Length ? Forward[at + 1] : (KeyMoveStates.Done, 5);
        var wrong = new List<string>();
        var holds = new List<string>();
        await fleet.WhileMarkedAsync(LoseAndGoOnAsync());

        holds[0].Should().NotBeEmpty("the failover holds the move at once");
        // The witness can see the older data a pass before the new generation is read.
        var side = source ? "src" : "dst";
        holds.Where(hold => hold.Length > 0).Distinct().Should().ContainSingle(fleet.Diagnostics()).Which.Should().BeOneOf($"failure:{side}:generation", $"failure:{side}:rolled");

        // Before the copy the source has the only value, so its loss is that of an application without a move.
        if (!source || stage != KeyMoveStates.Preparing)
        {
            wrong.Should().BeEmpty(fleet.Diagnostics());
        }

        async Task LoseAndGoOnAsync()
        {
            try
            {
                await WriteKeysAsync(fleet, keys[1..], "last");
                (await fleet.Cache(0).RemoveAsync(keys[0], Ct)).Should().BeTrue();
                await InstanceMoveFleet.FailOverToAsync(endpoint, replica);
                await fleet.ReconnectAsync();
                await fleet.SetFlagAsync(targetFlag);
                await RoundsAsync(RoundsWithoutReplica);
                await fleet.AdvanceAsync(target, steps: StepsWithoutReplica);
                (await fleet.ReplicaModeAsync(source ? RecordSide.Src : RecordSide.Dst)).Should().Be("unconfirmed");
            }
            finally
            {
                await attach();
            }

            await RoundsAsync(RoundsAfterReplica);
            await ReadLostAsync(fleet, keys, "after the replica is back", wrong);
        }

        async Task RoundsAsync(int rounds)
        {
            for (var round = 0; round < rounds; round++)
            {
                await ReadLostAsync(fleet, keys, $"after {holds.Count} steps", wrong);
                await StepsAsync(fleet, 1);
                holds.Add((await fleet.StateAsync()).HoldAuto);
            }
        }
    }
}
