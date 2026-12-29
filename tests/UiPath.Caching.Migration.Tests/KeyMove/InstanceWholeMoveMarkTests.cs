using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.InstanceMoveEndToEndTests;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>The same moves between servers whose failovers only the mark shows, and a failover that leaves a server without a replica for longer than the quiet time.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceWholeMoveMarkTests() : InstanceWholeMoveTests(TwoServerFixture.ByMark())
{
    private const int StepsAfterReplica = 60;
    private const int Keys = 4;

    // Nine minutes. The hold lasts five of them and the move tries again after it; each try waits in real time for a replica, so the rest is one step.
    private static readonly TimeSpan[] WithoutReplica = [.. Enumerable.Repeat(TimeSpan.FromSeconds(10), 33), TimeSpan.FromSeconds(210)];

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
    public async Task A_failover_that_loses_writes_and_leaves_no_replica_holds_the_move_as_one_failure_and_it_goes_on_once_a_replica_answers(bool source, string stage)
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

        var before = await fleet.StateAsync();
        await WriteKeysAsync(fleet, keys, "saved");
        var endpoint = source ? TwoServerFixture.Src! : TwoServerFixture.Dst!;
        var replica = await InstanceMoveFleet.ReplicaOfAsync(endpoint);
        var attach = await InstanceMoveFleet.DetachReplicaAsync(endpoint);
        var (target, targetFlag) = at + 1 < Forward.Length ? Forward[at + 1] : (KeyMoveStates.Done, 5);
        var wrong = new List<string>();
        var holds = new List<string>();
        await fleet.WhileMarkedAsync(LoseAndGoOnAsync());

        holds[0].Should().NotBeEmpty("the failover holds the move at once");
        holds.Where(hold => hold.Length > 0).Distinct().Should().Equal([$"failure:{(source ? "src" : "dst")}:generation"], fleet.Diagnostics());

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
                foreach (var pause in WithoutReplica)
                {
                    await ReadLostAsync(fleet, keys, $"after {holds.Count} steps", wrong);
                    fleet.Clock.Advance(pause);
                    await fleet.StepAsync();
                    holds.Add((await fleet.StateAsync()).HoldAuto);
                }

                var held = await fleet.StateAsync();
                (held.Id == before.Id || !held.Durable).Should().BeTrue("no stage is durable without a replica: " + fleet.Diagnostics());
            }
            finally
            {
                await attach();
            }

            await fleet.AdvanceAsync(target, steps: StepsAfterReplica);
            await ReadLostAsync(fleet, keys, "after the replica is back", wrong);
        }
    }
}
