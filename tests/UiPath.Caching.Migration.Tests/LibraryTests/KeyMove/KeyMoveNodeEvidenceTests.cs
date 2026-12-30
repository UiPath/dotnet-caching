using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>A node that cannot build its services for another failover evidence keeps the ones it has.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveNodeEvidenceTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_change_of_the_mode_that_fails_leaves_the_leader_running_in_the_mode_it_had()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        await kit.InitAsync("a");
        using var stepped = new SemaphoreSlim(0);
        var lost = false;
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(_ => lost ? throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost") : kit.Mux.GetDatabase());
        connector.Version.Returns(fixture.ServerVersion);
        connector.IsConnected.Returns(true);
        var node = Node(kit, stepped);
        try
        {
            await node.StartAsync(connector, string.Empty, new SimulatedFleet(kit.Store, kit.Group), null, Ct);
            (await stepped.WaitAsync(HangGuard, Ct)).Should().BeTrue("the leader steps when it starts");
            await node.Evidence.AskAsync([("server", _ => Task.FromResult(new EvidenceAnswer(true, "INFO has no master_replid")))], Ct);

            lost = true;
            await node.Invoking(n => n.FollowEvidenceNowAsync()).Should().ThrowAsync<RedisConnectionException>();

            node.Evidence.Simple.Should().BeFalse();
            (await stepped.WaitAsync(HangGuard, Ct)).Should().BeTrue("the leader was started again");
            lost = false;
            await node.FollowEvidenceNowAsync();
            node.Evidence.Simple.Should().BeTrue("the next look tries again");
        }
        finally
        {
            await node.StopAsync();
            await kit.Db.KeyDeleteAsync(kit.Names.Mark);
        }
    }

    [Fact]
    public async Task Two_looks_at_the_evidence_at_once_change_the_mode_once()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        await kit.InitAsync("a");
        using var stepped = new SemaphoreSlim(0);
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(kit.Mux.GetDatabase());
        connector.Version.Returns(fixture.ServerVersion);
        connector.IsConnected.Returns(true);
        var node = Node(kit, stepped);
        try
        {
            await node.StartAsync(connector, string.Empty, new SimulatedFleet(kit.Store, kit.Group), null, Ct);
            await node.Evidence.AskAsync([("server", _ => Task.FromResult(new EvidenceAnswer(true, "INFO has no master_replid")))], Ct);
            var before = node.Runtime;

            var looks = new[] { node.FollowEvidenceNowAsync(), node.FollowEvidenceNowAsync() };
            await await Task.WhenAny(looks);
            var changed = node.Runtime;
            await Task.WhenAll(looks);

            node.Evidence.Simple.Should().BeTrue();
            changed.Should().NotBeSameAs(before);
            node.Runtime.Should().BeSameAs(changed, "a second change would start one more leader");
        }
        finally
        {
            await node.StopAsync();
            await kit.Db.KeyDeleteAsync(kit.Names.Mark);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_upkeep_judges_the_stored_state_and_not_the_snapshot_of_the_monitor(bool simple)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        var init = await kit.InitAsync("a");
        using var stepped = new SemaphoreSlim(0);
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(kit.Mux.GetDatabase());
        connector.Version.Returns(fixture.ServerVersion);
        connector.IsConnected.Returns(true);
        var node = Node(kit, stepped);
        try
        {
            await node.StartAsync(connector, string.Empty, new SimulatedFleet(kit.Store, kit.Group), null, Ct);
            (await stepped.WaitAsync(HangGuard, Ct)).Should().BeTrue("the leader steps when it starts");
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            // The first poll can come late, so the snapshot is taken here and no poll follows.
            await node.Monitor.RefreshAsync(kit.Group, Ct);
            await node.Monitor.StopAsync();
            var target = WiredEvidence.Bind(StateKit.TargetFrom(init, "S1", "fwd", 0), simple, init);
            (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), target, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
            await kit.Db.KeyDeleteAsync(kit.Names.Control(kit.Group, 0));
            node.Monitor.CurrentState(kit.Group)!.State.Should().Be("S0");

            await node.StepUpkeepAsync(kit.Group, Ct);

            (await kit.Db.KeyExistsAsync(kit.Names.Control(kit.Group, 0))).Should().Be(!simple, "a strong node repairs no record of a simple move");
        }
        finally
        {
            await node.StopAsync();
            await kit.Db.KeyDeleteAsync(kit.Names.Mark);
        }
    }

    private static KeyMoveNode Node(StateKit kit, SemaphoreSlim stepped)
    {
        var cache = new KeyMoveCache("a", kit.Group, false, false, false, null, "l:a:*", k => "l:a:" + k, k => k, "n:a:*", k => "n:a:" + k, k => k);
        return new KeyMoveNode(
            new KeyMoveSetup(
                [new GroupRegistration(kit.Group, true, true, ["a"])],
                new IntFlagStageSource((_, _, _) => ValueTask.FromResult(1)),
                new RegisteredGroupFacts([cache]),
                new FakeKeySpace(StateKit.Library, StateKit.Library),
                new FakeMoveClaim(),
                StateKit.Library)
            {
                Caches = [cache],
                State = kit.Options,
                DriverStepped = _ => stepped.Release(),
            },
            kit.Time);
    }
}
