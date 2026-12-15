using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The node's own scans of the key space keep the pace its setup gives them.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class KeyMoveNodeScanPaceTests(RedisContainerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_scan_of_the_node_waits_for_the_pace_of_its_setup_between_pages()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        await kit.InitAsync("a");
        var tag = "km-pace" + Guid.NewGuid().ToString("N")[..10];
        var space = new FakeKeySpace(tag + ":n:", tag + ":l:");
        var pace = new CountingScanPace();
        var cache = new KeyMoveCache("a", kit.Group, true, false, false, null, tag + ":l:a:*", k => tag + ":l:a:" + k, k => k, tag + ":n:a:*", k => tag + ":n:a:" + k, k => k);
        var setup = new KeyMoveSetup(
            [new GroupRegistration(kit.Group, true, true, ["a"])],
            new IntFlagStageSource((_, _, _) => ValueTask.FromResult(1)),
            new RegisteredGroupFacts([cache]),
            space,
            new FakeMoveClaim(),
            StateKit.Library)
        {
            Caches = [cache],
            ScanPace = pace,
        };
        var keys = Enumerable.Range(0, 1200).Select(i => (StackExchange.Redis.RedisKey)$"{tag}:n:a:k{i}").ToArray();
        await Task.WhenAll(keys.Select(key => kit.Db.StringSetAsync(key, "v", TimeSpan.FromMinutes(5))));
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(kit.Mux.GetDatabase());
        connector.Version.Returns(fixture.ServerVersion);
        connector.IsConnected.Returns(true);
        connector.GetPrimaries().Returns(_ => kit.Mux.GetServers());
        var node = new KeyMoveNode(setup, kit.Time);
        try
        {
            await node.StartAsync(connector, string.Empty, null, null, Ct);

            (await node.Runtime!.Data.InspectStandardAsync(kit.Group, Ct)).Owned.Should().Be(1200);
            pace.Calls.Should().BeGreaterThan(0, "a scan of 1,200 keys takes several pages, and every page after the first waits for the pace");
        }
        finally
        {
            await node.StopAsync();
            await kit.Db.KeyDeleteAsync(keys);
        }
    }
}
