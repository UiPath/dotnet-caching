using System.Globalization;
using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.Broadcast;

// Needs the two servers of FailoverBarrierTests, which this test makes primary and replica and then swaps; nothing else may use them:
// docker run -d --network host redis:7.4 redis-server --port 6396
// docker run -d --network host redis:7.4 redis-server --port 6397
// REDIS_FAILOVER_PRIMARY_CONNECTION_STRING=127.0.0.1:6396 REDIS_FAILOVER_REPLICA_CONNECTION_STRING=127.0.0.1:6397
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class DoorbellPublishAfterFailoverTests(RedisContainerFixture fixture)
{
    // The admin timeouts must outlast the 10 s WAIT, which a full sync can start 5 s late.
    private const string AdminOptions = ",allowAdmin=true,syncTimeout=30000,asyncTimeout=30000";

    [Fact(Timeout = 60000)]
    public async Task A_doorbell_published_to_the_primary_is_heard_by_a_subscription_left_on_the_demoted_node()
    {
        var (first, second) = Servers();
        var token = TestContext.Current.CancellationToken;
        await using var firstAdmin = await ConnectionMultiplexer.ConnectAsync(first + AdminOptions);
        await using var secondAdmin = await ConnectionMultiplexer.ConnectAsync(second + AdminOptions);
        var oldPrimary = firstAdmin.GetServer(firstAdmin.GetEndPoints()[0]);
        var newPrimary = secondAdmin.GetServer(secondAdmin.GetEndPoints()[0]);
        try
        {
            await newPrimary.ExecuteAsync("REPLICAOF", HostOf(oldPrimary.EndPoint), PortOf(oldPrimary.EndPoint));
            await SynchronizeAsync(oldPrimary);
            await using var client = await ConnectionMultiplexer.ConnectAsync($"{first},{second}");
            var channel = RedisChannel.Literal($"doorbell:{Guid.NewGuid():N}");
            var heard = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var subscriber = client.GetSubscriber();
            await subscriber.SubscribeAsync(channel, (_, _) => heard.TrySetResult());
            subscriber.SubscribedEndpoint(channel).Should().Be(oldPrimary.EndPoint);

            // The failover: the client keeps its connections and the subscription stays where it was.
            await newPrimary.ExecuteAsync("REPLICAOF", "NO", "ONE");
            await oldPrimary.ExecuteAsync("REPLICAOF", HostOf(newPrimary.EndPoint), PortOf(newPrimary.EndPoint));
            await SynchronizeAsync(newPrimary);
            await client.ConfigureAsync();
            client.GetServer(oldPrimary.EndPoint).IsReplica.Should().BeTrue();
            subscriber.SubscribedEndpoint(channel).Should().Be(oldPrimary.EndPoint);

            var primaryBefore = await PublishCallsAsync(newPrimary);
            await client.GetDatabase().PublishAsync(channel, "ring", CommandFlags.DemandMaster);

            await heard.Task.WaitAsync(token);
            // The primary replicates the PUBLISH to the demoted node, so only the primary's own count shows where it ran.
            (await PublishCallsAsync(newPrimary)).Should().Be(primaryBefore + 1);
        }
        finally
        {
            await newPrimary.ExecuteAsync("REPLICAOF", "NO", "ONE");
            await oldPrimary.ExecuteAsync("REPLICAOF", "NO", "ONE");
        }
    }

    private static async Task<long> PublishCallsAsync(IServer server)
    {
        var stats = (string?)await server.ExecuteAsync("INFO", "commandstats") ?? string.Empty;
        var line = stats.Split('\n').FirstOrDefault(l => l.StartsWith("cmdstat_publish:", StringComparison.Ordinal));
        return line is null ? 0 : long.Parse(line.Split("calls=")[1].Split(',')[0], CultureInfo.InvariantCulture);
    }

    // The writes of a primary reach its replica in order, so a write the replica acknowledged shows it follows.
    private static async Task SynchronizeAsync(IServer primary)
    {
        var key = $"doorbell-sync:{Guid.NewGuid():N}";
        try
        {
            await primary.ExecuteAsync("SET", key, "ready");
            ((long)await primary.ExecuteAsync("WAIT", 1, 10000)).Should().Be(1);
        }
        finally
        {
            await primary.ExecuteAsync("DEL", key);
        }
    }

    private static string HostOf(EndPoint endpoint) => endpoint is IPEndPoint ip ? ip.Address.ToString() : ((DnsEndPoint)endpoint).Host;

    private static int PortOf(EndPoint endpoint) => endpoint is IPEndPoint ip ? ip.Port : ((DnsEndPoint)endpoint).Port;

    private (string First, string Second) Servers()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var first = Environment.GetEnvironmentVariable("REDIS_FAILOVER_PRIMARY_CONNECTION_STRING");
        var second = Environment.GetEnvironmentVariable("REDIS_FAILOVER_REPLICA_CONNECTION_STRING");
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(first) && !string.IsNullOrWhiteSpace(second), "Set REDIS_FAILOVER_PRIMARY_CONNECTION_STRING and REDIS_FAILOVER_REPLICA_CONNECTION_STRING to two throwaway servers.");
        return (first!, second!);
    }
}
