using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>A real cluster whose nodes announce 127.0.0.1, reached by the name localhost, which the client then lists beside the nodes.</summary>
[Trait("Category", "Integration")]
public sealed class ClusterEntryAddressClusterTests
{
    [Fact]
    public async Task A_cluster_reached_by_a_host_name_reads_and_probes_as_one_reached_by_its_addresses()
    {
        Assert.SkipUnless(string.Equals(Environment.GetEnvironmentVariable("RUN_REDIS_INTEGRATION_TESTS"), "1", StringComparison.Ordinal), "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.");
        var connection = Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(connection), "Set REDIS_CLUSTER_CONNECTION_STRING to run the cluster tests.");
        var addresses = ConfigurationOptions.Parse(connection);
        addresses.AllowAdmin = true;
        var name = addresses.Clone();
        name.EndPoints.Clear();
        name.EndPoints.Add(new DnsEndPoint("localhost", ((IPEndPoint)addresses.EndPoints[0]).Port));
        await using var byAddress = await ConnectAsync(addresses);
        await using var byName = await ConnectAsync(name);
        byName.GetServers().Should().Contain(server => server.EndPoint is DnsEndPoint, "the name is listed beside the nodes");
        var primaries = byAddress.GetServers()[0].ClusterConfiguration!.Nodes.Where(node => !node.IsReplica && node.Slots.Count > 0).Select(node => node.EndPoint!).ToArray();

        var generation = await new GenerationReader(_ => byName).ReadAsync(RecordSide.Src, TestContext.Current.CancellationToken);
        var expected = await new GenerationReader(_ => byAddress).ReadAsync(RecordSide.Src, TestContext.Current.CancellationToken);
        var asked = 0;
        var database = InterceptingProxy.Wrap(byName.GetDatabase(), (method, _) =>
        {
            if (method.Name == nameof(IDatabase.IdentifyEndpointAsync))
            {
                Interlocked.Increment(ref asked);
            }

            return InterceptingProxy.Proceed;
        });
        var probed = await SideProbe.ProbeAsync(database, "entry-probe:", "entry-probe:*", cancellationToken: TestContext.Current.CancellationToken);

        expected!.Value.RunId.Split(',').Should().HaveCount(primaries.Length);
        generation.Should().Be(expected);
        probed.Masters.Select(master => master.EndPoint).Should().BeEquivalentTo(primaries);
        probed.Unreachable.Should().BeEmpty();
        asked.Should().BeLessThanOrEqualTo(3 * primaries.Length);
    }

    private static async Task<ConnectionMultiplexer> ConnectAsync(ConfigurationOptions options)
    {
        var mux = await ConnectionMultiplexer.ConnectAsync(options);
        // The nodes a connection discovers connect after it: a ping to each waits for them.
        foreach (var server in mux.GetServers())
        {
            await server.PingAsync();
        }

        return mux;
    }
}
