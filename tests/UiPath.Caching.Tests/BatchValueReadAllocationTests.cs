using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

[Collection(AllocationCollection.Name)]
public sealed class BatchValueReadAllocationTests
{
    private const int LocalBatchBytes = 1728;

    [Fact]
    public async Task A_local_value_batch_returns_its_values_within_the_allocation_budget()
    {
        using var peers = new CachePeers();
        var cache = peers.Add("reader", shared: false).Cache;
        CacheKey[] keys = [.. Enumerable.Range(0, 16).Select(i => new CacheKey($"item:{i}"))];
        var token = TestContext.Current.CancellationToken;
        foreach (var key in keys)
        {
            await cache.SetAsync(key, key.Name, DateTimeOffset.UnixEpoch.AddDays(1), null, token);
        }

        var minimum = long.MaxValue;
        for (var round = 0; round < 16; round++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            var results = await cache.GetAsync<string>(keys, null, token);
            minimum = Math.Min(minimum, GC.GetAllocatedBytesForCurrentThread() - before);
            results.Select(pair => pair.Value).Should().Equal(keys.Select(key => key.Name));
        }

        minimum.Should().BeLessThanOrEqualTo(LocalBatchBytes);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_disconnected_batch_only_includes_local_hits_when_configured(bool serveLocal)
    {
        using var peers = new CachePeers();
        var node = peers.Add("reader", new InMemoryRedisCacheOptions { UseLocalOnlyWhenDisconnected = serveLocal });
        var token = TestContext.Current.CancellationToken;
        CacheKey key = "held";
        await node.Cache.SetAsync(key, "value", DateTimeOffset.UnixEpoch.AddDays(1), null, token);
        node.Inner.IsConnected = false;
        var results = await node.Cache.GetAsync<string>([key], null, token);
        if (serveLocal)
        {
            results.Select(pair => pair.Value).Should().Equal("value");
        }
        else
        {
            results.Should().BeEmpty();
        }
    }
}
