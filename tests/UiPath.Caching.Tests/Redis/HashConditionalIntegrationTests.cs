using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Broadcast;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class HashConditionalIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly RedisTestSignals _signals = new();
    private readonly string _app = $"hc{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_merge_whose_guard_holds_writes_the_fields_keeps_the_others_and_the_lifetime()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        var ttl = TimeSpan.FromMinutes(10);
        (await cache.SetAsync<string>(key, Fields(("D", "json"), ("T", "100"), ("F", "1")), ttl, Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "100", Fields(("F", "0")), null, Ct)).Should().BeTrue();

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("D", "json"), ("T", "100"), ("F", "0")));
        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeCloseTo(ttl, TimeSpan.FromSeconds(30), "the merge does not touch the lifetime");
    }

    [Fact]
    public async Task A_merge_whose_guard_differs_writes_nothing()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "101"), ("F", "1")), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "100", Fields(("F", "0"), ("X", "x")), null, Ct)).Should().BeFalse();

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "101"), ("F", "1")));
    }

    [Fact]
    public async Task A_merge_into_a_missing_key_is_false_and_creates_no_key()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "100", Fields(("F", "0")), null, Ct)).Should().BeFalse();

        (await cache.ContainsAsync<string>(key, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_merge_whose_guard_field_is_missing_is_false()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("F", "1")), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "100", Fields(("F", "0")), null, Ct)).Should().BeFalse();

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("F", "1")));
    }

    [Fact]
    public async Task A_merge_with_an_expiration_gives_the_hash_that_lifetime()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "1")), TimeSpan.FromMinutes(10), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("T", "2")), TimeSpan.FromMinutes(2), null, Ct)).Should().BeTrue();

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "2")));
        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeCloseTo(TimeSpan.FromMinutes(2), TimeSpan.FromSeconds(30));
    }

    [Fact]
    public async Task A_remove_whose_guard_holds_deletes_the_hash_and_one_that_differs_keeps_it()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "100"), ("F", "1")), Ct)).Should().BeTrue();

        (await cache.RemoveIfFieldEqualsAsync<string>(key, "T", "99", null, Ct)).Should().BeFalse();
        (await cache.ContainsAsync<string>(key, Ct)).Should().BeTrue();
        (await cache.RemoveIfFieldEqualsAsync<string>(key, "F", "1", null, Ct)).Should().BeTrue("the guard may be any field");

        (await cache.ContainsAsync<string>(key, Ct)).Should().BeFalse();
        (await cache.RemoveIfFieldEqualsAsync<string>(key, "T", "100", null, Ct)).Should().BeFalse("the key is gone");
    }

    [Fact]
    public async Task A_remove_with_a_missing_guard_field_keeps_the_hash()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("F", "1")), Ct)).Should().BeTrue();

        (await cache.RemoveIfFieldEqualsAsync<string>(key, "T", "100", null, Ct)).Should().BeFalse();

        (await cache.ContainsAsync<string>(key, Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task A_set_of_the_guard_field_between_the_read_and_the_conditional_write_is_not_lost()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "100"), ("F", "1")), Ct)).Should().BeTrue();

        // The flush job read T=100; a newer write lands before it writes.
        var seen = (await cache.GetAsync<string>(key, ["T"], Ct))["T"];
        (await cache.SetAsync<string>(key, Fields(("T", "200"), ("F", "1")), new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", seen, Fields(("F", "0")), null, Ct)).Should().BeFalse();
        (await cache.RemoveIfFieldEqualsAsync<string>(key, "T", seen, null, Ct)).Should().BeFalse();

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "200"), ("F", "1")), "the newer write stands and still needs its flush");
    }

    [Fact]
    public async Task Concurrent_compare_and_sets_of_one_field_never_lose_an_update()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("N", "0")), Ct)).Should().BeTrue();
        const int Workers = 8;
        const int Steps = 25;

        await Task.WhenAll(Enumerable.Range(0, Workers).Select(_ => Task.Run(
            async () =>
            {
                for (var done = 0; done < Steps;)
                {
                    var current = (await cache.GetAsync<string>(key, ["N"], Ct))["N"]!;
                    var next = (int.Parse(current, System.Globalization.CultureInfo.InvariantCulture) + 1).ToString(System.Globalization.CultureInfo.InvariantCulture);
                    if (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "N", current, Fields(("N", next)), null, Ct))
                    {
                        done++;
                    }
                }
            },
            Ct)));

        (await cache.GetAsync<string>(key, ["N"], Ct))["N"].Should().Be((Workers * Steps).ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task A_peer_drops_its_local_copy_when_another_node_writes_conditionally()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var writer = Hashes("a");
        var peer = Hashes("b");
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await writer.SetAsync<string>(key, Fields(("T", "1"), ("F", "1")), Ct)).Should().BeTrue();
        (await peer.GetAsync<string>(key, Ct)).Should().HaveCount(2);

        (await writer.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "0")), null, Ct)).Should().BeTrue();

        (await writer.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "1"), ("F", "0")));
        await EventuallyAsync(async () => (await peer.GetAsync<string>(key, Ct)).TryGetValue("F", out var seen) && seen == "0");

        (await writer.RemoveIfFieldEqualsAsync<string>(key, "T", "1", null, Ct)).Should().BeTrue();
        await EventuallyAsync(async () => (await peer.GetAsync<string>(key, Ct)).Count == 0);
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    private static Dictionary<string, string?> Fields(params (string Name, string? Value)[] pairs) => pairs.ToDictionary(p => p.Name, p => p.Value);

    private Task<bool> EventuallyAsync(Func<Task<bool>> condition) => _signals.UntilAsync(condition, Ct);

    private IHashCache Hashes(string source, int fieldBatch = 1000)
    {
        var provider = new ServiceCollection().AddSingleton<TimeProvider>(_time)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.HashFieldBatchSize = fieldBatch);
                    b.AddBroadcast();
                    b.AddInMemoryRedis(o => o.LocalMaxExpiration = TimeSpan.FromMinutes(1));
                },
                o =>
                {
                    o.KeyNamespace = _app;
                    o.SourceUri = new Uri($"urn:{source}-{_app}");
                })
            .ObserveRedisSignals(_signals)
            .SubscribeBroadcastAtOnce()
            .BuildServiceProvider();
        _nodes.Add(provider);
        StreamsReady.Await(provider);
        provider.Listen();
        return provider.GetRequiredService<ICacheFactory>().CreateHashCache(fieldBatch == 1000 ? KnownCacheProviderNames.InMemoryRedis : KnownCacheProviderNames.Redis);
    }
}
