using AwesomeAssertions.Execution;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Queue.Config;

namespace UiPath.Caching.Tests.Redis;

/// <summary>Every write sends the time left to its deadline on the writer's clock, so the key's TTL on the server is the same whatever the writer's clock says.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class RedisWriteClockIntegrationTests(RedisContainerFixture fixture)
{
    private const string Plain = "plain";
    private const string Framed = "framed";
    private const string Tombstones = "tombstones";
    private const string Chunked = "chunked";

    // The server's time between the write and the TTL read, and a container VM's clock drift, come off the lifetime.
    private static readonly TimeSpan ClockSkew = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Short = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(10);
    private static readonly CachePolicy Windowed = new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = Window };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Plain, -3600)]
    [InlineData(Plain, 0)]
    [InlineData(Plain, 3600)]
    [InlineData(Framed, -3600)]
    [InlineData(Framed, 0)]
    [InlineData(Framed, 3600)]
    [InlineData(Tombstones, -3600)]
    [InlineData(Tombstones, 0)]
    [InlineData(Tombstones, 3600)]
    [InlineData(Chunked, -3600)]
    [InlineData(Chunked, 0)]
    [InlineData(Chunked, 3600)]
    public async Task Every_write_stores_the_time_left_on_the_writer_clock_however_far_it_is_from_the_server(string mode, int skewSeconds)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var clock = new ManualTimeProvider(fixture.TimeOrigin + TimeSpan.FromSeconds(skewSeconds));
        using var provider = Build(fixture.ConnectionString, mode, clock);
        var factory = provider.GetRequiredService<ICacheFactory>();
        var cache = factory.CreateCache(KnownCacheProviderNames.Redis);
        var hashCache = factory.CreateHashCache(KnownCacheProviderNames.Redis);
        var setCache = provider.GetRequiredService<IQueueCacheFactory>().CreateSetCache(KnownCacheProviderNames.Redis);
        var tag = Guid.NewGuid().ToString("N");
        string Key(string name) => $"{{{tag}}}{name}";
        var fields = Enumerable.Range(0, 5).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");
        var deadline = clock.GetUtcNow() + Lifetime;
        using var scope = new AssertionScope();

        (await cache.SetAsync(Key("set-at"), "v", deadline, policy: null, Ct)).Should().BeTrue();
        (await cache.SetAsync(Key("set-for"), "v", Lifetime, policy: null, Ct)).Should().BeTrue();
        (await cache.SetAsync<string>([new(Key("batch-a"), "a"), new(Key("batch-b"), "b")], deadline, policy: null, Ct)).Should().BeTrue();
        (await cache.TryAddAsync(Key("add-at"), "v", deadline, policy: null, Ct)).Should().BeTrue();
        (await cache.GetOrAddAsync(Key("get-or-add"), _ => Task.FromResult<string?>("v"), Lifetime, policy: null, Ct)).Should().Be("v");
        (await cache.SetAsync(Key("refresh-at"), "v", Short, policy: null, Ct)).Should().BeTrue();
        (await cache.RefreshAsync<string>(Key("refresh-at"), deadline, policy: null, Ct)).Should().BeTrue();
        (await cache.SetAsync(Key("refresh-for"), "v", Short, policy: null, Ct)).Should().BeTrue();
        (await cache.RefreshAsync<string>(Key("refresh-for"), Lifetime, policy: null, Ct)).Should().BeTrue();
        (await hashCache.SetAsync(Key("hash-at"), fields, deadline, Ct)).Should().BeTrue();
        (await hashCache.SetAsync(Key("hash-for"), fields, Lifetime, Ct)).Should().BeTrue();
        (await hashCache.SetAsync(Key("hash-refresh"), fields, Short, Ct)).Should().BeTrue();
        (await hashCache.RefreshAsync<string>(Key("hash-refresh"), deadline, Ct)).Should().BeTrue();
        // The frame gate of a fresh node is closed, so the windowed value goes out unwrapped, with the window taken off its physical life.
        (await cache.SetAsync(Key("windowed"), "v", Lifetime, Windowed, Ct)).Should().BeTrue();
        (await cache.SetAsync<string>(Key("null-for"), null, Lifetime, policy: null, Ct)).Should().BeTrue();
        (await cache.SetAsync<string>([new(Key("batch-for"), "a")], Lifetime, policy: null, Ct)).Should().BeTrue();
        (await cache.TryAddAsync(Key("add-for"), "v", Lifetime, policy: null, Ct)).Should().BeTrue();
        (await cache.GetOrAddAsync(Key("get-or-add-at"), _ => Task.FromResult<string?>("v"), deadline, policy: null, Ct)).Should().Be("v");
        (await cache.GetOrAddAsync<string, string>([new(Key("batch-get-or-add"), "s")], Batch, Lifetime, policy: null, Ct)).Should().ContainSingle();
        (await ((IMigrationCache)cache).WriteAsync(Key("seam-write"), "v", deadline, policy: null, Ct)).Should().Be(StoreOutcome.Committed);
        (await ((IMigrationCache)cache).TryCreateAsync(Key("seam-create"), "v", deadline, policy: null, Ct)).Should().Be(AddOutcome.Added);
        (await ((IMigrationHashCache)hashCache).WriteAsync(Key("hash-guarded"), fields, new HashCacheEntryOptions(deadline, SetOption: HashCacheSetOption.HashReplace), policy: null, Ct)).Should().Be(StoreOutcome.Committed);
        (await setCache.AddAsync(Key("set-cache"), ["a", "b"], deadline, policy: null, Ct)).Should().Be(2);

        await using var connection = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        foreach (var (name, expected) in new[]
        {
            ("set-at", Lifetime), ("set-for", Lifetime), ("batch-a", Lifetime), ("batch-b", Lifetime), ("add-at", Lifetime), ("get-or-add", Lifetime),
            ("refresh-at", Lifetime), ("refresh-for", Lifetime), ("hash-at", Lifetime), ("hash-for", Lifetime), ("hash-refresh", Lifetime),
            ("windowed", Lifetime), ("null-for", Lifetime), ("batch-for", Lifetime), ("add-for", Lifetime), ("get-or-add-at", Lifetime), ("batch-get-or-add", Lifetime),
            ("seam-write", Lifetime), ("seam-create", Lifetime), ("hash-guarded", Lifetime), ("set-cache", Lifetime),
        })
        {
            var stored = RedisTestKeys.Keys(connection, $"*{Key(name)}").ToArray();
            stored.Should().ContainSingle($"{name} is written once");
            var left = stored.Length == 1 ? await connection.GetDatabase().KeyTimeToLiveAsync(stored[0]) : null;
            left.GetValueOrDefault(TimeSpan.Zero).Should().BeCloseTo(expected, ClockSkew, $"{name} stores the time left to its deadline on the writer's clock, whatever the server's clock says");
        }
    }

    private static Task<KeyValuePair<string, string?>[]> Batch(string[] states, CancellationToken token) =>
        Task.FromResult(states.Select(static state => new KeyValuePair<string, string?>(state, "v")).ToArray());

    private static ServiceProvider Build(string connectionString, string mode, TimeProvider clock) =>
        new ServiceCollection()
            .AddSingleton(clock)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = connectionString);
                    b.AddRedis(o =>
                    {
                        o.AwaitRefresh = true;
                        o.CacheNullValues = true;
                        o.EntryMetadataEnabled = mode == Framed;
                        o.RemoveTombstone = mode == Tombstones ? TimeSpan.FromMinutes(1) : null;
                        o.HashFieldBatchSize = mode == Chunked ? 2 : o.HashFieldBatchSize;
                    });
                    b.AddQueueRedis(static _ => { });
                },
                o => o.KeyNamespace = "writeclock")
            .BuildServiceProvider();
}
