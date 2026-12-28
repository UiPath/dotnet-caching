using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using StackExchange.Redis.Profiling;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class HashScriptedMergeIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(10);
    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly string _app = $"sm{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_merge_is_one_script_and_no_transaction()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(scripted: true);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(TimeSpan.FromMinutes(1)), policy: null, Ct)).Should().BeTrue();
        var session = Profile(connector);

        (await hashes.SetAsync(key, Fields("b", "2"), Merge(Life), policy: null, Ct)).Should().BeTrue();

        var calls = CallsOf(session);
        Scripts(calls).Should().Be(1);
        Transactions(calls).Should().Be(0);
        calls.Keys.Should().NotContain(["hset", "hmset", "hdel", "pexpire", "expire"], "the script carries them");
        (await hashes.GetAsync<string>(key, policy: null, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2" });
        (await hashes.TimeToLiveAsync<string>(key, Ct)).Should().BeGreaterThan(TimeSpan.FromMinutes(9), "the merge moves the expiry of the whole hash, as the transaction does");
    }

    [Fact]
    public async Task A_merge_into_an_absent_key_creates_the_hash_with_its_expiry()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, _) = Hashes(scripted: true);
        var key = NewKey();

        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();

        (await hashes.GetAsync<string>(key, policy: null, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1" });
        (await hashes.TimeToLiveAsync<string>(key, Ct)).Should().BeGreaterThan(TimeSpan.FromMinutes(9)).And.BeLessThanOrEqualTo(Life);
    }

    [Fact]
    public async Task A_merge_with_no_expiration_takes_the_expiry_off_as_the_transaction_does()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(scripted: true);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();
        var session = Profile(connector);

        (await hashes.SetAsync(key, Fields("b", "2"), new HashCacheEntryOptions(ExpireTime: DateTimeOffset.MaxValue, SetOption: HashCacheSetOption.HashReplace), policy: null, Ct)).Should().BeTrue();

        Scripts(CallsOf(session)).Should().Be(1);
        (await connector.Database.KeyTimeToLiveAsync(await RedisKeyOf(connector, key))).Should().BeNull();
        (await hashes.GetAsync<string>(key, policy: null, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2" });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_merge_ends_the_tags_and_the_count_of_the_hash_as_the_transaction_does(bool scripted)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(scripted);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();
        var redisKey = await RedisKeyOf(connector, key);
        await connector.Database.HashSetAsync(redisKey, [new HashEntry(KnownFieldNames.TagsKey, "t"), new HashEntry(KnownFieldNames.VersionKey, 7)]);

        (await hashes.SetAsync(key, Fields("b", "2"), Merge(Life), policy: null, Ct)).Should().BeTrue();

        var stored = (await connector.Database.HashGetAllAsync(redisKey)).Select(e => (string)e.Name!).ToArray();
        stored.Should().Contain(["a", "b"]).And.NotContain([KnownFieldNames.TagsKey, KnownFieldNames.VersionKey]);
    }

    [Fact]
    public async Task A_merge_of_many_fields_stores_every_field()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(scripted: true);
        var key = NewKey();
        var fields = Enumerable.Range(0, 900).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");
        var session = Profile(connector);

        (await hashes.SetAsync(key, fields, Merge(Life), policy: null, Ct)).Should().BeTrue();

        Scripts(CallsOf(session)).Should().Be(1);
        (await hashes.GetAsync<string>(key, policy: null, Ct)).Should().BeEquivalentTo(fields);
    }

    [Fact]
    public async Task With_the_option_off_a_merge_keeps_its_transaction()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(scripted: false);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();
        var session = Profile(connector);

        (await hashes.SetAsync(key, Fields("b", "2"), Merge(Life), policy: null, Ct)).Should().BeTrue();

        var calls = CallsOf(session);
        Transactions(calls).Should().Be(1);
        Scripts(calls).Should().Be(0);
    }

    [Fact]
    public async Task A_replacement_keeps_the_transaction()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(scripted: true);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();
        var session = Profile(connector);

        (await hashes.SetAsync(key, Fields("b", "2"), new HashCacheEntryOptions(TimeToLive: Life, SetOption: HashCacheSetOption.KeyReplace), policy: null, Ct)).Should().BeTrue();

        var calls = CallsOf(session);
        Transactions(calls).Should().Be(1);
        Scripts(calls).Should().Be(0);
        (await hashes.GetAsync<string>(key, policy: null, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["b"] = "2" });
    }

    [Fact]
    public async Task A_merge_into_a_key_of_another_type_fails_and_leaves_the_value_and_its_expiry()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(scripted: true);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();
        var redisKey = await RedisKeyOf(connector, key);
        await connector.Database.StringSetAsync(redisKey, "text");

        (await hashes.SetAsync(key, Fields("b", "2"), Merge(Life), policy: null, Ct)).Should().BeFalse("the server refuses the fields");

        ((string?)await connector.Database.StringGetAsync(redisKey)).Should().Be("text");
        (await connector.Database.KeyTimeToLiveAsync(redisKey)).Should().BeNull("a script that fails on its first command changes nothing");
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    private static CacheKey NewKey() => $"it-{Guid.NewGuid():N}";

    private static Dictionary<string, string?> Fields(string field, string value) => new() { [field] = value };

    private static HashCacheEntryOptions Merge(TimeSpan life) => new(TimeToLive: life, SetOption: HashCacheSetOption.HashReplace);

    private static Task<RedisKey> RedisKeyOf(IRedisConnector connector, CacheKey key) =>
        Task.FromResult(connector.GetPrimaries().SelectMany(server => server.Keys(pattern: $"*{key}*")).Should().ContainSingle().Subject);

    /// <summary>Starts counting the commands this node sends: the server's own counters also count other tests on the same server.</summary>
    private static ProfilingSession Profile(IRedisConnector connector)
    {
        var session = new ProfilingSession();
        connector.Database.Multiplexer.RegisterProfiler(() => session);
        return session;
    }

    private static Dictionary<string, int> CallsOf(ProfilingSession session) =>
        session.FinishProfiling().GroupBy(c => c.Command.ToLowerInvariant()).ToDictionary(g => g.Key, g => g.Count());

    private static int Count(Dictionary<string, int> calls, string command) => calls.GetValueOrDefault(command);

    // The profiler reports a transaction as its EXEC, and not the commands queued inside it.
    private static int Transactions(Dictionary<string, int> calls) => Count(calls, "exec");

    private static int Scripts(Dictionary<string, int> calls) => Count(calls, "evalsha") + Count(calls, "eval");

    private (IHashCache Hashes, IRedisConnector Connector) Hashes(bool scripted)
    {
        var provider = new ServiceCollection().AddSingleton<TimeProvider>(_time)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.ScriptedHashMerges = scripted);
                },
                o => o.KeyNamespace = _app)
            .BuildServiceProvider();
        _nodes.Add(provider);
        return (provider.GetRequiredService<ICacheFactory>().CreateHashCache(KnownCacheProviderNames.Redis), provider.GetRequiredService<IRedisConnector>());
    }
}
