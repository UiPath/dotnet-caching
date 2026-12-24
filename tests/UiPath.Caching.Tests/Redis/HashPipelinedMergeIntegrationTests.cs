using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using StackExchange.Redis.Profiling;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class HashPipelinedMergeIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(10);
    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly string _app = $"pm{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_merge_with_an_expiration_sends_the_fields_and_the_expiry_and_no_transaction()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(pipelined: true);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(TimeSpan.FromMinutes(1)), policy: null, Ct)).Should().BeTrue();
        var session = Profile(connector);

        (await hashes.SetAsync(key, Fields("b", "2"), Merge(Life), policy: null, Ct)).Should().BeTrue();

        var calls = CallsOf(session);
        FieldWrites(calls).Should().Be(1);
        Expiries(calls).Should().Be(1);
        Transactions(calls).Should().Be(0);
        (await hashes.GetAsync<string>(key, policy: null, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2" });
        (await hashes.TimeToLiveAsync<string>(key, Ct)).Should().BeGreaterThan(TimeSpan.FromMinutes(9), "the merge moves the expiry of the whole hash, as the transaction does");
    }

    [Fact]
    public async Task A_merge_into_an_absent_key_creates_the_hash_with_its_expiry()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, _) = Hashes(pipelined: true);
        var key = NewKey();

        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();

        (await hashes.GetAsync<string>(key, policy: null, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1" });
        (await hashes.TimeToLiveAsync<string>(key, Ct)).Should().BeGreaterThan(TimeSpan.FromMinutes(9)).And.BeLessThanOrEqualTo(Life);
    }

    [Fact]
    public async Task With_the_option_off_a_merge_keeps_its_transaction()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(pipelined: false);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();
        var session = Profile(connector);

        (await hashes.SetAsync(key, Fields("b", "2"), Merge(Life), policy: null, Ct)).Should().BeTrue();

        var calls = CallsOf(session);
        Transactions(calls).Should().Be(1);
    }

    [Fact]
    public async Task A_replacement_and_a_merge_with_no_expiration_keep_the_transaction()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(pipelined: true);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();
        var session = Profile(connector);

        (await hashes.SetAsync(key, Fields("b", "2"), new HashCacheEntryOptions(TimeToLive: Life, SetOption: HashCacheSetOption.KeyReplace), policy: null, Ct)).Should().BeTrue();
        (await hashes.SetAsync(key, Fields("c", "3"), new HashCacheEntryOptions(ExpireTime: DateTimeOffset.MaxValue, SetOption: HashCacheSetOption.HashReplace), policy: null, Ct)).Should().BeTrue();

        var calls = CallsOf(session);
        Transactions(calls).Should().Be(2);
        (await hashes.GetAsync<string>(key, policy: null, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["b"] = "2", ["c"] = "3" });
    }

    [Fact]
    public async Task A_merge_into_a_key_of_another_type_fails_and_leaves_the_value()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (hashes, connector) = Hashes(pipelined: true);
        var key = NewKey();
        (await hashes.SetAsync(key, Fields("a", "1"), Merge(Life), policy: null, Ct)).Should().BeTrue();
        var redisKey = connector.GetPrimaries().SelectMany(server => server.Keys(pattern: $"*{key}*")).Should().ContainSingle().Subject;
        await connector.Database.StringSetAsync(redisKey, "text");

        (await hashes.SetAsync(key, Fields("b", "2"), Merge(Life), policy: null, Ct)).Should().BeFalse("the server refuses the fields");

        ((string?)await connector.Database.StringGetAsync(redisKey)).Should().Be("text");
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

    private static int FieldWrites(Dictionary<string, int> calls) => Count(calls, "hset") + Count(calls, "hmset");

    private static int Expiries(Dictionary<string, int> calls) => Count(calls, "pexpire") + Count(calls, "expire");

    private (IHashCache Hashes, IRedisConnector Connector) Hashes(bool pipelined)
    {
        var provider = new ServiceCollection().AddSingleton<TimeProvider>(_time)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.PipelinedHashMerges = pipelined);
                },
                o => o.KeyNamespace = _app)
            .BuildServiceProvider();
        _nodes.Add(provider);
        return (provider.GetRequiredService<ICacheFactory>().CreateHashCache(KnownCacheProviderNames.Redis), provider.GetRequiredService<IRedisConnector>());
    }
}
