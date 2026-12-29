using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using StackExchange.Redis.Profiling;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class MergeOverLostHashIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private static readonly string[] Reads = ["HGETALL", "EVAL_RO", "EVALSHA_RO"];
    private static readonly HashCacheEntryOptions Merge = new(TimeToLive: TimeSpan.FromMinutes(10), SetOption: HashCacheSetOption.HashReplace);
    private static readonly HashCacheEntryOptions Lasting = new(ExpireTime: DateTimeOffset.MaxValue, SetOption: HashCacheSetOption.HashReplace);
    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly string _app = $"lm{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    public enum Sent
    {
        Counted,
        Transaction,
        Scripted,
        Pipelined,
    }

    public static MatrixTheoryData<Sent, bool, bool> Merges { get; } = new(Enum.GetValues<Sent>(), [false, true], [false, true]);

    public static MatrixTheoryData<Sent, bool> Tiers { get; } = new(Enum.GetValues<Sent>(), [false, true]);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Merges))]
    public async Task A_merge_after_redis_lost_the_hash_serves_only_its_own_fields(Sent sent, bool background, bool overwrites)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (cache, connector) = Layered(sent);
        var key = NewKey();
        await cache.SetAsync(key, Fields("a", "b"), policy: null, Ct);
        (await cache.GetAsync<string>(key, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a", "b"]);
        (await connector.Database.KeyDeleteAsync(RedisKeyOf(connector, key))).Should().BeTrue();

        var merged = overwrites ? "b" : "c";
        (await cache.SetAsync(key, Fields(merged), Merge, new CachePolicy { BackgroundDistributedWrite = background }, Ct)).Should().BeTrue();
        await CacheWork.CompleteAsync(cache);

        (await cache.GetAsync<string>(key, policy: null, Ct)).Keys.Should().BeEquivalentTo([merged]);
    }

    [Theory]
    [MemberData(nameof(Tiers))]
    public async Task A_merge_over_a_hash_redis_holds_keeps_the_other_fields_in_memory(Sent sent, bool background)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (cache, connector) = Layered(sent);
        var key = NewKey();
        await cache.SetAsync(key, Fields("a", "b"), policy: null, Ct);
        var session = Profile(connector);

        (await cache.SetAsync(key, Fields("c"), Merge, new CachePolicy { BackgroundDistributedWrite = background }, Ct)).Should().BeTrue();
        await CacheWork.CompleteAsync(cache);
        (await cache.GetAsync<string>(key, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a", "b", "c"]);

        CommandsOf(session).Should().NotContain(Reads);
    }

    [Theory]
    [InlineData(Sent.Counted, false, "hmset hdel hsetnx hincrby pexpire")]
    [InlineData(Sent.Counted, true, "hmset hdel hsetnx hincrby pexpire")]
    [InlineData(Sent.Transaction, false, "hmset hdel pexpire")]
    [InlineData(Sent.Transaction, true, "exists hmset hdel pexpire")]
    [InlineData(Sent.Scripted, false, "eval hset hdel pexpire")]
    [InlineData(Sent.Scripted, true, "eval exists hset hdel pexpire")]
    [InlineData(Sent.Pipelined, false, "hmset pexpire")]
    [InlineData(Sent.Pipelined, true, "exists hmset pexpire")]
    public async Task A_merge_asks_whether_the_hash_is_there_only_over_a_held_copy(Sent sent, bool holds, string commands)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipWhen(fixture.IsCluster, "MONITOR sees one node.");
        var (seeding, _) = Layered(sent);
        var (cache, connector) = Layered(sent);
        var key = NewKey();
        await seeding.SetAsync(key, Fields("a", "b"), policy: null, Ct);
        if (holds)
        {
            await cache.GetAsync<string>(key, policy: null, Ct);
        }

        var session = Profile(connector);
        var ran = await CommandsOnAsync(connector, key, async () => (await cache.SetAsync(key, Fields("b", "c"), Merge, policy: null, Ct)).Should().BeTrue());

        ran.Should().Equal([.. commands.Split(' '), "eval", "xadd"], "the event of the merge names the key too");
        if (sent != Sent.Pipelined)
        {
            CommandsOf(session).Should().NotContain("EXISTS", "the profiler shows a command that is not in the transaction or the script");
        }
    }

    [Fact]
    public async Task A_generated_hash_is_stored_only_after_its_key_was_asked_for()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipWhen(fixture.IsCluster, "MONITOR sees one node.");
        var (cache, connector) = Layered(Sent.Transaction);
        var key = NewKey();

        var ran = await CommandsOnAsync(connector, key, async () => await cache.GetOrAddAsync<string>(key, static _ => Task.FromResult<IDictionary<string, string?>>(Fields("a")), policy: null, Ct));

        ran.Should().Contain("exists", "so a user of a layered hash cache is allowed to send it already");
    }

    [Theory]
    [InlineData(Sent.Transaction, "-hset")]
    [InlineData(Sent.Pipelined, "-hset")]
    [InlineData(Sent.Pipelined, "-exists")]
    public async Task A_merge_over_a_held_copy_lands_without_a_command_the_plain_write_does_not_need(Sent sent, string denied)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        await using var user = await AclUser.CreateAsync(fixture.ConnectionString, denied);
        var (seeding, _) = Layered(sent);
        var (cache, _) = Layered(sent, connectionString: user.ConnectionString);
        var key = NewKey();
        await seeding.SetAsync(key, Fields("a"), policy: null, Ct);
        (await cache.GetAsync<string>(key, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a"]);

        (await cache.SetAsync(key, Fields("b"), Merge, policy: null, Ct)).Should().BeTrue();

        (await cache.GetAsync<string>(key, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a", "b"]);
        (await seeding.GetAsync<string>(key, policy: null, Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_user_without_exists_can_store_no_generated_hash_and_merges_in_a_transaction_only_without_a_held_copy()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        await using var user = await AclUser.CreateAsync(fixture.ConnectionString, "-exists");
        var (other, _) = Layered(Sent.Transaction);
        var (cache, _) = Layered(Sent.Transaction, connectionString: user.ConnectionString);
        var (generated, merged) = (NewKey(), NewKey());

        await cache.GetOrAddAsync<string>(generated, static _ => Task.FromResult<IDictionary<string, string?>>(Fields("a")), policy: null, Ct);
        (await other.GetAsync<string>(generated, policy: null, Ct)).Should().BeNullOrEmpty();

        (await cache.SetAsync(merged, Fields("a"), Merge, policy: null, Ct)).Should().BeTrue();
        (await cache.GetAsync<string>(merged, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a"]);
        (await cache.SetAsync(merged, Fields("b"), Merge, policy: null, Ct)).Should().BeFalse();
        (await other.GetAsync<string>(merged, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a"]);
        (await cache.GetAsync<string>(merged, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a"], "a merge that did not land leaves the copy as it was");
    }

    [Theory]
    [MemberData(nameof(Tiers))]
    public async Task A_merge_tells_whether_it_found_a_hash(Sent sent, bool lasting)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (tier, _) = Tier(sent);
        var key = NewKey();
        var options = lasting ? Lasting : Merge;

        var results = new List<VersionedWrite>
        {
            await MergeAsync(tier, sent, key, options, "a"),
            await MergeAsync(tier, sent, key, options, "b"),
            await MergeAsync(tier, sent, key, options, "b", "c"),
            await MergeAsync(tier, sent, key, options, "a", "b", "c"),
        };

        results.Should().OnlyContain(static r => r.Written);
        results.Select(static r => r.Existed).Should().Equal(false, true, true, true);
        (await ((IHashCache)tier).GetAsync<string>(key, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a", "b", "c"]);
    }

    [Theory]
    [InlineData(Sent.Counted)]
    [InlineData(Sent.Transaction)]
    [InlineData(Sent.Scripted)]
    [InlineData(Sent.Pipelined)]
    public async Task A_merge_in_chunks_never_tells_that_it_found_the_hash(Sent sent)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (cache, connector) = Layered(sent, fieldBatch: 2);
        var key = NewKey();
        await cache.SetAsync(key, Fields("a", "b"), policy: null, Ct);

        (await cache.SetAsync(key, Fields("b", "c", "d"), Merge, policy: null, Ct)).Should().BeTrue();

        var session = Profile(connector);
        (await cache.GetAsync<string>(key, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a", "b", "c", "d"]);
        CommandsOf(session).Should().IntersectWith(Reads, "the local copy went, and the read took the hash from Redis");
    }

    [Fact]
    public async Task A_script_that_may_not_ask_whether_the_hash_was_there_still_merges()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        await using var user = await AclUser.CreateAsync(fixture.ConnectionString, "-exists");
        var (tier, connector) = Tier(Sent.Scripted, user.ConnectionString);
        var key = NewKey();
        var session = Profile(connector);

        var first = await tier.MergeUncountedAsync(key, Fields("a"), Merge, null, Ct);
        var second = await tier.MergeUncountedAsync(key, Fields("b"), Merge, null, Ct);

        (first.Written, second.Written).Should().Be((true, true));
        second.Existed.Should().BeFalse("an answer the server refuses proves nothing");
        CommandsOf(session).Should().OnlyContain(static c => c == "EVALSHA" || c == "EVAL" || c == "SCRIPT", "the script is not given up for it");
        (await ((IHashCache)tier).GetAsync<string>(key, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a", "b"]);
    }

    [Theory]
    [InlineData(Sent.Counted, true)]
    [InlineData(Sent.Transaction, false)]
    [InlineData(Sent.Scripted, true)]
    [InlineData(Sent.Pipelined, false)]
    public async Task A_client_that_may_not_ask_whether_the_hash_was_there_still_merges(Sent sent, bool tells)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var (cache, connector) = Layered(sent, connectionString: $"{fixture.ConnectionString},$EXISTS=");
        var key = NewKey();
        await cache.SetAsync(key, Fields("a"), policy: null, Ct);

        (await cache.SetAsync(key, Fields("b"), Merge, policy: null, Ct)).Should().BeTrue();

        var session = Profile(connector);
        (await cache.GetAsync<string>(key, policy: null, Ct)).Keys.Should().BeEquivalentTo(["a", "b"]);
        CommandsOf(session).Intersect(Reads).Any().Should().Be(!tells, "without an answer the local copy goes");
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }
    }

    private static CacheKey NewKey() => $"it-{Guid.NewGuid():N}";

    private static Dictionary<string, string?> Fields(params string[] fields) => fields.ToDictionary(static f => f, static f => (string?)f);

    private static RedisKey RedisKeyOf(IRedisConnector connector, CacheKey key) =>
        connector.GetPrimaries().SelectMany(server => server.Keys(pattern: $"*{key}*")).Should().ContainSingle().Subject;

    /// <summary>Starts counting the commands this node sends: the server's own counters also count other tests on the same server.</summary>
    private static ProfilingSession Profile(IRedisConnector connector)
    {
        var session = new ProfilingSession();
        connector.Database.Multiplexer.RegisterProfiler(() => session);
        return session;
    }

    private static string[] CommandsOf(ProfilingSession session) =>
        [.. session.FinishProfiling().Select(static c => c.Command.ToUpperInvariant())];

    private static ValueTask<VersionedWrite> MergeAsync(ISharedHashTier tier, Sent sent, CacheKey key, HashCacheEntryOptions options, params string[] fields) => sent == Sent.Counted
        ? tier.SetVersionedAsync(key, Fields(fields), options, null, new PeerFieldLimits(16, 1024), Ct)
        : tier.MergeUncountedAsync(key, Fields(fields), options, null, Ct);

    /// <summary>The commands the server ran on the key meanwhile, in their order, the ones inside a script included.</summary>
    private async Task<string[]> CommandsOnAsync(IRedisConnector connector, CacheKey key, Func<Task> act)
    {
        await using var monitor = await RedisMonitor.StartAsync(fixture.ConnectionString, Ct);
        await act();

        // The client picks EVAL or EVALSHA, and the unit of the expiry.
        return [.. (await monitor.SettleAsync(connector.Database, key.ToString(), Ct)).Select(static c => c.Command switch { "evalsha" => "eval", "expire" => "pexpire", var command => command })];
    }

    private (MultilayerHashCache Cache, IRedisConnector Connector) Layered(Sent sent, int fieldBatch = 1000, string? connectionString = null)
    {
        var provider = Provider(sent, fieldBatch, connectionString);
        return ((MultilayerHashCache)provider.GetRequiredService<ICacheFactory>().CreateHashCache(KnownCacheProviderNames.InMemoryRedis), provider.GetRequiredService<IRedisConnector>());
    }

    private (ISharedHashTier Tier, IRedisConnector Connector) Tier(Sent sent, string? connectionString = null)
    {
        var provider = Provider(sent, 1000, connectionString);
        return ((ISharedHashTier)provider.GetRequiredService<ICacheFactory>().CreateHashCache(KnownCacheProviderNames.Redis), provider.GetRequiredService<IRedisConnector>());
    }

    private ServiceProvider Provider(Sent sent, int fieldBatch, string? connectionString = null)
    {
        var provider = new ServiceCollection().AddSingleton<TimeProvider>(_time)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = connectionString ?? fixture.ConnectionString);
                    b.AddRedis(o =>
                    {
                        o.HashFieldBatchSize = fieldBatch;
                        o.ScriptedHashMerges = sent == Sent.Scripted;
                        o.PipelinedHashMerges = sent == Sent.Pipelined;
                        o.FormatNegotiation.Mode = FormatNegotiationMode.Force;
                    });
                    b.AddBroadcast();
                    b.AddInMemoryRedis(o => o.PeerFieldUpdates = sent == Sent.Counted);
                },
                o => o.KeyNamespace = _app)
            .BuildServiceProvider();
        _nodes.Add(provider);
        return provider;
    }

    /// <summary>A user that may send every command but some, gone with this.</summary>
    private sealed class AclUser(ConnectionMultiplexer admin, string name, string connectionString) : IAsyncDisposable
    {
        public string ConnectionString => connectionString;

        public static async Task<AclUser> CreateAsync(string server, string denied)
        {
            var name = $"it-merge-{Guid.NewGuid():N}";
            var admin = await ConnectionMultiplexer.ConnectAsync(server + ",allowAdmin=true");
            await RedisTestKeys.OnPrimariesAsync(admin, "ACL", "SETUSER", name, "on", ">pw", "~*", "&*", "+@all", denied);
            return new AclUser(admin, name, $"{server},user={name},password=pw");
        }

        public async ValueTask DisposeAsync()
        {
            await RedisTestKeys.OnPrimariesAsync(admin, "ACL", "DELUSER", name);
            await admin.DisposeAsync();
        }
    }
}
