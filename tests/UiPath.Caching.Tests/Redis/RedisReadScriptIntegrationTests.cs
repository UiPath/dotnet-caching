using System.Net;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using StackExchange.Redis.Profiling;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class RedisReadScriptIntegrationTests(RedisContainerFixture fixture)
{

    // Redis stamps expirations with its own clock, which can drift from the test host's (a container VM, for one).
    private static readonly TimeSpan ClockSkew = TimeSpan.FromSeconds(5);

    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Reads_return_values_and_expirations_whether_or_not_the_server_allows_scripts(bool scriptsAllowed)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(scriptsAllowed || fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        using var admin = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var user = $"it-noscript-{Guid.NewGuid():N}";
        var connectionString = fixture.ConnectionString;
        if (!scriptsAllowed)
        {
            await RedisTestKeys.OnPrimariesAsync(admin, "ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-@scripting");
            connectionString += $",user={user},password=pw";
        }

        try
        {
            using var provider = Build(connectionString);
            var factory = provider.GetRequiredService<ICacheFactory>();
            var cache = factory.CreateCache(KnownCacheProviderNames.Redis);
            var hashCache = factory.CreateHashCache(KnownCacheProviderNames.Redis);
            var tag = Guid.NewGuid().ToString("N");
            CacheKey key = $"{{{tag}}}a";
            CacheKey missing = $"{{{tag}}}b";
            var expiration = _time.GetUtcNow().AddMinutes(5);
            var fields = new Dictionary<string, string?> { ["f"] = "v" };

            (await cache.SetAsync(key, "value", expiration, policy: null, Ct)).Should().BeTrue();
            (await hashCache.SetAsync(key, fields, expiration, policy: null, Ct)).Should().BeTrue();

            var single = await cache.GetCacheEntryAsync<string>(key, policy: null, Ct);
            var batch = await cache.GetCacheEntriesAsync<string>([key, missing], policy: null, Ct);
            var hash = await hashCache.GetCacheEntryAsync<string>(key, policy: null, Ct);
            var hashMiss = await hashCache.GetCacheEntryAsync<string>(missing, policy: null, Ct);

            single.Value.Should().Be("value");
            single.Expiration.Should().BeCloseTo(expiration, ClockSkew);
            batch[0].Value.Value.Should().Be("value");
            batch[0].Value.Expiration.Should().BeCloseTo(expiration, ClockSkew);
            batch[1].Value.Found.Should().BeFalse();
            hash.Value.Should().BeEquivalentTo(fields);
            hash.Expiration.Should().BeCloseTo(expiration, ClockSkew);
            hashMiss.Found.Should().BeFalse();
        }
        finally
        {
            if (!scriptsAllowed)
            {
                await RedisTestKeys.OnPrimariesAsync(admin, "ACL", "DELUSER", user);
            }
        }
    }

    // Every read answers the time left on the node's clock, so a node far from the server's clock judges freshness as a node in step with it.
    [Theory]
    [InlineData(true, -3600)]
    [InlineData(true, 0)]
    [InlineData(true, 3600)]
    [InlineData(false, -3600)]
    [InlineData(false, 0)]
    [InlineData(false, 3600)]
    public async Task Every_read_answers_the_time_left_on_the_node_clock_however_far_it_is_from_the_server(bool readScripts, int skewSeconds)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var clock = new ManualTimeProvider(fixture.TimeOrigin + TimeSpan.FromSeconds(skewSeconds));
        var tag = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{{tag}}}a";
        CacheKey other = $"{{{tag}}}b";
        var lifetime = TimeSpan.FromMinutes(5);

        // A writer on the server's time stores the lifetime; only the reader's clock is off.
        using (var writer = Build(fixture.ConnectionString, readScripts: readScripts))
        {
            var writes = writer.GetRequiredService<ICacheFactory>();
            var expiration = _time.GetUtcNow() + lifetime;
            (await writes.CreateCache(KnownCacheProviderNames.Redis).SetAsync(key, "value", expiration, policy: null, Ct)).Should().BeTrue();
            (await writes.CreateCache(KnownCacheProviderNames.Redis).SetAsync(other, "other", expiration, policy: null, Ct)).Should().BeTrue();
            (await writes.CreateHashCache(KnownCacheProviderNames.Redis).SetAsync(key, new Dictionary<string, string?> { ["f"] = "v" }, expiration, policy: null, Ct)).Should().BeTrue();
        }

        using var provider = Build(fixture.ConnectionString, readScripts: readScripts, clock: clock);
        var factory = provider.GetRequiredService<ICacheFactory>();
        var cache = factory.CreateCache(KnownCacheProviderNames.Redis);
        var hashCache = factory.CreateHashCache(KnownCacheProviderNames.Redis);

        var single = await cache.GetCacheEntryAsync<string>(key, policy: null, Ct);
        var batch = await cache.GetCacheEntriesAsync<string>([key, other], policy: null, Ct);
        var hash = await hashCache.GetCacheEntryAsync<string>(key, policy: null, Ct);
        var expireTime = await cache.ExpireTimeAsync<string>(key, Ct);
        var hashExpireTime = await hashCache.ExpireTimeAsync<string>(key, Ct);

        // The clock does not move, so only the server's time between the write and the read comes off the lifetime.
        var now = clock.GetUtcNow();
        foreach (var read in new[] { single.Expiration, batch[0].Value.Expiration, batch[1].Value.Expiration, hash.Expiration, expireTime, hashExpireTime })
        {
            read.Should().NotBeNull();
            (read!.Value - now).Should().BeCloseTo(lifetime, ClockSkew, "the time left is added to the node's clock, whatever the server's clock says");
        }
    }

    [Fact]
    public async Task Script_reads_find_keys_under_the_app_name_and_the_connection_prefix()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var run = Guid.NewGuid().ToString("N");
        var prefix = $"{{pfx-{run}}}:";
        var app = $"app{run[..8]}";
        using var provider = Build(fixture.ConnectionString, app, new PrefixingConnector(mux, prefix));
        var factory = provider.GetRequiredService<ICacheFactory>();
        var cache = factory.CreateCache(KnownCacheProviderNames.Redis);
        var hashCache = factory.CreateHashCache(KnownCacheProviderNames.Redis);
        var expiration = _time.GetUtcNow().AddMinutes(5);
        var fields = new Dictionary<string, string?> { ["f"] = "v" };

        (await cache.SetAsync("a", "value", expiration, policy: null, Ct)).Should().BeTrue();
        (await hashCache.SetAsync("h", fields, expiration, policy: null, Ct)).Should().BeTrue();

        var rawKeys = RedisTestKeys.Keys(mux, $"*{run}*").Select(k => k.ToString()).ToList();
        rawKeys.Should().HaveCount(2).And.OnlyContain(k => k.StartsWith(prefix, StringComparison.Ordinal) && k.Contains(app, StringComparison.Ordinal));
        (await cache.GetCacheEntryAsync<string>("a", policy: null, Ct)).Value.Should().Be("value");
        var batch = await cache.GetCacheEntriesAsync<string>(["a", "b"], policy: null, Ct);
        batch[0].Value.Value.Should().Be("value");
        batch[0].Value.Expiration.Should().BeCloseTo(expiration, ClockSkew);
        batch[1].Value.Found.Should().BeFalse();
        var hash = await hashCache.GetCacheEntryAsync<string>("h", policy: null, Ct);
        hash.Value.Should().BeEquivalentTo(fields);
        hash.Expiration.Should().BeCloseTo(expiration, ClockSkew);

        // The same keys under another app name, or without the connection prefix, are other entries.
        using var otherApp = Build(fixture.ConnectionString, app + "x", new PrefixingConnector(mux, prefix));
        (await otherApp.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis).GetCacheEntryAsync<string>("a", policy: null, Ct)).Found.Should().BeFalse();
        using var unprefixed = Build(fixture.ConnectionString, app);
        (await unprefixed.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis).GetCacheEntryAsync<string>("a", policy: null, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task A_read_with_read_scripts_off_sends_a_get_and_a_pttl_and_no_script_or_transaction()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        using var admin = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var session = new ProfilingSession();
        mux.RegisterProfiler(() => session);
        using var provider = Build(fixture.ConnectionString, connector: new PrefixingConnector(mux, prefix: null), readScripts: false);
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        var tag = Guid.NewGuid().ToString("N");
        CacheKey withTtl = $"{{{tag}}}ttl";
        CacheKey noTtl = $"{{{tag}}}forever";
        CacheKey missing = $"{{{tag}}}missing";
        var expiration = _time.GetUtcNow().AddMinutes(5);
        (await cache.SetAsync(withTtl, "a", expiration, policy: null, Ct)).Should().BeTrue();
        (await cache.SetAsync(noTtl, "b", expiration, policy: null, Ct)).Should().BeTrue();
        var rawKey = RedisTestKeys.Keys(admin, $"*{tag}*forever*").Single();
        (await admin.GetDatabase().KeyPersistAsync(rawKey)).Should().BeTrue();
        // Warms the connection so the counted reads carry nothing else.
        await cache.GetCacheEntryAsync<string>(missing, policy: null, Ct);

        session.FinishProfiling();
        var ttl = await cache.GetCacheEntryAsync<string>(withTtl, policy: null, Ct);
        var forever = await cache.GetCacheEntryAsync<string>(noTtl, policy: null, Ct);
        var miss = await cache.GetCacheEntryAsync<string>(missing, policy: null, Ct);
        var calls = CallsOf(session);

        ttl.Value.Should().Be("a");
        ttl.Expiration.Should().BeCloseTo(expiration, ClockSkew);
        forever.Value.Should().Be("b");
        forever.Expiration.Should().Be(DateTimeOffset.MaxValue);
        miss.Found.Should().BeFalse();
        Count(calls, "get").Should().Be(3);
        Count(calls, "pttl").Should().Be(3);
        Count(calls, "multi").Should().Be(0);
        Count(calls, "exec").Should().Be(0);
        Count(calls, "evalsha_ro").Should().Be(0);
        Count(calls, "eval_ro").Should().Be(0);
    }

    [Fact]
    public async Task A_read_with_read_scripts_enabled_uses_the_script_on_redis_7()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.SupportsEvalRo, "Needs EVAL_RO, which this server does not have.");
        Assert.SkipWhen(fixture.ServerVersion.Major < 7, "The read script runs only on Redis 7.0 or later.");
        using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var session = new ProfilingSession();
        mux.RegisterProfiler(() => session);
        using var provider = Build(fixture.ConnectionString, connector: new PrefixingConnector(mux, prefix: null), readScripts: true);
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        CacheKey key = $"{{{Guid.NewGuid():N}}}script";
        var expiration = _time.GetUtcNow().AddMinutes(5);
        (await cache.SetAsync(key, "a", expiration, policy: null, Ct)).Should().BeTrue();
        await cache.GetCacheEntryAsync<string>(key, policy: null, Ct);

        session.FinishProfiling();
        var entry = await cache.GetCacheEntryAsync<string>(key, policy: null, Ct);
        var calls = CallsOf(session);

        entry.Value.Should().Be("a");
        entry.Expiration.Should().BeCloseTo(expiration, ClockSkew);
        (Count(calls, "evalsha_ro") + Count(calls, "eval_ro")).Should().Be(1);
        Count(calls, "pttl").Should().Be(0);
        Count(calls, "multi").Should().Be(0);
    }

    [Fact]
    public async Task A_read_with_the_default_options_uses_the_script_on_redis_7_and_the_pair_before()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var session = new ProfilingSession();
        mux.RegisterProfiler(() => session);
        using var provider = Build(fixture.ConnectionString, connector: new PrefixingConnector(mux, prefix: null), readScripts: null);
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        CacheKey key = $"{{{Guid.NewGuid():N}}}default";
        var expiration = _time.GetUtcNow().AddMinutes(5);
        (await cache.SetAsync(key, "a", expiration, policy: null, Ct)).Should().BeTrue();
        await cache.GetCacheEntryAsync<string>(key, policy: null, Ct);

        session.FinishProfiling();
        var entry = await cache.GetCacheEntryAsync<string>(key, policy: null, Ct);
        var calls = CallsOf(session);

        entry.Value.Should().Be("a");
        Count(calls, "multi").Should().Be(0);
        if (fixture.ServerVersion.Major >= 7 && fixture.SupportsEvalRo)
        {
            (Count(calls, "evalsha_ro") + Count(calls, "eval_ro")).Should().Be(1);
            Count(calls, "get").Should().Be(0);
            Count(calls, "pttl").Should().Be(0);
        }
        else
        {
            Count(calls, "get").Should().Be(1);
            Count(calls, "pttl").Should().Be(1);
            Count(calls, "evalsha_ro").Should().Be(0);
            Count(calls, "eval_ro").Should().Be(0);
        }
    }

    [Fact]
    public async Task A_hash_read_with_the_default_options_uses_the_script_on_redis_7_and_the_pair_before()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var session = new ProfilingSession();
        mux.RegisterProfiler(() => session);
        using var provider = Build(fixture.ConnectionString, connector: new PrefixingConnector(mux, prefix: null), readScripts: null);
        var hashCache = provider.GetRequiredService<ICacheFactory>().CreateHashCache(KnownCacheProviderNames.Redis);
        CacheKey key = $"{{{Guid.NewGuid():N}}}hdefault";
        var expiration = _time.GetUtcNow().AddMinutes(5);
        var fields = new Dictionary<string, string?> { ["f"] = "v", ["g"] = "w" };
        (await hashCache.SetAsync(key, fields, expiration, policy: null, Ct)).Should().BeTrue();
        await hashCache.GetCacheEntryAsync<string>(key, policy: null, Ct);

        session.FinishProfiling();
        var entry = await hashCache.GetCacheEntryAsync<string>(key, policy: null, Ct);
        var calls = CallsOf(session);

        entry.Value.Should().BeEquivalentTo(fields);
        Count(calls, "multi").Should().Be(0);
        if (fixture.ServerVersion.Major >= 7 && fixture.SupportsEvalRo)
        {
            (Count(calls, "evalsha_ro") + Count(calls, "eval_ro")).Should().Be(1);
            Count(calls, "hgetall").Should().Be(0);
            Count(calls, "pttl").Should().Be(0);
        }
        else
        {
            Count(calls, "hgetall").Should().Be(1);
            Count(calls, "pttl").Should().Be(1);
            Count(calls, "evalsha_ro").Should().Be(0);
            Count(calls, "eval_ro").Should().Be(0);
        }
    }

    [Fact]
    public async Task A_hash_read_with_read_scripts_off_sends_hgetall_or_hmget_and_a_pttl_and_no_transaction()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var session = new ProfilingSession();
        mux.RegisterProfiler(() => session);
        using var provider = Build(fixture.ConnectionString, connector: new PrefixingConnector(mux, prefix: null), readScripts: false);
        var hashCache = provider.GetRequiredService<ICacheFactory>().CreateHashCache(KnownCacheProviderNames.Redis);
        var tag = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{{tag}}}h";
        CacheKey missing = $"{{{tag}}}missing";
        var expiration = _time.GetUtcNow().AddMinutes(5);
        var fields = new Dictionary<string, string?> { ["f"] = "v", ["g"] = "w" };
        (await hashCache.SetAsync(key, fields, expiration, policy: null, Ct)).Should().BeTrue();
        await hashCache.GetCacheEntryAsync<string>(missing, policy: null, Ct);

        session.FinishProfiling();
        var entry = await hashCache.GetCacheEntryAsync<string>(key, policy: null, Ct);
        var miss = await hashCache.GetCacheEntryAsync<string>(missing, policy: null, Ct);
        var subset = await hashCache.GetAsync<string>(key, ["f"], policy: null, Ct);
        var calls = CallsOf(session);

        entry.Value.Should().BeEquivalentTo(fields);
        entry.Expiration.Should().BeCloseTo(expiration, ClockSkew);
        miss.Found.Should().BeFalse();
        subset.Should().BeEquivalentTo(new Dictionary<string, string?> { ["f"] = "v" });
        Count(calls, "hgetall").Should().Be(2);
        Count(calls, "hmget").Should().Be(1);
        Count(calls, "pttl").Should().Be(2);
        Count(calls, "multi").Should().Be(0);
        Count(calls, "exec").Should().Be(0);
        Count(calls, "evalsha_ro").Should().Be(0);
        Count(calls, "eval_ro").Should().Be(0);
    }

    // Counts only this test's own commands: the server-wide INFO commandstats also counts another test process sharing the server.
    private static Dictionary<string, int> CallsOf(ProfilingSession session) =>
        session.FinishProfiling().GroupBy(c => c.Command.ToLowerInvariant()).ToDictionary(g => g.Key, g => g.Count());

    private static int Count(Dictionary<string, int> calls, string command) => calls.GetValueOrDefault(command);

    private ServiceProvider Build(string connectionString, string app = "readscript", IRedisConnector? connector = null, bool? readScripts = true, TimeProvider? clock = null)
    {
        var services = new ServiceCollection().AddSingleton(clock ?? _time);
        if (connector is not null)
        {
            services.AddSingleton(connector);
        }

        return services
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = connectionString);
                    b.AddRedis(o =>
                    {
                        if (readScripts is { } enabled)
                        {
                            o.ReadScriptsEnabled = enabled;
                        }
                    });
                },
                o => o.KeyNamespace = app)
            .BuildServiceProvider();
    }

    /// <summary>An application's own connector whose database prefixes every key, as <c>WithKeyPrefix</c> does, or none without a prefix.</summary>
    private sealed class PrefixingConnector(IConnectionMultiplexer mux, string? prefix) : IRedisConnector
    {
        public event EventHandler? OnConnectionFailed
        {
            add { /* Expected: this connector never raises the event. */ }
            remove { /* Expected: nothing is attached. */ }
        }

        public event EventHandler? OnConnectionRestored
        {
            add { /* Expected: this connector never raises the event. */ }
            remove { /* Expected: nothing is attached. */ }
        }

        public event EventHandler? OnReconnected
        {
            add { /* Expected: this connector never raises the event. */ }
            remove { /* Expected: nothing is attached. */ }
        }

        public bool IsConnected => mux.IsConnected;

        public Version Version => mux.GetServer(mux.GetEndPoints()[0]).Version;

        public IDatabase Database => prefix is null ? mux.GetDatabase() : mux.GetDatabase().WithKeyPrefix(prefix);

        public ISubscriber Subscriber => mux.GetSubscriber();

        public void ForceReconnect()
        {
        }

        public EndPoint[] GetEndPoints(bool configuredOnly = false) => mux.GetEndPoints(configuredOnly);

        public void Dispose()
        {
        }
    }
}
