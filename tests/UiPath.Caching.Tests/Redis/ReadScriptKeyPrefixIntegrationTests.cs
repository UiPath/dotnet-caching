using System.Net;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using StackExchange.Redis.Profiling;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests.Redis;

// The commands are read off the wire by a profiling session of the test's own connection, so what a wrapper of the database
// forwards is judged by the command Redis received, and other tests on the same server cannot disturb the count.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ReadScriptKeyPrefixIntegrationTests(RedisContainerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_read_script_behind_a_key_prefix_goes_out_as_a_read_only_command()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7, "The read script needs EVAL_RO and runs only on Redis 7.0 or later.");

        var session = new ProfilingSession();
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        mux.RegisterProfiler(() => session);
        var prefix = "kp" + Guid.NewGuid().ToString("N")[..10] + ":";
        await using var provider = new ServiceCollection()
            .AddSingleton<IRedisConnector>(new PrefixedConnector(mux, prefix))
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.ReadScriptsEnabled = true);
                },
                o => o.KeyNamespace = prefix)
            .BuildServiceProvider();
        var cache = (RedisCache)provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        CacheKey key = Guid.NewGuid().ToString("N");
        (await cache.SetAsync(key, "seed", TimeSpan.FromMinutes(10), Ct)).Should().BeTrue();
        session.FinishProfiling();

        // The first read sends the script text, the second its hash.
        (await cache.GetCacheEntryAsync<string>(key, null, Ct)).Value.Should().Be("seed");
        (await cache.GetCacheEntryAsync<string>(key, null, Ct)).Value.Should().Be("seed");

        var scripts = session.FinishProfiling().Select(c => c.Command).Where(c => c.StartsWith("EVAL", StringComparison.Ordinal)).ToList();
        scripts.Should().NotBeEmpty();
        scripts.Should().OnlyContain(c => c == "EVAL_RO" || c == "EVALSHA_RO", "a read-only script stays read-only behind a key prefix");
    }

    /// <summary>A connector over the test's own connection whose database carries a key prefix, as a host's wrapper does.</summary>
    internal sealed class PrefixedConnector(IConnectionMultiplexer mux, string prefix) : IRedisConnector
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

        public IDatabase Database { get; } = mux.GetDatabase().WithKeyPrefix(prefix);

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
