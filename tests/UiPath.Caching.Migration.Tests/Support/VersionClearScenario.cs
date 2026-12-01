using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Broadcast;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A router Clear of a versioned cache with no key move, on a real server: v2 is the own version, v1 the previous one, v9 a dead one, and another cache shares the scan pattern.</summary>
/// <param name="connectorPrefix">The connection's key prefix, which every key of the library path carries; the source's own keys do not.</param>
internal sealed class VersionClearScenario(string connection, string connectorPrefix) : IAsyncDisposable
{
    private readonly string _name = $"vc{Guid.NewGuid():N}"[..12];
    private ServiceProvider? _node;
    private ConnectionMultiplexer? _redis;

    public async Task RunAsync(CancellationToken token)
    {
        _redis = await ConnectionMultiplexer.ConnectAsync(connection);
        var format = new SegmentVersionFormat($"n:{_name}~", ",c:");
        _node = NewNode(format);
        var db = _redis.GetDatabase();

        // Many keys, so a cluster spreads them over every master and the deletes over many slots.
        var keys = Enumerable.Range(0, 40).Select(i => $"k{i}").ToArray();
        foreach (var key in keys)
        {
            await db.StringSetAsync(format.Format(key, SegmentVersionFormat.Of("v2")), "x");
            await db.StringSetAsync(connectorPrefix + format.Format(key, SegmentVersionFormat.Of("v1")), "x");
            await db.StringSetAsync(connectorPrefix + format.Format(key, SegmentVersionFormat.Of("v9")), "x");

            // Another cache whose name starts with this one's, so the scan pattern matches its keys.
            await db.StringSetAsync($"{connectorPrefix}n:{_name}~v1~x,c:{key}", "x");
        }

        var router = _node.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, token);
        await router.ClearAsync("lists", token);

        foreach (var key in keys)
        {
            (await db.KeyExistsAsync(connectorPrefix + format.Format(key, SegmentVersionFormat.Of("v1")))).Should().BeFalse("the previous version is live");
            (await db.KeyExistsAsync(format.Format(key, SegmentVersionFormat.Of("v2")))).Should().BeFalse("the source clears the own version");
            (await db.KeyExistsAsync(connectorPrefix + format.Format(key, SegmentVersionFormat.Of("v9")))).Should().BeTrue("a dead version ages out");
            (await db.KeyExistsAsync($"{connectorPrefix}n:{_name}~v1~x,c:{key}")).Should().BeTrue("another cache's key stays");
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_node is not null)
        {
            await _node.DisposeAsync();
        }

        if (_redis is not null)
        {
            foreach (var server in _redis.GetServers().Where(s => !s.IsReplica))
            {
                await foreach (var key in server.KeysAsync(pattern: $"*n:{_name}*"))
                {
                    await _redis.GetDatabase().KeyDeleteAsync(key);
                }
            }

            await _redis.DisposeAsync();
        }
    }

    private ServiceProvider NewNode(SegmentVersionFormat format)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:AppShortName"] = _name,
            ["Caching:SourceUri"] = $"urn:version-clear-{_name}",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = connection,
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["Caching:DefaultTopic"] = KnownTopicNames.RedisPubSub,
            ["Caching:Broadcast:RedisPubSub:Enabled"] = "true",
            ["Caching:Broadcast:RedisStreams:Enabled"] = "false",
        }).Build();
        var source = new InPlaceSource(_redis!, $"{_name}~v2");
        var services = new ServiceCollection().AddLogging();
        if (connectorPrefix.Length > 0)
        {
            // The application's connector puts the prefix on every key, so the library path's keys carry it on the server.
            services.AddSingleton<IRedisConnector>(new PrefixingConnector(_redis!, connectorPrefix));
            services.Configure<RedisCacheOptions>(options => options.KeyPrefix = connectorPrefix);
        }

        services.AddCaching(configuration, builder => builder.AddRedisConnection());
        services.AddCachingRouter(
            configuration,
            router => router
                .Add(new RouterCacheRegistration<List<long>>
                {
                    Name = "lists",
                    Group = "g",
                    Source = source,
                    RedisKey = source.RedisKey,
                    Version = () => "v2",
                    PreviousVersion = "v1",
                    StandardKeyFormat = format,
                })
                .UseLibraryWhen(_ => true)
                .UseEnvelope(new InPlaceEnvelopeProxy()));
        return services.BuildServiceProvider();
    }
}
