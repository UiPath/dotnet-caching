using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>The library's caches over one Redis, on a clock that the test moves: the cache a router reads, and the frames it meets.</summary>
internal sealed class FrameLibraryRig : IAsyncDisposable
{
    public static readonly TimeSpan Window = TimeSpan.FromSeconds(60);

    private readonly ConnectionMultiplexer _mux;
    private readonly ServiceProvider _provider;
    private readonly Dictionary<string, RedisKey> _raw = [];

    private FrameLibraryRig(ConnectionMultiplexer mux, ServiceProvider provider, ManualTimeProvider clock, string prefix)
    {
        _mux = mux;
        _provider = provider;
        Clock = clock;
        Prefix = prefix;
    }

    public ManualTimeProvider Clock { get; }

    public string Prefix { get; }

    public IDatabase Db => _mux.GetDatabase();

    public ICacheFactory Factory => _provider.GetRequiredService<ICacheFactory>();

    public RedisCache Redis => (RedisCache)Factory.CreateCache(KnownCacheProviderNames.Redis);

    /// <summary>A layered cache over Redis.</summary>
    public ICache Layered => Factory.CreateCache(KnownCacheProviderNames.InMemoryRedis);

    /// <summary>A layered cache with no shared tier.</summary>
    public ICache InMemory => Factory.CreateCache(KnownCacheProviderNames.InMemory);

    public static async Task<FrameLibraryRig> CreateAsync(RedisFixture fixture, Func<TimeProvider, IMemoryCacheFactory>? memory = null)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var run = Guid.NewGuid().ToString("N")[..10];
        var clock = new ManualTimeProvider(await KeyMoveKit.ServerTimeAsync(mux.GetDatabase()));
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(clock);
        if (memory is not null)
        {
            services.AddSingleton(memory(clock));
        }

        var provider = services
            .AddCaching(
                builder =>
                {
                    builder.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    builder.AddRedis(_ => { });
                    builder.AddInMemoryRedis(o => o.LocalMaxExpiration = TimeSpan.FromHours(2));
                    builder.AddMemory(_ => { });
                },
                o => o.KeyNamespace = "fs" + run)
            .BuildServiceProvider();
        return new FrameLibraryRig(mux, provider, clock, $"fs{run}");
    }

    public string RedisKey(string key) => $"{Prefix}:{key}";

    /// <summary>The key as Redis holds it: the library's key strategy wraps the router's verbatim key, so a seed write finds it.</summary>
    public async Task<RedisKey> RawKeyAsync(string key)
    {
        if (_raw.TryGetValue(key, out var raw))
        {
            return raw;
        }

        await Redis.SetAsync(CacheKey.Verbatim(RedisKey(key)), new Item("seed"), TimeSpan.FromMinutes(10));
        var name = RedisKey(key);
        raw = _mux.GetServers().Where(s => !s.IsReplica).SelectMany(s => s.Keys(pattern: $"*{name}*")).Single(k => ((string)k!).EndsWith(name, StringComparison.Ordinal));
        _raw[key] = raw;
        return raw;
    }

    public LibraryPathClient<Item> Path(ICache cache) =>
        new((IMigrationCache)cache, new FakeConnection(), RedisKey, TimeSpan.FromSeconds(30)) { Cache = cache };

    public byte[] Encode(string name) => Redis.Encode(new Item(name), null);

    public async Task StorePlainAsync(string key, string name, TimeSpan ttl) => await Db.StringSetAsync(await RawKeyAsync(key), Encode(name), ttl);

    /// <summary>A frame with a window of <see cref="Window"/> that expires <paramref name="expiresIn"/> from the clock, on a key with <paramref name="keyTtl"/> left.</summary>
    public async Task StoreFrameAsync(string key, string name, TimeSpan expiresIn, TimeSpan keyTtl) =>
        await Db.StringSetAsync(await RawKeyAsync(key), EntryFrame.Write(Encode(name), Clock.GetUtcNow() + expiresIn, Window, null), keyTtl);

    /// <summary>Sets the life left of the key as Redis holds it.</summary>
    public async Task ExpireAsync(string key, TimeSpan ttl) => await Db.KeyExpireAsync(await RawKeyAsync(key), ttl);

    public async ValueTask DisposeAsync()
    {
        foreach (var server in _mux.GetServers().Where(s => !s.IsReplica))
        {
            foreach (var key in server.Keys(pattern: $"*{Prefix}*").ToArray())
            {
                await Db.KeyDeleteAsync(key);
            }
        }

        await _provider.DisposeAsync();
        await _mux.DisposeAsync();
    }
}
