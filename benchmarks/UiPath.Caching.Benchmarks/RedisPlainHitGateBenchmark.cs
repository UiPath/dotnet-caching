using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Benchmarks;

/// <summary>
/// The local hit of a get-or-add with an explicit expiration on a layered cache over Redis on the fake connector, with entry metadata off and on.
/// Public members only, so the same file runs on a build without the write anchor. Each measured call is a local hit: the fake sees no command on its key and no write.
/// </summary>
[MemoryDiagnoser]
public class RedisPlainHitGateBenchmark
{
    private static readonly CacheKey Key = "rb:hit";

    private readonly FakeRedisConnector _redis = new();
    private IHost _host = default!;
    private ICache _cache = default!;
    private DateTimeOffset _expiration;
    private (long OnKey, StackExchange.Redis.RedisKey? LastSet) _commands;

    [Params(false, true)]
    public bool EntryMetadataEnabled { get; set; }

    [GlobalSetup]
    public async Task Setup()
    {
        var extra = new Dictionary<string, string?>
        {
            { "Caching:Connections:Redis:ConnectionString", "fake:6379,abortConnect=false" },
            { "Caching:Redis:EntryMetadataEnabled", EntryMetadataEnabled ? "true" : "false" },
        };
        _host = HostHelper.GetHost(0, cache: KnownCacheProviderNames.InMemoryRedis, extra: extra, configure: b => b.Services.Replace(ServiceDescriptor.Singleton<IRedisConnector>(_redis)));
        await _host.StartAsync();
        _cache = _host.Services.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemoryRedis);
        _expiration = DateTimeOffset.UtcNow.AddDays(1);
        await _cache.SetAsync(Key, "value", _expiration, policy: null);
        _redis.Watched = _redis.LastSet ?? throw new InvalidOperationException("The seed write did not reach the fake connector");
        for (var i = 0; i < 16; i++)
        {
            if (await Hit() != "value")
            {
                throw new InvalidOperationException("The warm-up call was not a hit");
            }
        }

        _commands = Commands();
        await Hit();
        if (Commands() != _commands)
        {
            throw new InvalidOperationException("A measured call reached the fake connector, so it is no local hit");
        }
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        var after = Commands();
        await _host.StopAsync();
        _host.Dispose();
        _redis.Dispose();
        if (after != _commands)
        {
            throw new InvalidOperationException("A measured call reached the fake connector, so it is no local hit");
        }
    }

    [Benchmark]
    public ValueTask<string?> Hit() => _cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("generated"), _expiration, policy: null);

    private (long OnKey, StackExchange.Redis.RedisKey? LastSet) Commands() => (_redis.WatchedCommands, _redis.LastSet);
}
