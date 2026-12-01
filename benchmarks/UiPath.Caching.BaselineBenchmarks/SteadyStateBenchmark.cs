using System.Runtime.CompilerServices;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Exporters.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using UiPath.Caching.CloudEvents;
using UiPath.Caching.Config;

namespace UiPath.Caching.BaselineBenchmarks;

[MemoryDiagnoser]
[JsonExporterAttribute.Full]
public partial class SteadyStateBenchmark
{
    private const int BatchSize = 16;
    private static readonly TimeSpan Lifetime = TimeSpan.FromHours(1);
    private static readonly string Payload = new('a', 256);
    private static readonly Task<string?> FillValue = Task.FromResult<string?>(Payload);
    private static readonly string[] Fields = ["name", "state"];

    private readonly string _name = $"bench{Guid.NewGuid():N}";
    private readonly Dictionary<string, string?> _hashValues = new() { ["name"] = Payload, ["state"] = Payload };
    private readonly CacheKey _hitKey = new("hit");
    private readonly CacheKey _fillKey = new("fill");
    private readonly CacheKey _writeKey = new("write");
    private readonly CacheKey _hashKey = new("hash");
    private readonly KeyValuePair<CacheKey, int>[] _batch = Enumerable.Range(0, BatchSize)
        .Select(index => new KeyValuePair<CacheKey, int>(new CacheKey($"batch-{index}"), index))
        .ToArray();

    private IHost? _host;
    private ICache<string> _cache = default!;
    private IHashCache<string>? _hash;

    [GlobalSetup]
    public async Task Setup()
    {
        var mode = Environment.GetEnvironmentVariable("CACHE_BENCH_MODE");
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:AppShortName"] = _name,
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:DefaultTopic"] = "RedisPubSub",
            ["Caching:Broadcast:RedisPubSub:Enabled"] = "true",
            ["Caching:TelemetryEnabled"] = "false",
            ["Caching:Redis:ReadScriptsEnabled"] = "false",
            ["Caching:Connections:Redis:ConnectionString"] = Environment.GetEnvironmentVariable("CACHE_BENCH_REDIS")
                ?? throw new InvalidOperationException("Set CACHE_BENCH_REDIS to a benchmark Redis endpoint."),
            ["Caching:Connections:Redis:WarmUpOnStart"] = "true",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        });
        builder.Services.AddCaching(builder.Configuration, cache => cache.AddRedisConnection().AddRedis().AddBroadcast().AddCloudEvents());
#if HAS_ROUTER
        ConfigureRouter(builder, mode);
#else
        if (mode != "direct")
        {
            throw new InvalidOperationException("The reference build only supports the direct mode.");
        }
#endif
        _host = builder.Build();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await _host.StartAsync(timeout.Token);
        var direct = _host.Services.GetRequiredService<ICache<string>>();
#if HAS_ROUTER
        _cache = await SelectCacheAsync(_host.Services, direct, mode, timeout.Token);
#else
        _cache = direct;
#endif
        await SeedAndVerifyAsync(timeout.Token);
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        if (_host is null)
        {
            return;
        }

        using var host = _host;
        try
        {
            if (_cache is not null)
            {
                foreach (var entry in _batch)
                {
                    await _cache.RemoveAsync(entry.Key);
                }

                await _cache.RemoveAsync(_hitKey);
                await _cache.RemoveAsync(_fillKey);
                await _cache.RemoveAsync(_writeKey);
            }

            if (_hash is not null)
            {
                await _hash.RemoveAsync(_hashKey);
            }
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Benchmark]
    public ValueTask<string?> HotRead() => _cache.GetAsync(_hitKey);

    [Benchmark]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<string?> MissAndFill()
    {
        await _cache.RemoveAsync(_fillKey);
        return await _cache.GetOrAddAsync(_fillKey, static _ => FillValue, Lifetime);
    }

    [Benchmark]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<bool> WriteAndInvalidate()
    {
        return await _cache.SetAsync(_writeKey, Payload, Lifetime) && await _cache.RemoveAsync(_writeKey);
    }

    [Benchmark]
    public ValueTask<KeyValuePair<int, string?>[]> BatchHit() =>
        _cache.GetOrAddAsync(_batch, static (_, _) => throw new InvalidOperationException("A seeded batch key missed."));

    [Benchmark]
    public ValueTask<IDictionary<string, string?>> HashRead() => _hash!.GetAsync(_hashKey, Fields);

    private async Task SeedAndVerifyAsync(CancellationToken cancellationToken)
    {
        await _cache.SetAsync(_hitKey, Payload, Lifetime, cancellationToken);
        foreach (var entry in _batch)
        {
            await _cache.SetAsync(entry.Key, Payload, Lifetime, cancellationToken);
        }

        await _cache.SetAsync(_fillKey, "previous", Lifetime, cancellationToken);
        var batch = await BatchHit();
        if (await HotRead() != Payload || await MissAndFill() != Payload || !await WriteAndInvalidate()
            || await _cache.GetAsync(_writeKey, cancellationToken) is not null
            || batch.Length != BatchSize || !batch.All(entry => entry.Value == Payload))
        {
            throw new InvalidOperationException("The string workload failed its setup checks.");
        }

        if (Environment.GetEnvironmentVariable("CACHE_BENCH_MODE") == "direct")
        {
            _hash = _host!.Services.GetRequiredService<IHashCache<string>>();
            await _hash.SetAsync(_hashKey, _hashValues, Lifetime, cancellationToken);
            var values = await HashRead();
            if (values.Count != Fields.Length || Fields.Any(field => !values.TryGetValue(field, out var value) || value != Payload))
            {
                throw new InvalidOperationException("The hash workload failed its setup checks.");
            }
        }
    }
}
