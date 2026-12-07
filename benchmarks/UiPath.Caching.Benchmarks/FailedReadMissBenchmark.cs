using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Benchmarks;

/// <summary>
/// A miss after a Redis read that fails while the connection stays up, on <c>InMemoryRedis</c> against a fake connector: each call removes the key (the local tier and Redis), the read throws,
/// the generator runs, and the generated value is written to Redis (before the fix that keeps it local) or not (after). Redis writes per call are printed at cleanup, for one key and for a 16-key batch,
/// with the distributed lock off and on.
/// </summary>
[MemoryDiagnoser]
[MarkdownExporterAttribute.GitHub]
public class FailedReadMissBenchmark
{
    private const int BatchSize = 16;
    private const string KeyText = "failed-read@acme";

    private readonly FakeRedisConnector _redis = new();
    private readonly long[] _writes = new long[3];
    private readonly long[] _calls = new long[3];
    private IHost _host = default!;
    private ICache<string> _cache = default!;
    private CacheKey[] _batchKeys = default!;
    private KeyValuePair<CacheKey, int>[] _entries = default!;

    /// <summary>The distributed lock: "off" or "on".</summary>
    [Params("off", "on")]
    public string Lock { get; set; } = "off";

    [GlobalSetup]
    public async Task Setup()
    {
        var extra = new Dictionary<string, string?>
        {
            ["Caching:Connections:Redis:ConnectionString"] = "fake:6379,abortConnect=false",
            ["Caching:Broadcast:RedisPubSub:Enabled"] = "true",
            ["Caching:InMemoryRedis:DistributedLockEnabled"] = Lock == "on" ? "true" : "false",
        };
        _redis.GrantLocks = true;
        _redis.ServeMultiplexer = true;
        _host = HostHelper.GetHost(0, cache: KnownCacheProviderNames.InMemoryRedis, topic: "RedisPubSub", extra: extra, configure: b =>
        {
            b.Services.Replace(ServiceDescriptor.Singleton<IRedisConnector>(_redis));

            // Each failed read logs a warning, and console output would swamp what is measured.
            b.Services.AddLogging(l => l.ClearProviders());
        });
        await _host.StartAsync();
        _cache = _host.Services.GetRequiredService<ICache<string>>();
        _batchKeys = [.. Enumerable.Range(0, BatchSize).Select(i => new CacheKey($"failed-read-batch-{i}@acme"))];
        _entries = [.. _batchKeys.Select((k, i) => new KeyValuePair<CacheKey, int>(k, i))];

        _redis.FailReads = true;
        var gets = _redis.Gets;
        if (await SingleAsync() != "value" || (await BatchAsync()).Length != BatchSize || _redis.Gets == gets)
        {
            throw new InvalidOperationException("The fake connector did not serve the miss");
        }

        Array.Clear(_writes);
        Array.Clear(_calls);
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await _host.StopAsync();
        _host.Dispose();
        _redis.Dispose();
        Console.WriteLine($"FailedReadMiss Lock={Lock}: Redis writes per call: single {PerCall(0)}, batch of {BatchSize} {PerCall(1)}");
    }

    /// <summary><c>RemoveAsync</c> alone: what the removal in the other methods costs.</summary>
    [Benchmark(Baseline = true)]
    public ValueTask<bool> RemoveOnly() => _cache.RemoveAsync(KeyText);

    /// <summary>One key: the read fails, the generator runs, and the value is written to Redis or kept local.</summary>
    [Benchmark]
    public async Task<string?> FailedRead_GetOrAdd()
    {
        var writes = _redis.Writes;
        var value = await SingleAsync();
        _writes[0] += _redis.Writes - writes;
        _calls[0]++;
        return value;
    }

    /// <summary>16 keys: the batch read fails, the generator runs once for all of them, and the values are written to Redis or kept local.</summary>
    [Benchmark]
    public async Task<KeyValuePair<int, string?>[]> FailedRead_BatchGetOrAdd()
    {
        var writes = _redis.Writes;
        var values = await BatchAsync();
        _writes[1] += _redis.Writes - writes;
        _calls[1]++;
        return values;
    }

    private async Task<string?> SingleAsync()
    {
        await _cache.RemoveAsync(KeyText);
        return await _cache.GetOrAddAsync(KeyText, static _ => Task.FromResult<string?>("value"));
    }

    private async Task<KeyValuePair<int, string?>[]> BatchAsync()
    {
        await _cache.RemoveAsync(_batchKeys);
        return await _cache.GetOrAddAsync(_entries, static (states, _) => Task.FromResult(states.Select(s => new KeyValuePair<int, string?>(s, "value")).ToArray()));
    }

    private string PerCall(int index) => _calls[index] == 0 ? "n/a" : (_writes[index] / (double)_calls[index]).ToString("0.##");
}
