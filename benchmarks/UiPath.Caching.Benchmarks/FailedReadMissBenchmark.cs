using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Exporters;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Benchmarks;

/// <summary>
/// A get-or-add on InMemoryRedis whose Redis read fails while the connection stays up, so the generator runs and the value is either written to Redis (builds before the unconfirmed-miss change)
/// or kept in the local tier only (after it). Every call uses a fresh key, so it never hits the local tier. Public members only, so the same file runs on both builds.
/// The writes per call are printed at cleanup: about 1 (16 for the batch) before the change, 0 after.
/// </summary>
[MemoryDiagnoser]
[MarkdownExporterAttribute.GitHub]
public class FailedReadMissBenchmark
{
    private const int BatchSize = 16;
    private readonly FakeRedisConnector _redis = new();
    private IHost _host = default!;
    private ICache<string> _cache = default!;
    private long _next;
    private long _calls;
    private long _generated;
    private long _writesAtStart;

    /// <summary>The distributed lock: "off" or "on".</summary>
    [Params("off", "on")]
    public string Lock { get; set; } = "off";

    [GlobalSetup]
    public async Task Setup()
    {
        var extra = new Dictionary<string, string?>
        {
            { "Caching:Connections:Redis:ConnectionString", "fake:6379,abortConnect=false" },
            { "Caching:InMemoryRedis:DistributedLockEnabled", Lock == "on" ? "true" : "false" },
            { "Caching:InMemoryRedis:DistributedLockSkipReread", "false" },
        };
        _host = HostHelper.GetHost(0, cache: KnownCacheProviderNames.InMemoryRedis, extra: extra, configure: b => b.Services.Replace(ServiceDescriptor.Singleton<IRedisConnector>(_redis)));
        await _host.StartAsync();
        _cache = _host.Services.GetRequiredService<ICache<string>>();
        _redis.GrantLocks = true;
        _redis.ServeMultiplexer = true;
        _redis.FailReads = true;

        var before = _redis.Writes;
        var single = await SingleKey();
        var batch = await Batch();
        if (single != "generated" || batch.Length != BatchSize || batch.Any(p => p.Value != "generated"))
        {
            throw new InvalidOperationException("A get-or-add after a failed read did not return the generated value");
        }

        Console.WriteLine($"FailedReadMiss sanity (Lock={Lock}): {_redis.Writes - before} writes for 1 single and {BatchSize} batch keys, {_generated} generator runs");
        _calls = 0;
        _generated = 0;
        _writesAtStart = _redis.Writes;
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        var writes = _redis.Writes - _writesAtStart;
        await _host.StopAsync();
        _host.Dispose();
        _redis.Dispose();
        Console.WriteLine($"FailedReadMiss (Lock={Lock}): {writes} writes, {_calls} calls, {(_calls == 0 ? 0 : (double)writes / _calls):0.###} writes/call, {_generated} generated values");
    }

    [Benchmark(Baseline = true)]
    public async Task<string?> SingleKey()
    {
        _calls++;
        var result = await _cache.GetOrAddAsync($"failed-read:{Interlocked.Increment(ref _next)}@acme", GenerateOne);
        return result;
    }

    [Benchmark]
    public async Task<KeyValuePair<int, string?>[]> Batch()
    {
        _calls++;
        var entries = new KeyValuePair<CacheKey, int>[BatchSize];
        for (var i = 0; i < entries.Length; i++)
        {
            entries[i] = new($"failed-read:{Interlocked.Increment(ref _next)}@acme", i);
        }

        return await _cache.GetOrAddAsync(entries, GenerateMany);
    }

    private Task<string?> GenerateOne(CancellationToken token)
    {
        _generated++;
        return Task.FromResult<string?>("generated");
    }

    private Task<KeyValuePair<int, string?>[]> GenerateMany(int[] states, CancellationToken token)
    {
        _generated += states.Length;
        return Task.FromResult(Array.ConvertAll(states, s => new KeyValuePair<int, string?>(s, "generated")));
    }
}
