using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Config;
using RunStrategy = BenchmarkDotNet.Engines.RunStrategy;

namespace UiPath.Caching.Benchmarks;

/// <summary>A memory-only cache with shipped defaults: miss, batch miss, remove, set then remove and hit.</summary>
[MemoryDiagnoser]
[SimpleJob(RunStrategy.Throughput, warmupCount: 5, iterationCount: 15, invocationCount: Ops, launchCount: 1)]
[MarkdownExporterAttribute.GitHub]
public class MemoryOnlyMissRemoveBenchmark
{
    private const int Batch = 10;
    private const int Ops = 50_000;
    private const int Pool = Ops;

    private IHost _host = default!;
    private ICache<string> _cache = default!;
    private CacheKey[] _keys = default!;
    private KeyValuePair<CacheKey, int>[][] _batches = default!;
    private CacheKey _hit;
    private CacheKey _removeKey;
    private int _next;

    [GlobalSetup]
    public async Task Setup()
    {
        _host = new HostBuilder()
            .ConfigureAppConfiguration(c => c.AddInMemoryCollection(new Dictionary<string, string?>
            {
                { "Caching:SourceUri", "urn:bench" },
                { "Caching:DefaultCache", KnownCacheProviderNames.InMemory },
            }))
            .ConfigureCaching(x => x.AddMemory())
            .Build();
        await _host.StartAsync();
        _cache = _host.Services.GetRequiredService<ICache<string>>();
        _keys = new CacheKey[Pool];
        for (var i = 0; i < Pool; i++)
        {
            _keys[i] = (CacheKey)$"bench:miss:{i}";
        }

        _batches = new KeyValuePair<CacheKey, int>[Pool][];
        for (var i = 0; i < _batches.Length; i++)
        {
            _batches[i] = new KeyValuePair<CacheKey, int>[Batch];
            for (var j = 0; j < Batch; j++)
            {
                _batches[i][j] = new((CacheKey)$"bench:batch:{i}:{j}", j);
            }
        }

        _hit = (CacheKey)"bench:hit";
        _removeKey = (CacheKey)"bench:remove";
        await _cache.SetAsync(_hit, "value");
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await _host.StopAsync();
        _host.Dispose();
    }

    [IterationSetup(Targets = [nameof(GetOrAddMiss), nameof(BatchGetOrAddMiss)])]
    public void ClearKeys()
    {
        _next = 0;
        for (var i = 0; i < Pool; i += 500)
        {
            _cache.RemoveManyAsync(_keys.AsSpan(i, 500).ToArray()).AsTask().GetAwaiter().GetResult();
        }

        foreach (var batch in _batches)
        {
            _cache.RemoveManyAsync(batch.Select(e => e.Key).ToArray()).AsTask().GetAwaiter().GetResult();
        }
    }

    [IterationSetup(Target = nameof(RemoveExisting))]
    public void FillKeys()
    {
        _next = 0;
        for (var i = 0; i < Pool; i++)
        {
            _cache.SetAsync(_keys[i], "value").AsTask().GetAwaiter().GetResult();
        }
    }

    [Benchmark]
    public ValueTask<string?> GetOrAddMiss() => _cache.GetOrAddAsync(_keys[_next++], static _ => Task.FromResult<string?>("value"));

    [Benchmark]
    public async Task<int> BatchGetOrAddMiss()
    {
        var entries = _batches[_next++];
        var result = await _cache.GetOrAddAsync<int>(entries, static (states, _) => Task.FromResult(Array.ConvertAll(states, s => new KeyValuePair<int, string?>(s, "value"))));
        return result.Length;
    }

    [Benchmark]
    public ValueTask<bool> RemoveExisting() => _cache.RemoveAsync(_keys[_next++]);

    [Benchmark]
    public async Task<bool> SetThenRemove()
    {
        await _cache.SetAsync(_removeKey, "value");
        return await _cache.RemoveAsync(_removeKey);
    }

    [Benchmark]
    public ValueTask<string?> L1Hit() => _cache.GetAsync(_hit);
}
