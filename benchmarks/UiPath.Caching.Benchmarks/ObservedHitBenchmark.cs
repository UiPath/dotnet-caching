using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Benchmarks;

/// <summary>A local hit on an observed entry: the layered cache adopted a windowed frame with a TTL of one day, by key and by the span form.</summary>
[MemoryDiagnoser]
[MarkdownExporterAttribute.GitHub]
public class ObservedHitBenchmark
{
    private const string KeyText = "observed:42";
    private static readonly CacheKey Key = KeyText;

    private readonly FakeRedisConnector _redis = new();
    private IHost _writerHost = default!;
    private IHost _host = default!;
    private ICache<string> _cache = default!;

    [GlobalSetup]
    public async Task Setup()
    {
        _writerHost = await StartAsync(KnownCacheProviderNames.Redis);
        _host = await StartAsync(KnownCacheProviderNames.InMemoryRedis);
        var writer = _writerHost.Services.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        await writer.SetAsync(Key, "value", TimeSpan.FromDays(1), policy: null);
        _redis.FrameLastWrite(DateTimeOffset.UtcNow.AddDays(1), TimeSpan.FromHours(1), TimeSpan.FromDays(1));
        _cache = _host.Services.GetRequiredService<ICache<string>>();

        // The first read goes to the fake and adopts the frame; the next ones are local.
        if (await ByKey() != "value" || _redis.Gets == 0)
        {
            throw new InvalidOperationException("The fake connector did not serve the framed value");
        }

        var gets = _redis.Gets;
        if (await ByKey() != "value" || await BySpan() != "value" || _redis.Gets != gets)
        {
            throw new InvalidOperationException("A measured call was not a local hit");
        }

        if (!await IsObservedAsync())
        {
            throw new InvalidOperationException("The local entry is not an observed one");
        }
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        var gets = _redis.Gets;
        await ByKey();
        await _host.StopAsync();
        await _writerHost.StopAsync();
        _host.Dispose();
        _writerHost.Dispose();
        _redis.Dispose();
        if (_redis.Gets != gets)
        {
            throw new InvalidOperationException("A measured call reached the fake connector");
        }
    }

    [Benchmark]
    public ValueTask<string?> ByKey() => _cache.GetAsync(Key);

    [Benchmark]
    public ValueTask<string?> BySpan()
    {
        Span<char> buffer = stackalloc char[KeyText.Length];
        KeyText.CopyTo(buffer);
        return ((ISpanKeyCache<string>)_cache).GetAsync(buffer);
    }

    private async Task<bool> IsObservedAsync()
    {
        var layered = _host.Services.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemoryRedis);
        return await layered.GetCacheEntryAsync<string>(Key, policy: null) is ObservedEntry;
    }

    private async Task<IHost> StartAsync(string cache)
    {
        var extra = new Dictionary<string, string?> { { "Caching:Connections:Redis:ConnectionString", "fake:6379,abortConnect=false" }, { "Caching:BroadcastEnabled", "false" } };
        var host = HostHelper.GetHost(0, cache: cache, topic: "RedisPubSub", extra: extra, configure: b => b.Services.Replace(ServiceDescriptor.Singleton<IRedisConnector>(_redis)));
        await host.StartAsync();
        return host;
    }
}
