using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Config;

namespace UiPath.Caching.Benchmarks;

/// <summary>A local hit on a plain entry of a layered cache with no Redis: the string cache, the hash cache and a get-or-add with an explicit expiration. Public members only, so the file builds against the base too.</summary>
[MemoryDiagnoser]
[MarkdownExporterAttribute.GitHub]
public class PlainHitGateBenchmark
{
    private const string KeyText = "user:42";
    private const string HashKeyText = "hash:42";
    private const string Field = "name";
    private static readonly CacheKey Key = KeyText;
    private static readonly CacheKey HashKey = HashKeyText;
    private static readonly DateTimeOffset Expiration = DateTimeOffset.UtcNow.AddDays(1);

    private IHost _host = default!;
    private ICache<string> _cache = default!;
    private IHashCache<string> _hash = default!;

    [GlobalSetup]
    public async Task Setup()
    {
        _host = HostHelper.GetHost(0, cache: KnownCacheProviderNames.InMemory);
        await _host.StartAsync();
        _cache = _host.Services.GetRequiredService<ICache<string>>();
        _hash = _host.Services.GetRequiredService<IHashCache<string>>();
        await _cache.SetAsync(Key, "value", Expiration);
        await _hash.SetAsync(HashKey, new Dictionary<string, string?> { [Field] = "value" }, new HashCacheEntryOptions(Expiration, null, null, HashCacheSetOption.HashReplace));

        if (await R1() != "value" || await R2() != "value" || await R3() != "value" || await R4() != "value" || (await R5()).Count != 1 || await R6() != "value")
        {
            throw new InvalidOperationException("A measured call did not answer from the local tier");
        }
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        await _host.StopAsync();
        _host.Dispose();
    }

    /// <summary>The string cache by key.</summary>
    [Benchmark]
    public ValueTask<string?> R1() => _cache.GetAsync(Key);

    /// <summary>The string cache by the public span form. On .NET 8 the call takes the key-path fallback.</summary>
    [Benchmark]
    public ValueTask<string?> R2()
    {
        Span<char> buffer = stackalloc char[KeyText.Length];
        KeyText.CopyTo(buffer);
        return ((ISpanKeyCache<string>)_cache).GetAsync(buffer);
    }

    /// <summary>A hash field by key.</summary>
    [Benchmark]
    public ValueTask<string?> R3() => _hash.GetItemAsync(HashKey, Field);

    /// <summary>A hash field by the public span form. On .NET 8 the call takes the key-path fallback.</summary>
    [Benchmark]
    public ValueTask<string?> R4()
    {
        Span<char> buffer = stackalloc char[HashKeyText.Length];
        HashKeyText.CopyTo(buffer);
        return ((ISpanKeyHashCache<string>)_hash).GetItemAsync(buffer, Field);
    }

    /// <summary>A whole hash by key.</summary>
    [Benchmark]
    public ValueTask<IDictionary<string, string?>> R5() => _hash.GetAsync(HashKey);

    /// <summary>A get-or-add hit with an explicit expiration, by key.</summary>
    [Benchmark]
    public ValueTask<string?> R6() => _cache.GetOrAddAsync(Key, static _ => throw new InvalidOperationException("miss"), Expiration);
}
