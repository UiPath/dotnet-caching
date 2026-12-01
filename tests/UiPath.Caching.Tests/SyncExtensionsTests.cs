using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>The blocking GetOrAdd wrappers pass their generator as state to a static lambda; a real cache and a proxy answer them as before.</summary>
public class SyncExtensionsTests
{
    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void The_sync_wrappers_run_the_generator_on_a_miss_and_not_on_a_hit()
    {
        using var inner = InMemoryMultilayer.Cache(clock: Clock);
        var cache = new Cache<string>(inner);
        using var innerHash = InMemoryMultilayer.HashCache(clock: Clock);
        var hash = new HashCache<string>(innerHash);
        var calls = 0;
        string? Load()
        {
            calls++;
            return "v";
        }

        IDictionary<string, string?> LoadHash()
        {
            calls++;
            return new Dictionary<string, string?> { ["f"] = "v" };
        }

        KeyValuePair<CacheKey, string?>[] LoadMany(CacheKey[] keys)
        {
            calls++;
            return [.. keys.Select(k => new KeyValuePair<CacheKey, string?>(k, "m"))];
        }

        cache.GetOrAdd("a", Load, Ct).Should().Be("v");
        cache.GetOrAdd("a", Load, TimeSpan.FromMinutes(1), Ct).Should().Be("v");
        cache.GetOrAdd("b", Load, Clock.GetUtcNow().AddMinutes(1), Ct).Should().Be("v");
        hash.GetOrAdd("h", LoadHash, Ct)["f"].Should().Be("v");
        hash.GetOrAdd("h", LoadHash, TimeSpan.FromMinutes(1), Ct)["f"].Should().Be("v");
        cache.GetOrAdd(["c", "d"], LoadMany, Ct).Select(e => e.Value).Should().Equal("m", "m");
        cache.GetOrAdd(["c", "d"], LoadMany, TimeSpan.FromMinutes(1), Ct).Select(e => e.Value).Should().Equal("m", "m");

        calls.Should().Be(4, "one miss each for a, b, h and the batch");
    }

    [Fact]
    public void A_proxy_answers_the_sync_wrappers_from_its_setups()
    {
        var cache = Substitute.For<ICache<string>>();
        ValueTaskStubs.Returns(
            cache.GetOrAddAsync(Arg.Any<CacheKey>(), Arg.Any<Func<string?>>(), Arg.Any<Func<Func<string?>, CancellationToken, Task<string?>>>(), Ct),
            call => new ValueTask<string?>(call.Arg<Func<Func<string?>, CancellationToken, Task<string?>>>()(call.Arg<Func<string?>>(), Ct)));
        ValueTaskStubs.Returns(
            cache.GetOrAddAsync(Arg.Any<KeyValuePair<CacheKey, CacheKey>[]>(), Arg.Any<Func<CacheKey[], KeyValuePair<CacheKey, string?>[]>>(), Arg.Any<Func<Func<CacheKey[], KeyValuePair<CacheKey, string?>[]>, CacheKey[], CancellationToken, Task<KeyValuePair<CacheKey, string?>[]>>>(), Ct),
            call => new ValueTask<KeyValuePair<CacheKey, string?>[]>(call.Arg<Func<Func<CacheKey[], KeyValuePair<CacheKey, string?>[]>, CacheKey[], CancellationToken, Task<KeyValuePair<CacheKey, string?>[]>>>()(
                call.Arg<Func<CacheKey[], KeyValuePair<CacheKey, string?>[]>>(), [.. call.Arg<KeyValuePair<CacheKey, CacheKey>[]>().Select(e => e.Value)], Ct)));
        var hash = Substitute.For<IHashCache<string>>();
        ValueTaskStubs.Returns(
            hash.GetOrAddAsync(Arg.Any<CacheKey>(), Arg.Any<Func<IDictionary<string, string?>>>(), Arg.Any<Func<Func<IDictionary<string, string?>>, CancellationToken, Task<IDictionary<string, string?>>>>(), Ct),
            call => new ValueTask<IDictionary<string, string?>>(call.Arg<Func<Func<IDictionary<string, string?>>, CancellationToken, Task<IDictionary<string, string?>>>>()(call.Arg<Func<IDictionary<string, string?>>>(), Ct)));

        cache.GetOrAdd("k", () => "v", Ct).Should().Be("v");
        cache.GetOrAdd(["k"], keys => [.. keys.Select(k => new KeyValuePair<CacheKey, string?>(k, "m"))], Ct).Single().Value.Should().Be("m");
        hash.GetOrAdd("k", () => new Dictionary<string, string?> { ["f"] = "v" }, Ct)["f"].Should().Be("v");
    }

    [Fact]
    public void A_cache_without_its_own_blocking_reads_answers_the_sync_get_from_its_async_member()
    {
        using var inner = InMemoryMultilayer.Cache(clock: Clock);
        var cache = new Cache<string>(inner);

        cache.Get("a", Ct).Should().BeNull();
        cache.Set("a", "v", Ct).Should().BeTrue();
        cache.Get("a", Ct).Should().Be("v");
    }
}
