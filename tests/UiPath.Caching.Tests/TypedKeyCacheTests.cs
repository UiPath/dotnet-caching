using Microsoft.Extensions.DependencyInjection;
using NSubstitute.Extensions;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

#pragma warning disable xUnit1051 // the cases read as an application calls the cache, with the default token

public sealed class TypedKeyCacheTests : IDisposable
{
    private const string Provider = KnownCacheProviderNames.InMemory;

    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    private ServiceProvider? _services;

    private ManualTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private ICacheFactory Factory => (_services ??= new ServiceCollection()
        .AddSingleton<TimeProvider>(Clock)
        .AddLogging()
        .AddCaching(b => b.AddMemory())
        .BuildServiceProvider()).GetRequiredService<ICacheFactory>();

    [Fact]
    public async Task A_stored_false_is_found_and_a_missing_key_is_not()
    {
        var flags = Create<string, bool>("flags");
        await flags.SetAsync("on", false, Hour);

        (await flags.TryGetAsync("on")).Should().Be(new CacheValue<bool>(true, false));
        (await flags.TryGetAsync("off")).Should().Be(new CacheValue<bool>(false, false));
    }

    [Fact]
    public async Task A_write_with_no_expiration_takes_the_policy_lifetime()
    {
        var cache = Create<int, Item>("items", new CachePolicy { DistributedExpiration = TimeSpan.FromMinutes(5) });
        await cache.SetAsync(1, new Item(1));
        Clock.Advance(TimeSpan.FromMinutes(6));
        (await cache.TryGetAsync(1)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task A_get_or_add_gives_the_key_to_the_generator_and_runs_it_once()
    {
        var cache = Create<long, Item>("items");
        var runs = 0;
        Task<Item?> Load(long key, CancellationToken _) { runs++; return Task.FromResult<Item?>(new Item((int)key)); }

        (await cache.GetOrAddAsync(7L, Load, Hour)).Should().Be(new Item(7));
        (await cache.GetOrAddAsync(7L, Load, Hour)).Should().Be(new Item(7));
        runs.Should().Be(1);
    }

    [Fact]
    public async Task Contains_time_to_live_try_add_and_remove_follow_the_inner_cache()
    {
        var cache = Create<Guid, Item>("items");
        var key = Guid.NewGuid();
        (await cache.TryAddAsync(key, new Item(1), Hour)).Should().BeTrue();
        (await cache.TryAddAsync(key, new Item(2), Hour)).Should().BeFalse();
        (await cache.ContainsAsync(key)).Should().BeTrue();
        (await cache.TimeToLiveAsync(key)).Should().BeCloseTo(Hour, TimeSpan.FromSeconds(1));
        (await cache.RemoveAsync(key)).Should().BeTrue();
        (await cache.ContainsAsync(key)).Should().BeFalse();
    }

    [Fact]
    public async Task A_clear_removes_the_keys_of_the_typed_cache()
    {
        var cache = Create<string, Item>("items");
        await cache.SetAsync("a", new Item(1), Hour);
        await cache.ClearAsync();
        (await cache.TryGetAsync("a")).Found.Should().BeFalse();
    }

    [Fact]
    public async Task A_missing_key_of_a_bytes_cache_is_not_found()
    {
        var cache = Create<string, ReadOnlyMemory<byte>>("blobs");

        (await cache.TryGetAsync("none")).Found.Should().BeFalse();
    }

    [Fact]
    public async Task Stored_bytes_are_found_with_the_same_bytes()
    {
        var cache = Create<string, ReadOnlyMemory<byte>>("blobs");
        await cache.SetAsync("a", new byte[] { 1, 2, 3 }, Hour);

        var found = await cache.TryGetAsync("a");

        found.Found.Should().BeTrue();
        found.Value.ToArray().Should().Equal(1, 2, 3);
    }

    [Fact]
    public async Task A_plain_struct_is_generated_and_stored()
    {
        var cache = Create<string, int>("counts");

        (await cache.GetOrAddAsync("a", (_, _) => Task.FromResult(3), Hour)).Should().Be(3);
        (await cache.TryGetAsync("a")).Should().Be(new CacheValue<int>(true, 3));
    }

    [Fact]
    public async Task A_generated_plain_struct_keeps_its_own_expiration_and_storage()
    {
        var cache = Create<string, int>("counts", new CachePolicy { FailSafeEnabled = true });

        await cache.GetOrAddWithExpirationAsync("kept", (_, _) => Task.FromResult(new GeneratedValue<int>(1, Clock.GetUtcNow().AddMinutes(1))));
        await cache.GetOrAddWithExpirationAsync("dropped", (_, _) => Task.FromResult(new GeneratedValue<int>(2) { Storage = GeneratedStorage.None }));

        (await cache.ExpireTimeAsync("kept")).Should().BeCloseTo(Clock.GetUtcNow().AddMinutes(1), TimeSpan.FromSeconds(1));
        (await cache.ContainsAsync("dropped")).Should().BeFalse();

        await cache.GetOrAddWithExpirationAsync("skipped", (_, _) => Task.FromResult(new GeneratedValue<int>(3, Clock.GetUtcNow().AddMinutes(1)) { SkipFailSafe = true }));
        Clock.Advance(TimeSpan.FromMinutes(2));
        var again = async () => await cache.GetOrAddAsync("skipped", (_, _) => Task.FromException<int>(new IOException("down")));
        await again.Should().ThrowAsync<IOException>();
    }

    [Fact]
    public void The_name_is_the_name_of_the_provider() =>
        Create<string, Item>("items").Name.Should().Be(Factory.CreateCache(Provider).Name).And.NotBe("items");

    [Fact]
    public async Task Every_overload_forwards_the_expiration_it_is_given()
    {
        var provider = Substitute.For<ICache>();
        provider.ReturnsForAll(new ValueTask<KeyValuePair<int, Item?>[]>([]));
        var factory = Substitute.For<ICacheFactory>();
        factory.CreateCache(Provider).Returns(provider);
        var cache = factory.CreateCacheFrom(CacheDefinition.Create<int, Item>("items", Provider, new PrefixCacheKeyStrategy("items")));
        var item = new Item(1);
        KeyValuePair<int, Item>[] items = [new(1, item)];
        var until = Clock.GetUtcNow() + Hour;
        static Task<Item?> Load(int key, CancellationToken token) => Task.FromResult<Item?>(null);
        static Task<KeyValuePair<int, Item?>[]> LoadMany(int[] keys, CancellationToken token) => Task.FromResult<KeyValuePair<int, Item?>[]>([]);

        await Forwards(nameof(ICache.SetAsync), until, () => cache.SetAsync(1, item, until));
        await Forwards(nameof(ICache.SetAsync), null, () => cache.SetAsync(items));
        await Forwards(nameof(ICache.SetAsync), until, () => cache.SetAsync(items, until));
        await Forwards(nameof(ICache.TryAddAsync), null, () => cache.TryAddAsync(1, item));
        await Forwards(nameof(ICache.TryAddAsync), until, () => cache.TryAddAsync(1, item, until));
        await Forwards(nameof(ICache.GetOrAddAsync), until, () => cache.GetOrAddAsync(1, Load, until));
        await Forwards(nameof(ICache.RefreshAsync), null, () => cache.RefreshAsync(1));
        await Forwards(nameof(ICache.RefreshAsync), until, () => cache.RefreshAsync(1, until));
        await Forwards(nameof(ICache.GetOrAddAsync), null, () => cache.GetOrAddAsync([1], LoadMany));
        await Forwards(nameof(ICache.GetOrAddAsync), until, () => cache.GetOrAddAsync([1], LoadMany, until));

        async Task Forwards<T>(string member, DateTimeOffset? expiration, Func<ValueTask<T>> call)
        {
            provider.ClearReceivedCalls();
            await call();
            var received = provider.ReceivedCalls().Should().ContainSingle().Subject;
            received.GetMethodInfo().Name.Should().Be(member);
            received.GetArguments().Where(a => a is TimeSpan or DateTimeOffset).Should().Equal(expiration is { } at ? [at] : []);
        }
    }

    public void Dispose()
    {
        _services?.Dispose();
        GC.SuppressFinalize(this);
    }

    private ICache<TKey, TValue> Create<TKey, TValue>(string name, CachePolicy? policy = null) =>
        Factory.CreateCacheFrom(CacheDefinition.Create<TKey, TValue>(name, Provider, new PrefixCacheKeyStrategy(name), policy));

    public sealed record Item(int Value);
}
