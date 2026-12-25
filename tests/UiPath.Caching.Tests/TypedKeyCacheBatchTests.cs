using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

#pragma warning disable xUnit1051 // the cases read as an application calls the cache, with the default token

public sealed class TypedKeyCacheBatchTests : IDisposable
{
    private const string Provider = KnownCacheProviderNames.InMemoryRedis;

    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly CachePeers _peers;

    public TypedKeyCacheBatchTests() => _peers = new CachePeers(_clock);

    [Fact]
    public async Task A_batch_read_answers_in_the_order_of_the_keys_with_a_repeated_key()
    {
        var cache = Create<int, Item>("items");
        await cache.SetAsync(1, new Item(1), Hour);
        await Create<int, Item>("items", "writer").SetAsync(3, new Item(3), Hour); // key 3 is in the shared tier only

        var found = await cache.TryGetAsync([3, 2, 1, 3]);

        found.Select(v => v.Found).Should().Equal(true, false, true, true);
        found.Select(v => v.Value).Should().Equal(new Item(3), null, new Item(1), new Item(3));
    }

    [Fact]
    public async Task An_empty_batch_answers_empty_without_a_store_call()
    {
        var provider = Substitute.For<ICache>();
        var cache = Over<int, Item>(provider);
        (await cache.TryGetAsync([])).Should().BeEmpty();
        (await cache.RemoveAsync([])).Should().BeTrue();
        (await cache.GetOrAddAsync([], (_, _) => Task.FromResult<KeyValuePair<int, Item?>[]>([]), Hour)).Should().BeEmpty();
        provider.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public async Task A_batch_get_or_add_loads_the_missing_keys_once_in_order()
    {
        var cache = Create<int, Item>("items");
        await cache.SetAsync(2, new Item(2), Hour);
        int[]? asked = null;

        var found = await cache.GetOrAddAsync(
            [1, 2, 3, 4],
            (keys, _) => { asked = keys; return Task.FromResult<KeyValuePair<int, Item?>[]>([new(3, new Item(3)), new(1, new Item(1)), new(9, new Item(9))]); },
            Hour);

        asked.Should().Equal(1, 3, 4);
        found.Select(v => v.Found).Should().Equal(true, true, true, false);
        found.Select(v => v.Value).Should().Equal(new Item(1), new Item(2), new Item(3), null);
        (await cache.TryGetAsync(9)).Found.Should().BeFalse();   // an extra pair is not stored
    }

    [Fact]
    public async Task A_null_key_is_refused()
    {
        var cache = Create<string, Item>("items");
        var act = async () => await cache.TryGetAsync((string)null!);
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_batch_read_finds_its_keys_under_a_provider_key_strategy(bool layered)
    {
        var cache = Versioned<int, Item>(layered);
        await cache.SetAsync(1, new Item(1), Hour);
        await (layered ? Versioned<int, Item>(layered, "writer") : cache).SetAsync(3, new Item(3), Hour);

        var found = await cache.TryGetAsync([3, 2, 1, 3]);

        found.Select(v => v.Found).Should().Equal(true, false, true, true);
        found.Select(v => v.Value).Should().Equal(new Item(3), null, new Item(1), new Item(3));
    }

    [Fact]
    public async Task A_batch_get_or_add_under_a_provider_key_strategy_loads_the_missing_keys_once()
    {
        var cache = Versioned<int, Item>(layered: false);
        await cache.SetAsync(2, new Item(2), Hour);
        List<int[]> asked = [];
        Task<KeyValuePair<int, Item?>[]> Load(int[] keys, CancellationToken _)
        {
            asked.Add(keys);
            return Task.FromResult(Array.ConvertAll(keys, k => KeyValuePair.Create(k, (Item?)new Item(k))));
        }

        var first = await cache.GetOrAddAsync([3, 2, 1], Load, Hour);
        var second = await cache.GetOrAddAsync([3, 2, 1], Load, Hour);

        asked.Should().ContainSingle().Which.Should().Equal(3, 1);
        first.Select(v => v.Value).Should().Equal(new Item(3), new Item(2), new Item(1));
        second.Should().Equal(first);
    }

    [Fact]
    public async Task A_batch_set_and_remove_under_a_provider_key_strategy_reach_every_key()
    {
        var cache = Versioned<int, Item>(layered: false);
        await cache.SetAsync([new(1, new Item(1)), new(2, new Item(2))], Hour);

        (await cache.TryGetAsync([1, 2])).Select(v => v.Value).Should().Equal(new Item(1), new Item(2));
        (await cache.RemoveAsync([1, 2])).Should().BeTrue();
        (await cache.TryGetAsync([1, 2])).Select(v => v.Found).Should().Equal(false, false);
    }

    [Fact]
    public async Task A_batch_read_over_a_provider_that_answers_by_name_follows_the_order_of_the_keys()
    {
        var provider = Substitute.For<ICache>();
        ValueTaskStubs.Returns(provider.GetAsync<Item>(Arg.Any<CacheKey[]>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()), [new("items:1", new Item(1)), new("items:3", new Item(3))]);

        var found = await Over<int, Item>(provider).TryGetAsync([3, 2, 1, 3]);

        found.Select(v => v.Value).Should().Equal(new Item(3), null, new Item(1), new Item(3));
    }

    [Fact]
    public async Task A_batch_that_answers_later_gives_each_key_its_value()
    {
        var provider = Substitute.For<ICache>();
        var read = new TaskCompletionSource<KeyValuePair<CacheKey, Item?>[]>();
        ValueTaskStubs.Returns(provider.GetAsync<Item>(Arg.Any<CacheKey[]>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()), new ValueTask<KeyValuePair<CacheKey, Item?>[]>(read.Task));
        var generated = new TaskCompletionSource<KeyValuePair<int, Item?>[]>();

        var found = Over<int, Item>(provider).TryGetAsync([1, 2]).AsTask();
        var added = Create<int, Item>("items").GetOrAddAsync([1, 2], (_, _) => generated.Task, Hour).AsTask();
        found.IsCompleted.Should().BeFalse();
        added.IsCompleted.Should().BeFalse();
        read.SetResult([new("items:2", new Item(2))]);
        generated.SetResult([new(2, new Item(2))]);

        (await found).Should().Equal(default, new CacheValue<Item>(true, new Item(2)));
        (await added).Should().Equal(default, new CacheValue<Item>(true, new Item(2)));
    }

    [Fact]
    public async Task A_repeated_missing_key_is_generated_once_and_found_at_every_place()
    {
        var cache = Create<int, Item>("items");
        List<int[]> asked = [];

        var found = await cache.GetOrAddAsync(
            [1, 1, 2],
            (keys, _) => { asked.Add(keys); return Task.FromResult(Array.ConvertAll(keys, k => KeyValuePair.Create(k, (Item?)new Item(k)))); },
            Hour);

        asked.Should().ContainSingle().Which.Should().Equal(1, 2);
        found.Should().Equal(new CacheValue<Item>(true, new Item(1)), new CacheValue<Item>(true, new Item(1)), new CacheValue<Item>(true, new Item(2)));
    }

    [Fact]
    public async Task A_batch_of_plain_structs_is_stored_and_generated()
    {
        var cache = Create<int, bool>("flags");
        await cache.SetAsync([new(1, false), new(2, true)], Hour);

        var found = await cache.GetOrAddAsync([1, 2, 3], (keys, _) => Task.FromResult(Array.ConvertAll(keys, k => KeyValuePair.Create(k, false))), Hour);

        found.Should().Equal(new CacheValue<bool>(true, false), new CacheValue<bool>(true, true), new CacheValue<bool>(true, false));
        (await cache.TryGetAsync([3, 2])).Should().Equal(new CacheValue<bool>(true, false), new CacheValue<bool>(true, true));
    }

    public void Dispose() => _peers.Dispose();

    private static ICache<TKey, TValue> Over<TKey, TValue>(ICache provider)
    {
        var factory = Substitute.For<ICacheFactory>();
        factory.CreateCache(Provider).Returns(provider);
        return factory.CreateCacheFrom(CacheDefinition.Create<TKey, TValue>("items", Provider, new PrefixCacheKeyStrategy("items")));
    }

    private ICache<TKey, TValue> Create<TKey, TValue>(string name, string node = "reader")
    {
        var factory = Substitute.For<ICacheFactory>();
        var cache = _peers.Add(node, clock: _clock, localClock: _clock).Cache;
        factory.CreateCache(Provider).Returns(cache);
        return factory.CreateCacheFrom(CacheDefinition.Create<TKey, TValue>(name, Provider, new PrefixCacheKeyStrategy(name)));
    }

    private ICache<TKey, TValue> Versioned<TKey, TValue>(bool layered, string node = "reader")
    {
        var strategy = new PrefixCacheKeyStrategy("v2");
        var cache = layered
            ? _peers.Add(node, new InMemoryRedisCacheOptions { CacheKeyStrategy = strategy }, clock: _clock, localClock: _clock).Cache
            : InMemoryMultilayer.Cache(new InMemoryCacheOptions { CacheKeyStrategy = strategy }, clock: _clock);
        var factory = Substitute.For<ICacheFactory>();
        factory.CreateCache(Provider).Returns(cache);
        return factory.CreateCacheFrom(CacheDefinition.Create<TKey, TValue>("items", Provider, new PrefixCacheKeyStrategy("items")));
    }

    public sealed record Item(int Value);
}
