using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A typed cache and a cache of <c>T</c> on a real Redis name the same keys and write the same bytes.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class TypedKeyCacheIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private const string Provider = KnownCacheProviderNames.Redis;

    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly string _app = $"tk{Guid.NewGuid():N}"[..10];
    private ServiceProvider? _node;
    private ConnectionMultiplexer? _raw;

    public static TheoryData<object, CacheKey> Keys => new()
    {
        { "Abc", "Abc" },
        { 42, 42 },
        { 42L, 42L },
        { new Guid("0f8fad5b-d9cb-469f-a165-70867728950e"), new Guid("0f8fad5b-d9cb-469f-a165-70867728950e") },
    };

    public static TheoryData<object> StructValues => [false, true, 0, new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc)];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private ICacheFactory Factory => (_node ??= BuildNode()).GetRequiredService<ICacheFactory>();

    private ConnectionMultiplexer Raw => _raw ??= ConnectionMultiplexer.Connect(fixture.ConnectionString);

    [Theory]
    [MemberData(nameof(Keys), DisableDiscoveryEnumeration = true)]
    public async Task A_typed_cache_and_a_cache_of_T_share_one_entry(object key, CacheKey asCacheKey)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        await (key switch
        {
            string text => ShareOneEntry(text, asCacheKey),
            int number => ShareOneEntry(number, asCacheKey),
            long number => ShareOneEntry(number, asCacheKey),
            _ => ShareOneEntry((Guid)key, asCacheKey),
        });
    }

    [Theory]
    [MemberData(nameof(StructValues), DisableDiscoveryEnumeration = true)]
    public async Task A_plain_struct_value_shares_its_entry_with_the_nullable_cache(object value)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        await (value switch
        {
            bool flag => ShareOneStructEntry(flag),
            int number => ShareOneStructEntry(number),
            _ => ShareOneStructEntry((DateTime)value),
        });
    }

    [Fact] // on Redis: a refresh on the memory provider drops the entry
    public async Task A_refresh_moves_the_expire_time_of_the_entry()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Factory.CreateCacheFrom(CacheDefinition.Create<Guid, Item>("items", Provider, new PrefixCacheKeyStrategy("items")));
        var key = Guid.NewGuid();
        await cache.SetAsync(key, new Item(1), Hour, Ct);

        (await cache.RefreshAsync(key, TimeSpan.FromHours(2), Ct)).Should().BeTrue();
        (await cache.ExpireTimeAsync(key, Ct)).Should().BeCloseTo(_time.GetUtcNow().AddHours(2), TimeSpan.FromSeconds(1));
    }

    public void Dispose()
    {
        _node?.Dispose();
        _raw?.Dispose();
        GC.SuppressFinalize(this);
    }

    private async Task ShareOneEntry<TKey>(TKey key, CacheKey asCacheKey)
    {
        var strategy = new PrefixCacheKeyStrategy("items");
        var typed = Factory.CreateCacheFrom(CacheDefinition.Create<TKey, Item>("items", Provider, strategy));
        var plain = Factory.CreateCache<Item>(Provider, strategy);

        await typed.SetAsync(key, new Item(1), Hour, Ct);
        (await plain.GetAsync(asCacheKey, Ct)).Should().Be(new Item(1));

        await plain.SetAsync(asCacheKey, new Item(2), Hour, Ct);
        (await typed.TryGetAsync(key, Ct)).Should().Be(new CacheValue<Item>(true, new Item(2)));
    }

    private async Task ShareOneStructEntry<TValue>(TValue value)
        where TValue : struct
    {
        var strategy = new PrefixCacheKeyStrategy("values");
        var typed = Factory.CreateCacheFrom(CacheDefinition.Create<string, TValue>("values", Provider, strategy));
        var plain = Factory.CreateCache<TValue?>(Provider, strategy);

        await typed.SetAsync("k", value, Hour, Ct);
        (await typed.TryGetAsync("k", Ct)).Should().Be(new CacheValue<TValue>(true, value));
        (await plain.GetAsync("k", Ct)).Should().Be(value);
        (await Raw.GetDatabase().StringGetAsync(RedisKeyOf("k"))).Should().Be(await BytesWrittenBy(plain, "k2", value));
    }

    private RedisKey RedisKeyOf(string name) =>
        Raw.GetServer(Raw.GetEndPoints()[0]).Keys(pattern: $"*{_app}*values:{name}").Single();

    private async Task<RedisValue> BytesWrittenBy<TValue>(ICache<TValue?> cache, string name, TValue value)
        where TValue : struct
    {
        await cache.SetAsync(name, value, Hour, Ct);
        return await Raw.GetDatabase().StringGetAsync(RedisKeyOf(name));
    }

    private ServiceProvider BuildNode() =>
        new ServiceCollection()
            .AddSingleton<TimeProvider>(_time)
            .AddLogging()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.AwaitRefresh = true);
                },
                o => o.KeyNamespace = _app)
            .BuildServiceProvider();

    private sealed record Item(int Value);
}
