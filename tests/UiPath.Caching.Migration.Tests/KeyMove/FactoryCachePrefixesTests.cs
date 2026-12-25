using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class FactoryCachePrefixesTests
{
    private static readonly CacheDefinition<Item> Units = Definition("units", "lc", KnownCacheProviderNames.Redis);

    [Fact]
    public void A_move_without_factory_caches_has_no_prefixes()
    {
        using var provider = Build();

        RouterServiceCollectionExtensions.FactoryCachePrefixes(provider, Setup()).Should().BeEmpty();
    }

    [Fact]
    public void The_prefix_is_the_start_the_applications_redis_key_strategy_gives_the_definition()
    {
        using var provider = Build();

        RouterServiceCollectionExtensions.FactoryCachePrefixes(provider, Setup(Units)).Should().Equal("app:s:lc:");
    }

    [Fact]
    public void A_shard_key_format_gives_the_unwrapped_and_the_wrapped_prefix()
    {
        using var provider = Build(redis: o => o.KeyFormat = RedisKeyFormat.Create(':', shardKey: true));

        RouterServiceCollectionExtensions.FactoryCachePrefixes(provider, Setup(Units)).Should().Equal("app:s:lc:", "app:s:{lc:");
    }

    [Fact]
    public void The_prefixes_of_several_definitions_are_listed_once_in_ordinal_order()
    {
        using var provider = Build();
        var roles = Definition("roles", "a-roles", KnownCacheProviderNames.Redis);

        RouterServiceCollectionExtensions.FactoryCachePrefixes(provider, Setup(Units, roles, Units)).Should().Equal("app:s:a-roles:", "app:s:lc:");
    }

    [Fact]
    public void A_custom_redis_key_strategy_is_refused()
    {
        using var provider = Build(redis: o => o.RedisKeyStrategyFactory = new CustomFactory());

        var act = () => RouterServiceCollectionExtensions.FactoryCachePrefixes(provider, Setup(Units));

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*custom IRedisKeyStrategy*");
    }

    [Fact]
    public void A_provider_with_a_key_strategy_of_its_own_is_refused()
    {
        using var provider = Build(layered: o => o.CacheKeyStrategy = new PrefixCacheKeyStrategy("own"));

        var act = () => RouterServiceCollectionExtensions.FactoryCachePrefixes(provider, Setup(Definition("layered", "lc", KnownCacheProviderNames.InMemoryRedis)));

        act.Should().Throw<InvalidOperationException>().WithMessage("*'layered'*provider-level CacheKeyStrategy*");
    }

    [Fact]
    public void A_layered_provider_without_a_key_strategy_of_its_own_is_accepted()
    {
        using var provider = Build(layered: _ => { });

        RouterServiceCollectionExtensions.FactoryCachePrefixes(provider, Setup(Definition("layered", "lc", KnownCacheProviderNames.InMemoryRedis))).Should().Equal("app:s:lc:");
    }

    [Fact]
    public void A_factory_cache_outside_an_instance_move_is_refused()
    {
        var builder = new RouterBuilder().UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), moves => moves.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddFactoryCache(Units));

        var act = () => builder.BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage("AddFactoryCache needs an instance move*");
    }

    [Theory]
    [InlineData(" lc")]
    [InlineData("{lc")]
    public void A_definition_whose_prefix_cannot_be_known_is_refused_when_it_is_added(string prefix)
    {
        var act = () => new KeyMoveBuilder().AddFactoryCache(Definition("units", prefix, KnownCacheProviderNames.Redis));

        act.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'units'*");
    }

    [Fact]
    public void A_definition_with_a_custom_strategy_that_declares_a_prefix_is_added()
    {
        using var provider = Build();
        var definition = CacheDefinition.Create<Item>("units", KnownCacheProviderNames.Redis, new CustomKeys(opaque: false));

        _ = new KeyMoveBuilder().AddFactoryCache(definition);

        RouterServiceCollectionExtensions.FactoryCachePrefixes(provider, Setup(definition)).Should().Equal("app:s:lc:");
    }

    [Fact]
    public void A_definition_with_an_opaque_strategy_is_refused_when_it_is_added()
    {
        var definition = CacheDefinition.Create<Item>("units", KnownCacheProviderNames.Redis, new CustomKeys(opaque: true));

        var act = () => new KeyMoveBuilder().AddFactoryCache(definition);

        act.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'units'*opaque key layout*");
    }

    [Fact]
    public void A_typed_definition_is_registered_as_a_factory_cache()
    {
        var typed = CacheDefinition.Create<int, Item>("units", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("lc"));
        var builder = new RouterBuilder().UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), moves => moves.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddFactoryCache(typed));

        var act = () => builder.BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage("AddFactoryCache needs an instance move*");
    }

    [Fact]
    public void A_typed_definition_whose_prefix_cannot_be_known_is_refused_when_it_is_added()
    {
        var typed = CacheDefinition.Create<int, Item>("units", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("{lc"));

        var act = () => new KeyMoveBuilder().AddFactoryCache(typed);

        act.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'units'*");
    }

    private static CacheDefinition<Item> Definition(string name, string prefix, string provider) =>
        CacheDefinition.Create<Item>(name, provider, new PrefixCacheKeyStrategy(prefix));

    private static KeyMoveSetup Setup(params CacheDefinition[] caches) =>
        new KeyMoveSetup([], null!, null!, null!, null, "lib:") { FactoryCaches = caches };

    private static ServiceProvider Build(Action<RedisCacheOptions>? redis = null, Action<InMemoryRedisCacheOptions>? layered = null)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(
            builder =>
            {
                builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis(o => redis?.Invoke(o));
                if (layered is not null)
                {
                    builder.AddInMemoryRedis(layered);
                }
            },
            o => o.KeyNamespace = "app");
        return services.BuildServiceProvider();
    }

    private sealed class CustomKeys(bool opaque) : ICacheKeyStrategy
    {
        public KeyLayout Layout { get; } = opaque ? KeyLayout.Opaque : new KeyLayout(':', KeyPlacement.Prefix, "lc");

        public CacheKey GetCacheKey<T>(CacheKey key) => key.WithName("lc:" + key.Name);
    }

    private sealed class CustomFactory : IRedisKeyStrategyFactory
    {
        public IRedisKeyStrategy Create(CacheOptions options, Type cacheType) => new Custom();

        public IRedisKeyStrategy Create(CacheOptions options, string differentiator) => new Custom();
    }

    private sealed class Custom : IRedisKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(CacheKey key) => "app:s:" + key.Name;
    }
}
