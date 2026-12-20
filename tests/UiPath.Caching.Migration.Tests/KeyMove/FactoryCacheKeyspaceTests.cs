using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class FactoryCacheKeyspaceTests
{
    private const string App = "app";

    [Fact]
    public void A_definition_starts_its_keys_with_the_redis_prefix_and_the_key_strategy_prefix()
    {
        var keyspace = FactoryCacheKeyspace.Of(Definition("org-unit"), Redis());

        keyspace.Head.Should().Be("app:s:org-unit:");
        keyspace.Wrapped.Should().BeFalse();
        keyspace.HeadForms.Should().Equal("app:s:org-unit:");
    }

    [Fact]
    public void The_redis_key_format_decides_the_separator() =>
        FactoryCacheKeyspace.Of(Definition("org-unit"), Redis(RedisKeyFormat.Dollar)).HeadForms.Should().Equal("app$s$org-unit:");

    [Theory]
    [InlineData("format")]
    [InlineData("obsolete_flag")]
    public void A_shard_key_format_gives_both_the_wrapped_and_the_unwrapped_start(string shard)
    {
        var keyspace = FactoryCacheKeyspace.Of(Definition("org-unit"), shard == "format" ? Redis(RedisKeyFormat.Create(':', shardKey: true)) : ObsoleteShardFlag());

        keyspace.Wrapped.Should().BeTrue();
        keyspace.Head.Should().Be("app:s:{org-unit:");
        keyspace.HeadForms.Should().Equal("app:s:org-unit:", "app:s:{org-unit:");
    }

    [Theory]
    [InlineData("no_prefix")]
    [InlineData("default")]
    public void A_key_strategy_that_does_not_name_its_keys_by_a_fixed_prefix_is_refused(string strategy)
    {
        ICacheKeyStrategy keys = strategy == "no_prefix" ? new NoPrefix() : new DefaultCacheKeyStrategy();
        var definition = CacheDefinition.Create<Item>("plain", KnownCacheProviderNames.Redis, keys);

        var act = () => FactoryCacheKeyspace.Of(definition, Redis());

        act.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'plain'*PrefixCacheKeyStrategy*");
    }

    [Theory]
    [InlineData(" org-unit")]
    [InlineData("org-unit ")]
    [InlineData("{org-unit")]
    [InlineData("org{x}")]
    public void A_prefix_that_the_key_normalization_or_a_hash_tag_would_change_is_refused(string prefix)
    {
        var definition = CacheDefinition.Create<Item>("plain", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy(prefix));

        var act = () => FactoryCacheKeyspace.PrefixOf(definition);

        act.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'plain'*");
    }

    [Theory]
    [InlineData("region_on_some_keys")]
    [InlineData("subclass_of_the_prefix_strategy")]
    [InlineData("subclass_of_the_shard_strategy")]
    public void A_redis_key_strategy_that_is_not_built_in_is_refused(string kind)
    {
        IRedisKeyStrategy redis = kind switch
        {
            "region_on_some_keys" => new RegionOnSomeKeys(),
            "subclass_of_the_prefix_strategy" => new Derived(),
            _ => new DerivedShard(),
        };

        var act = () => FactoryCacheKeyspace.Of(Definition("org-unit"), redis);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units-org-unit'*custom IRedisKeyStrategy*");
    }

    private static CacheDefinition<Item> Definition(string prefix) =>
        CacheDefinition.Create<Item>("units-" + prefix, KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy(prefix));

    private static IRedisKeyStrategy Redis(RedisKeyFormat? format = null) =>
        RedisKeyStrategies.Resolve(new RedisCacheOptions { KeyFormat = format }, new CacheOptions { KeyNamespace = App }, typeof(RedisCache));

#pragma warning disable CS0618 // The obsolete shard flag is still honored.
    private static IRedisKeyStrategy ObsoleteShardFlag() =>
        RedisKeyStrategies.Resolve(new RedisCacheOptions(), new CacheOptions { KeyNamespace = App, ShardKeyEnabled = true }, typeof(RedisCache));
#pragma warning restore CS0618

    private sealed class NoPrefix : ICacheKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Verbatim;

        public CacheKey GetCacheKey<T>(CacheKey key) => key;
    }

    private sealed class RegionOnSomeKeys : IRedisKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(CacheKey key) => key.Name.Contains("-eu", StringComparison.Ordinal) ? "eu:app:s:" + key.Name : "app:s:" + key.Name;
    }

    private sealed class Derived() : PrefixRedisKeyStrategy("app:s", ':');

    private sealed class DerivedShard() : ShardPrefixRedisKeyStrategy("app:s", ':');
}
