using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class LibraryKeyspaceTests
{
    private const string App = "app";

    [Fact]
    public void A_definition_owns_the_keys_that_start_with_the_redis_prefix_and_the_key_strategy_prefix()
    {
        var keyspace = LibraryKeyspace.Of(Definition("org-unit"), Redis());

        keyspace.StrategyPrefix.Should().Be("org-unit:");
        keyspace.Heads.Should().Equal("app:s:org-unit:");
        keyspace.Patterns.Should().Equal("app:s:org-unit:*");
        keyspace.Owns("app:s:org-unit:7").Should().BeTrue();
        keyspace.Owns("app:s:org-unit:a:b").Should().BeTrue();
    }

    [Theory]
    [InlineData("app:s:org-unit")]
    [InlineData("app:s:org-units:7")]
    [InlineData("app:s:other:7")]
    [InlineData("app:h:org-unit:7")]
    [InlineData("other:s:org-unit:7")]
    [InlineData("org-unit:7")]
    public void A_key_that_is_not_under_the_prefix_is_not_owned(string key) =>
        LibraryKeyspace.Of(Definition("org-unit"), Redis()).Owns(key).Should().BeFalse();

    [Theory]
    [InlineData(false, "app:s:org-unit:   ")]
    [InlineData(false, "app:s:org-unit:\t")]
    [InlineData(true, "app$s$org-unit: ")]
    public void A_suffix_of_white_space_alone_is_not_owned_since_the_factory_never_writes_one(bool dollar, string key)
    {
        var keyspace = LibraryKeyspace.Of(Definition("org-unit"), Redis(dollar ? RedisKeyFormat.Dollar : RedisKeyFormat.Colon));

        keyspace.Owns(key).Should().BeFalse();
        keyspace.Owns(key.TrimEnd() + (dollar ? "$" : ":") + "x ").Should().BeTrue("a suffix with a visible character is writable");
    }

    [Fact]
    public void The_redis_key_format_decides_the_separator_and_the_prefix_the_definition_owns()
    {
        var keyspace = LibraryKeyspace.Of(Definition("org-unit"), Redis(RedisKeyFormat.Dollar));

        keyspace.Heads.Should().Equal("app$s$org-unit:");
        keyspace.Owns("app$s$org-unit:7").Should().BeTrue();
        keyspace.Owns("app:s:org-unit:7").Should().BeFalse();
    }

    [Theory]
    [InlineData("format")]
    [InlineData("legacy")]
    public void A_shard_key_format_gives_the_definition_the_wrapped_beginning_and_owns_only_the_keys_the_format_writes(string shard)
    {
        var keyspace = LibraryKeyspace.Of(Definition("org-unit"), shard == "format" ? Redis(RedisKeyFormat.Create(':', shardKey: true)) : LegacyShard());

        keyspace.Heads.Should().Equal("app:s:{org-unit:");
        keyspace.Patterns.Should().Equal("app:s:{org-unit:*");
        keyspace.Owns("app:s:{org-unit:7}").Should().BeTrue("the format wraps a caller key that has no tag");
        keyspace.Owns("app:s:{org-unit:a:b}").Should().BeTrue();
        keyspace.Owns("app:s:{org-unit:}").Should().BeTrue("a cache given an empty or null caller key writes the wrapped prefix alone");
        keyspace.Patterns.Should().NotContain(pattern => GlobPatterns.Matches(pattern, "app:s:stray"), "no scan reaches a key of another cache");
        keyspace.Patterns.Should().NotContain(pattern => GlobPatterns.Matches(pattern, "app:s:{role:1}"));
    }

    [Theory]
    [InlineData("app:s:org-unit:7", "an unwrapped key is one the format never writes")]
    [InlineData("app:s:org-unit:7{x}", "a caller's own tag leaves the name as it is, outside the wrapped beginning")]
    [InlineData("app:s:{org-unit:7}x", "text after the closing brace")]
    [InlineData("app:s:{org-unit:7", "no closing brace")]
    [InlineData("app:s:{org-unit:7{x}}", "a brace inside the wrapped name")]
    [InlineData("app:s:{org-unit:{x}}", "a tag inside the wrapped name")]
    [InlineData("app:s:{org-unit:}7}", "a stray closing brace")]
    public void Under_a_shard_key_format_a_key_that_is_not_exactly_the_wrapped_form_is_not_owned(string key, string because)
    {
        var keyspace = LibraryKeyspace.Of(Definition("org-unit"), Redis(RedisKeyFormat.Create(':', shardKey: true)));

        keyspace.Owns(key).Should().BeFalse(because);
    }

    [Fact]
    public void Without_sharding_a_key_with_braces_is_owned_as_it_is_written()
    {
        var keyspace = LibraryKeyspace.Of(Definition("org-unit"), Redis());

        keyspace.Owns("app:s:org-unit:7{x}").Should().BeTrue();
        keyspace.Owns("app:s:org-unit:").Should().BeTrue("a cache given an empty or null caller key writes the prefix alone");
    }

    [Theory]
    [InlineData("no_prefix")]
    [InlineData("default")]
    [InlineData("numeric_ids")]
    public void A_key_strategy_that_does_not_name_its_keys_by_a_fixed_prefix_is_refused(string strategy)
    {
        ICacheKeyStrategy keys = strategy switch
        {
            "no_prefix" => new NoPrefix(),
            "default" => new DefaultCacheKeyStrategy(),
            _ => new NumericIds(),
        };
        var definition = LibraryCacheDefinition.Create<Item>("plain", KnownCacheProviderNames.Redis, keys);

        var act = () => LibraryKeyspace.Of(definition, Redis());

        act.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'plain'*PrefixCacheKeyStrategy*");
    }

    [Theory]
    [InlineData(" org-unit")]
    [InlineData("org-unit ")]
    [InlineData("\torg")]
    [InlineData("{org-unit")]
    [InlineData("org-unit}")]
    [InlineData("org{x}")]
    public void A_prefix_that_the_key_normalization_or_a_hash_tag_would_change_is_refused(string prefix)
    {
        var definition = LibraryCacheDefinition.Create<Item>("plain", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy(prefix));

        var act = () => LibraryKeyspace.PrefixOf(definition);

        act.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'plain'*");
    }

    [Theory]
    [InlineData("substitute")]
    [InlineData("length_before_name")]
    [InlineData("region_on_some_keys")]
    [InlineData("subclass_of_the_prefix_strategy")]
    [InlineData("subclass_of_the_shard_strategy")]
    public void A_redis_key_strategy_the_library_does_not_build_is_refused_whatever_its_probe_keys_look_like(string kind)
    {
        IRedisKeyStrategy redis = kind switch
        {
            "substitute" => Substitute.For<IRedisKeyStrategy>(),
            "length_before_name" => new LengthBeforeName(),
            "region_on_some_keys" => new RegionOnSomeKeys(),
            "subclass_of_the_prefix_strategy" => new Derived(),
            _ => new DerivedShard(),
        };

        var act = () => LibraryKeyspace.Of(Definition("org-unit"), redis);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units-org-unit'*custom IRedisKeyStrategy*");
    }
    [Theory]
    [InlineData("org", "org", true)]
    [InlineData("org", "org:unit", true)]
    [InlineData("org:unit", "org", true)]
    [InlineData("org", "org-unit", false)]
    [InlineData("org-unit", "org", false)]
    [InlineData("org", "unit", false)]
    [InlineData("org-unit", "org-unit-id-per-key", false)]
    [InlineData("user-folder-permissions", "user-folder-permissions-generation", false)]
    [InlineData("user-folder-permissions", "user-folder-permissions:generation", true)]
    public void Two_definitions_overlap_when_the_keys_of_one_can_be_the_keys_of_the_other(string first, string second, bool overlap)
    {
        var a = LibraryKeyspace.Of(Definition(first), Redis());
        var b = LibraryKeyspace.Of(Definition(second), Redis());

        a.Overlaps(b).Should().Be(overlap);
        b.Overlaps(a).Should().Be(overlap);
    }

    [Fact]
    public void The_pattern_escapes_glob_characters_of_the_key_namespace()
    {
        var strategy = new CacheOptions { KeyNamespace = "a*b", Separator = ':' };
        var keyspace = LibraryKeyspace.Of(Definition("org"), RedisKeyStrategies.Resolve(new RedisCacheOptions(), strategy, typeof(RedisCache)));

        keyspace.Patterns.Should().Equal(@"a\*b:s:org:*");
        GlobPatterns.Matches(keyspace.Patterns[0], "a*b:s:org:1").Should().BeTrue();
        GlobPatterns.Matches(keyspace.Patterns[0], "axb:s:org:1").Should().BeFalse();
    }

    private static LibraryCacheDefinition<Item> Definition(string prefix) =>
        LibraryCacheDefinition.Create<Item>("units-" + prefix, KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy(prefix));

    private static IRedisKeyStrategy Redis(RedisKeyFormat? format = null) =>
        RedisKeyStrategies.Resolve(new RedisCacheOptions { KeyFormat = format }, new CacheOptions { KeyNamespace = App }, typeof(RedisCache));

#pragma warning disable CS0618 // The legacy shard flag is still honored.
    private static IRedisKeyStrategy LegacyShard() =>
        RedisKeyStrategies.Resolve(new RedisCacheOptions(), new CacheOptions { KeyNamespace = App, ShardKeyEnabled = true }, typeof(RedisCache));
#pragma warning restore CS0618

    private sealed class NoPrefix : ICacheKeyStrategy
    {
        public CacheKey GetCacheKey<T>(CacheKey key) => key;
    }

    // Accepts only numeric ids, and throws for any other key.
    private sealed class NumericIds : ICacheKeyStrategy
    {
        public CacheKey GetCacheKey<T>(CacheKey key) =>
            long.TryParse(key.Name, out _) ? key.WithName("id:" + key.Name) : throw new ArgumentException("numbers only");
    }

    // The keys of the examples that probes alone would pass: a part that depends on the name, and a part on only some keys.
    private sealed class LengthBeforeName : IRedisKeyStrategy
    {
        public RedisKey GetRedisKey(CacheKey key) => "app:s:" + key.Name.Length.ToString(System.Globalization.CultureInfo.InvariantCulture) + ":" + key.Name;
    }

    private sealed class RegionOnSomeKeys : IRedisKeyStrategy
    {
        public RedisKey GetRedisKey(CacheKey key) => key.Name.Contains("-eu", StringComparison.Ordinal) ? "eu:app:s:" + key.Name : "app:s:" + key.Name;
    }

    private sealed class Derived() : PrefixRedisKeyStrategy("app:s", ':')
    {
        public override RedisKey GetRedisKey(CacheKey key) => base.GetRedisKey(key);
    }

    private sealed class DerivedShard() : ShardPrefixRedisKeyStrategy("app:s", ':')
    {
        public override RedisKey GetRedisKey(CacheKey key) => base.GetRedisKey(key);
    }
}
