namespace UiPath.Caching.Tests.Redis;

public sealed class CacheKeyspaceNameTests
{
    [Theory]
    [InlineData(false)] // plain prefix format
    [InlineData(true)]  // shard format, which wraps a name in a hash tag
    public void A_scanned_key_gives_back_the_name_the_cache_wrote(bool shard)
    {
        var keys = new PrefixCacheKeyStrategy("roles");
        var redis = RedisStrategy(shard);
        var keyspace = FactoryCacheKeyspace.Of("roles", PrefixText(keys), redis);
        var name = keys.GetCacheKey<Item>(CacheKey.Verbatim("Tenant-7")).Name;
        var redisKey = "conn:" + redis.GetRedisKey(new CacheKey(name, CacheKeyCasing.Verbatim)).ToString();

        keyspace.TryGetName(redisKey, "conn:", out var found).Should().BeTrue();
        found.Should().Be(name);
    }

    [Fact]
    public void A_name_with_a_hash_tag_of_its_own_comes_back_from_a_shard_format()
    {
        var redis = RedisStrategy(true);
        var name = PrefixText(new PrefixCacheKeyStrategy("roles")) + "{Tenant}-7";
        var redisKey = "conn:" + redis.GetRedisKey(CacheKey.Verbatim(name)).ToString();

        FactoryCacheKeyspace.Of("roles", PrefixText(new PrefixCacheKeyStrategy("roles")), redis)
            .TryGetName(redisKey, "conn:", out var found).Should().BeTrue();
        found.Should().Be(name);
    }

    [Fact]
    public void A_key_of_another_cache_gives_no_name() =>
        FactoryCacheKeyspace.Of("roles", PrefixText(new PrefixCacheKeyStrategy("roles")), RedisStrategy(false))
            .TryGetName("conn:" + RedisStrategy(false).GetRedisKey(CacheKey.Verbatim("rolesx:a")).ToString(), "conn:", out _).Should().BeFalse();

    [Theory]
    [InlineData(false, "peer:app:s:roles:a")] // not behind the connector prefix
    [InlineData(false, "con")]
    [InlineData(false, "conn:app:s:{roles:a}")] // a wrapped name where the format does not shard
    [InlineData(true, "conn:app:s:{roles:a")] // a hash tag that is never closed
    public void A_key_with_neither_head_form_gives_no_name(bool shard, string redisKey)
    {
        var keyspace = FactoryCacheKeyspace.Of("roles", PrefixText(new PrefixCacheKeyStrategy("roles")), RedisStrategy(shard));

        keyspace.TryGetName(redisKey, "conn:", out var found).Should().BeFalse();
        found.Should().BeNull();
    }

    [Fact]
    public void A_glob_character_in_the_prefix_is_escaped_in_the_scan_pattern() =>
        FactoryCacheKeyspace.Of("a[b]", PrefixText(new PrefixCacheKeyStrategy("a[b]")), RedisStrategy(false)).ScanPatterns("c*:")
            .Should().OnlyContain(p => p.Contains(@"c\*:") && p.Contains(@"a\[b\]:") && p.EndsWith('*'));

    [Fact]
    public void A_shard_format_is_scanned_in_both_head_forms() =>
        FactoryCacheKeyspace.Of("roles", PrefixText(new PrefixCacheKeyStrategy("roles")), RedisStrategy(true)).ScanPatterns("conn:")
            .Should().Equal("conn:app:s:roles:*", "conn:app:s:{roles:*");

    [Fact]
    public void A_strategy_that_is_not_a_prefix_strategy_has_no_prefix()
    {
        FactoryCacheKeyspace.TryPrefixOf(new DefaultCacheKeyStrategy(), out var prefix, out var reason).Should().BeFalse();

        prefix.Should().BeNull();
        reason.Should().Contain(nameof(DefaultCacheKeyStrategy));
    }

    [Theory]
    [InlineData(" roles", "white space")]
    [InlineData("roles ", "white space")]
    [InlineData("ro{les", "brace")]
    public void A_prefix_that_would_not_start_its_keys_is_no_prefix(string text, string cause)
    {
        FactoryCacheKeyspace.TryPrefixOf(new PrefixCacheKeyStrategy(text), out var prefix, out var reason).Should().BeFalse();

        prefix.Should().BeNull();
        reason.Should().StartWith($"The prefix '{text}").And.Contain(cause);
    }

    private static string PrefixText(ICacheKeyStrategy keys)
    {
        FactoryCacheKeyspace.TryPrefixOf(keys, out var prefix, out var reason).Should().BeTrue(reason);
        return prefix!;
    }

    private static IRedisKeyStrategy RedisStrategy(bool shard) =>
        RedisKeyStrategies.Resolve(
            new RedisCacheOptions { KeyFormat = shard ? RedisKeyFormat.Create(':', shardKey: true) : null },
            new CacheOptions { KeyNamespace = "app" },
            typeof(RedisCache));

    private sealed record Item(int Value);
}
