using StackExchange.Redis;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests;

[Collection(CacheKeyCasingCollection.Name)]
public sealed class NodeListKeyCasingTests
{
    [Theory]
    [InlineData(CacheKeyCasing.Insensitive, "caching:nodes", "app$s$caching$nodes")]
    [InlineData(CacheKeyCasing.Sensitive, "Caching:Nodes", "app$s$Caching$Nodes")]
    public void The_node_list_key_is_the_one_the_stack_uses(CacheKeyCasing casing, string expected, string withNamespace)
    {
        using var scope = new CacheKeyCasingScope();
        CacheKey.DefaultCasing = casing;
        var stack = new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance };

        RouterServiceCollectionExtensions.NodeListKey(new CacheOptions(), stack).Should().Be((RedisKey)expected);
        RouterServiceCollectionExtensions.NodeListKey(new CacheOptions { KeyNamespace = "App", Separator = '$' }, new RedisCacheOptions())
            .Should().Be((RedisKey)withNamespace);
    }

    [Theory]
    [InlineData(CacheKeyCasing.Insensitive, CacheKeyCasing.Sensitive)]
    [InlineData(CacheKeyCasing.Sensitive, CacheKeyCasing.Insensitive)]
    public void A_casing_scope_puts_back_the_casing_it_found(CacheKeyCasing found, CacheKeyCasing set)
    {
        using var outer = new CacheKeyCasingScope();
        CacheKey.DefaultCasing = found;

        using (new CacheKeyCasingScope())
        {
            CacheKey.DefaultCasing = set;
        }

        CacheKey.DefaultCasing.Should().Be(found);
    }
}
