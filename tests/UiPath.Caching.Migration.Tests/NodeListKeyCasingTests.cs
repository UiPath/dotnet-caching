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
        var before = CacheKey.DefaultCasing;
        CacheKey.DefaultCasing = casing;
        try
        {
            var stack = new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance };
            RouterServiceCollectionExtensions.NodeListKey(new CacheOptions(), stack).Should().Be((RedisKey)expected);
            RouterServiceCollectionExtensions.NodeListKey(new CacheOptions { KeyNamespace = "App", Separator = '$' }, new RedisCacheOptions())
                .Should().Be((RedisKey)withNamespace);
        }
        finally
        {
            CacheKey.DefaultCasing = before;
        }
    }
}
