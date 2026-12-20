using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>The one rule that keeps a library cache apart from every other family of keys: the text its keys start with is no start of, and is not started by, the text theirs start with.</summary>
public sealed class LibraryHeadsTests
{
    private const string App = "app";

    [Fact]
    public void A_shard_format_leaves_the_brace_out_of_the_text_every_key_of_the_cache_starts_with()
    {
        var plain = LibraryKeyspace.Of(Units(), Redis());
        var shard = LibraryKeyspace.Of(Units(), Redis(RedisKeyFormat.Create(':', shardKey: true)));

        plain.LiteralHead.Should().Be("app:s:units:");
        shard.Head.Should().Be("app:s:{units:", "a plain name is wrapped in one tag");
        shard.LiteralHead.Should().Be("app:s:units:", "a caller key that holds a tag of its own is written without the wrapper, so a tagged key starts at the prefix");
    }

    [Fact]
    public void A_routed_pattern_over_the_keys_of_a_library_cache_that_shards_them_is_refused_whatever_the_tag_of_a_key()
    {
        var shard = LibraryKeyspace.Of(Units(), Redis(RedisKeyFormat.Create(':', shardKey: true)));

        var act = () => LibraryHeads.Require([("units", shard.HeadForms)], [("the key move cache 'items'", GlobPatterns.LiteralHead("app:s:units:*"))]);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*'app:s:units:'*'items'*same key*");
    }

    [Theory]
    [InlineData("app:s:units", "a namespace the router names its streams under, which the library prefix lies inside")]
    [InlineData("app:s:units:and:more", "a namespace inside the library prefix")]
    [InlineData("app:s:", "a namespace that holds the library prefix")]
    [InlineData("", "a family whose head cannot be bounded")]
    public void A_family_whose_head_starts_or_is_started_by_the_head_of_a_library_cache_is_refused(string family, string why)
    {
        var act = () => LibraryHeads.Require([("units", ["app:s:units:"])], [("the router's streams", family)]);

        act.Should().Throw<InvalidOperationException>(why).WithMessage("*'units'*router's streams*same key*");
    }

    [Fact]
    public void A_family_apart_from_every_library_cache_and_one_that_does_not_exist_are_accepted()
    {
        var act = () => LibraryHeads.Require([("units", ["app:s:units:"])], [("the router's streams", "app:st:"), ("the node list", "app:s:roles:nodes"), ("the lock", null)]);

        act.Should().NotThrow();
    }

    [Fact]
    public void The_router_and_the_application_stream_namespaces_are_held_to_the_rule()
    {
        var streams = InstanceStreams.Of([], new Dictionary<string, RoutedEntry>(), new CacheOptions { KeyNamespace = "app:s:units" });
        using var root = new ServiceCollection().BuildServiceProvider();
        var asApplication = new InstanceStreams([], "router:st:") { ApplicationPrefix = "app:s:units:st:" };

        var router = () => LibraryHeads.Require([("units", ["app:s:units:"])], RouterServiceCollectionExtensions.ReservedFamilies(root, new RouterBuilder(), streams));
        var application = () => LibraryHeads.Require([("units", ["app:s:units:"])], RouterServiceCollectionExtensions.ReservedFamilies(root, new RouterBuilder(), asApplication));
        var apart = () => LibraryHeads.Require([("units", ["app:s:units:"])], RouterServiceCollectionExtensions.ReservedFamilies(root, new RouterBuilder(), new InstanceStreams([], "router:st:")));

        router.Should().Throw<InvalidOperationException>().WithMessage("*'units'*router's streams*");
        application.Should().Throw<InvalidOperationException>().WithMessage("*'units'*application's streams*");
        apart.Should().NotThrow();
    }

    [Fact]
    public void The_node_list_of_the_format_negotiation_is_held_to_the_rule()
    {
        var nodeList = NodeListStore.KeyFor(new CacheOptions { KeyNamespace = App }, new RedisCacheOptions()).ToString();
        var prefix = nodeList[(App + ":s:").Length..nodeList.LastIndexOf(':')];
        var covering = LibraryKeyspace.Of(Units(prefix), Redis());

        var act = () => LibraryHeads.Require([("units", covering.HeadForms)], [("the node list of the application's format negotiation, a hash", nodeList)]);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*node list*same key*");
    }

    [Fact]
    public void The_lock_and_the_quarantine_hashes_of_the_application_stream_maintainer_are_held_to_the_rule()
    {
        var keys = RouterServiceCollectionExtensions.MaintainerKeysOf(new RedisCacheOptions(), new CacheOptions { KeyNamespace = App }, scopeToNamespace: false);
        var lockPrefix = keys.LockKey[(App + ":s:").Length..keys.LockKey.LastIndexOf(':')];
        var covering = LibraryKeyspace.Of(Units(lockPrefix), Redis());

        var theLock = () => LibraryHeads.Require([("units", covering.HeadForms)], [("the lock of the application's stream maintainer", keys.LockKey)]);
        var quarantine = () => LibraryHeads.Require([("units", [keys.QuarantineHead + "x:"])], [("the quarantine hashes of the application's stream maintainer", keys.QuarantineHead)]);

        theLock.Should().Throw<InvalidOperationException>().WithMessage("*'units'*lock*same key*");
        quarantine.Should().Throw<InvalidOperationException>().WithMessage("*'units'*quarantine*same key*");
        keys.QuarantineHead.Should().NotBeEmpty();
        keys.QuarantineKeyOf("s1").Should().StartWith(keys.QuarantineHead);
        keys.QuarantineKeyOf("other:stream").Should().StartWith(keys.QuarantineHead);
    }

    [Fact]
    public void A_library_cache_that_shards_its_keys_has_both_the_wrapped_and_the_unwrapped_form()
    {
        LibraryKeyspace.Of(Units(), Redis(RedisKeyFormat.Create(':', shardKey: true))).HeadForms.Should().Equal("app:s:units:", "app:s:{units:");
        LibraryKeyspace.Of(Units(), Redis()).HeadForms.Should().Equal("app:s:units:");
    }

    [Theory]
    [InlineData("app:s:units:*", "unwrapped")]
    [InlineData("app:s:{units:*", "wrapped")]
    public void A_routed_pattern_in_either_form_clashes_with_a_library_cache_that_shards_its_keys(string pattern, string form)
    {
        var shard = LibraryKeyspace.Of(Units(), Redis(RedisKeyFormat.Create(':', shardKey: true)));
        var unsharded = LibraryKeyspace.Of(Units(), Redis());

        var sharded = () => LibraryHeads.Require([("units", shard.HeadForms)], [("the key move cache 'items'", GlobPatterns.LiteralHead(pattern))]);
        var plain = () => LibraryHeads.Require([("units", unsharded.HeadForms)], [("the key move cache 'items'", GlobPatterns.LiteralHead(pattern))]);

        sharded.Should().Throw<InvalidOperationException>(form).WithMessage("*'units'*'items'*same key*");
        if (form == "unwrapped")
        {
            plain.Should().Throw<InvalidOperationException>();
        }
        else
        {
            plain.Should().NotThrow("a library cache that does not shard never writes the wrapped form");
        }
    }

    [Fact]
    public void A_library_cache_that_shards_its_keys_and_has_the_prefix_of_the_node_list_is_refused_since_it_can_write_the_wrapped_node_list_key()
    {
        var format = RedisKeyFormat.Create(':', shardKey: true);
        var cache = new CacheOptions { KeyNamespace = App };
        var nodeList = NodeListStore.KeyFor(cache, new RedisCacheOptions { KeyFormat = format }).ToString();
        var prefix = nodeList[(nodeList.IndexOf('{', StringComparison.Ordinal) + 1)..nodeList.LastIndexOf(':')];
        var keyspace = LibraryKeyspace.Of(Units(prefix), Redis(format));

        var act = () => LibraryHeads.Require([("units", keyspace.HeadForms)], [("the node list of the application's format negotiation, a hash", nodeList)]);

        nodeList.Should().Contain("{", "the shard format wraps the node list name in a tag");
        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*node list*same key*");
    }
    [Theory]
    [InlineData("units", "units:sub", true)]
    [InlineData("units:sub", "units", true)]
    [InlineData("units", "units", true)]
    [InlineData("units", "unit", false)]
    [InlineData("units", "roles", false)]
    public void Two_library_caches_whose_heads_start_one_another_are_refused(string first, string second, bool refused)
    {
        var a = LibraryKeyspace.Of(Units(first), Redis()).HeadForms;
        var b = LibraryKeyspace.Of(Units(second), Redis()).HeadForms;

        var act = () => LibraryHeads.Require([("a", a), ("b", b)], []);

        if (refused)
        {
            act.Should().Throw<InvalidOperationException>().WithMessage("*library caches 'a'*'b'*same key*");
        }
        else
        {
            act.Should().NotThrow();
        }
    }

    private static LibraryCacheDefinition<Item> Units(string prefix = "units") =>
        LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy(prefix));

    private static IRedisKeyStrategy Redis(RedisKeyFormat? format = null) =>
        RedisKeyStrategies.Resolve(new RedisCacheOptions { KeyFormat = format }, new CacheOptions { KeyNamespace = App }, typeof(RedisCache));
}
