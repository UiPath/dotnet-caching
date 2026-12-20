using UiPath.Caching.Locking;

namespace UiPath.Caching.Tests.Redis;

public class KeyLayoutTests
{
    public static TheoryData<char> Separators => [':', '.', '|', '/'];

    [Theory]
    [MemberData(nameof(Separators))]
    public void The_redis_key_strategies_report_the_prefix_they_build(char separator)
    {
        var options = new CacheOptions { KeyNamespace = "App", Separator = separator };

        Check(new DefaultRedisKeyStrategyFactory().Create(options, "s").Layout, separator, KeyPlacement.Prefix, "app" + separator + "s", shardKey: false);
        Check(new PrefixRedisKeyStrategy($"App{separator}h", separator).Layout, separator, KeyPlacement.Prefix, $"app{separator}h", shardKey: false);
        Check(new ShardPrefixRedisKeyStrategy($"App{separator}h", separator).Layout, separator, KeyPlacement.Prefix, $"app{separator}h", shardKey: true);
        Check(RedisKeyFormat.Derive(separator, shardKey: true).CreateStrategy("App", "s").Layout, separator, KeyPlacement.Prefix, $"app{separator}s", shardKey: true);
    }

    [Theory]
    [MemberData(nameof(Separators))]
    public void The_stream_and_channel_strategies_report_their_prefix_and_suffix(char separator)
    {
        var options = new CacheOptions { KeyNamespace = "App", Separator = separator };
        var streams = new PrefixStrategy("st", options);

        Check(streams.Layout, separator, KeyPlacement.Prefix, $"app{separator}st", shardKey: false);
        Check(new StreamSuffixChannelStrategy(streams, options, "Ping").Layout, separator, KeyPlacement.Suffix, "ping", shardKey: false);
        Check(new StreamSuffixShardedChannelStrategy(streams, options, null).Layout, separator, KeyPlacement.Suffix, "notify", shardKey: true);
    }

    [Theory]
    [MemberData(nameof(Separators))]
    public void The_cache_topic_and_lock_strategies_report_what_they_add(char separator)
    {
        Check(new PrefixCacheKeyStrategy("App", separator).Layout, separator, KeyPlacement.Prefix, "app", shardKey: false);
        Check(new DefaultTopicKeyStrategy(separator).Layout, separator, KeyPlacement.Prefix, string.Empty, shardKey: false);
        Check(new DefaultDistributedLockKeyStrategy(separator).Layout, separator, KeyPlacement.Suffix, "lck", shardKey: false);
    }

    [Fact]
    public void A_strategy_that_adds_nothing_reports_a_verbatim_layout()
    {
        new DefaultCacheKeyStrategy().Layout.Should().BeSameAs(KeyLayout.Verbatim);
        KeyLayout.Verbatim.Affix.Should().BeEmpty();
        KeyLayout.Verbatim.IsOpaque.Should().BeFalse();
    }

    [Fact]
    public void An_opaque_layout_has_no_affix_and_no_composer()
    {
        KeyLayout.Opaque.IsOpaque.Should().BeTrue();
        KeyLayout.Opaque.Affix.Should().BeEmpty();
        FluentActions.Invoking(() => KeyComposer.From(KeyLayout.Opaque)).Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData(true, "app:s:")]
    [InlineData(false, ":app:s")]
    public void The_affix_follows_the_placement(bool leads, string affix) =>
        new KeyLayout(':', leads ? KeyPlacement.Prefix : KeyPlacement.Suffix, "app:s").Affix.Should().Be(affix);

    [Fact]
    public void A_composer_made_from_a_layout_keeps_its_separator_placement_and_tag()
    {
        var composer = KeyComposer.From(new KeyLayout('|', KeyPlacement.Suffix, "x", shardKey: true));

        composer.Separator.Should().Be('|');
        composer.Placement.Should().Be(KeyPlacement.Suffix);
        composer.ShardKey.Should().BeTrue();
    }

    private static void Check(KeyLayout layout, char separator, KeyPlacement placement, string cachePart, bool shardKey)
    {
        layout.IsOpaque.Should().BeFalse();
        layout.Separator.Should().Be(separator);
        layout.Placement.Should().Be(placement);
        layout.CachePart.Should().Be(cachePart);
        layout.ShardKey.Should().Be(shardKey);
    }
}
