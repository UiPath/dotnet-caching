using System.Text;
namespace UiPath.Caching.Tests.Redis;

public class KeyComposerTests
{
    private const string App = "MyApp";

    public static TheoryData<char> Separators => [':', '.', '|', '/'];

    [Theory]
    [MemberData(nameof(Separators))]
    public void Prefix_placement_puts_the_cache_part_ahead_of_the_name(char separator)
    {
        var composer = new KeyComposer(separator, KeyPlacement.Prefix, shardKey: false);
        var part = composer.CachePart(App, "s");

        composer.Affix(part).Should().Be($"myapp{separator}s{separator}");
        composer.Key(part, "Name").Should().Be($"myapp{separator}s{separator}Name", "the name keeps its case");
    }

    [Theory]
    [MemberData(nameof(Separators))]
    public void Suffix_placement_puts_the_cache_part_behind_the_name(char separator)
    {
        var composer = new KeyComposer(separator, KeyPlacement.Suffix, shardKey: false);
        var part = composer.CachePart(App, "s");

        composer.Affix(part).Should().Be($"{separator}myapp{separator}s");
        composer.Key(part, "Name").Should().Be($"Name{separator}myapp{separator}s");
    }

    [Theory]
    [MemberData(nameof(Separators))]
    public void A_key_parses_back_to_its_name_for_either_placement(char separator)
    {
        foreach (var placement in new[] { KeyPlacement.Prefix, KeyPlacement.Suffix })
        {
            var composer = new KeyComposer(separator, placement, shardKey: false);
            var part = composer.CachePart(App, "s");
            var key = composer.Key(part, $"a{separator}b");

            composer.TryParse(key, part, out var name).Should().BeTrue();
            name.Should().Be($"a{separator}b");
            composer.TryParse(key, composer.CachePart("other", "s"), out _).Should().BeFalse();
        }
    }

    [Fact]
    public void A_key_in_the_other_placement_is_not_parsed()
    {
        var prefix = new KeyComposer(':', KeyPlacement.Prefix, shardKey: false);
        var suffix = new KeyComposer(':', KeyPlacement.Suffix, shardKey: false);
        var part = prefix.CachePart(App, "s");

        suffix.TryParse(prefix.Key(part, "n"), part, out _).Should().BeFalse();
        prefix.TryParse(suffix.Key(part, "n"), part, out _).Should().BeFalse();
    }

    [Theory]
    [InlineData(true, "myapp:s:{name}")]
    [InlineData(false, "{name}:myapp:s")]
    public void A_sharded_composer_wraps_a_name_that_has_no_tag_and_keeps_one_that_has(bool leads, string expected)
    {
        var placement = leads ? KeyPlacement.Prefix : KeyPlacement.Suffix;
        var composer = new KeyComposer(':', placement, shardKey: true);
        var part = composer.CachePart(App, "s");

        composer.Key(part, "name").Should().Be(expected);
        composer.Key(part, "{t}name").Should().Be(placement == KeyPlacement.Prefix ? "myapp:s:{t}name" : "{t}name:myapp:s");
        composer.Invoking(c => c.Key(part, "a{b")).Should().Throw<InvalidOperationException>();
        composer.TryParse(expected, part, out var name).Should().BeTrue();
        name.Should().Be("{name}");
        composer.TryParse(placement == KeyPlacement.Prefix ? "myapp:s:name" : "name:myapp:s", part, out _).Should().BeFalse("a sharded key carries a tag");
    }

    [Theory]
    [MemberData(nameof(Separators))]
    public void The_default_layout_gives_the_bytes_of_the_strategies_that_exist(char separator)
    {
        var options = new CacheOptions { KeyNamespace = App, Separator = separator };
        var plain = new DefaultRedisKeyStrategyFactory().Create(options, "s");
        var composer = new KeyComposer(separator, KeyPlacement.Prefix, shardKey: false);
        var part = composer.CachePart(App, "s");

        ((byte[])plain.GetRedisKey(new CacheKey("Some:Key", CacheKeyCasing.Sensitive))!).Should().Equal(Encoding.UTF8.GetBytes(composer.Key(part, "Some:Key")));
        ((byte[])new PrefixRedisKeyStrategy($"{App}{separator}s", separator).GetRedisKey(new CacheKey("Some:Key", CacheKeyCasing.Sensitive))!).Should().Equal(Encoding.UTF8.GetBytes(composer.Key(part, "Some:Key")));

        var sharded = new KeyComposer(separator, KeyPlacement.Prefix, shardKey: true);
        ((byte[])new ShardPrefixRedisKeyStrategy($"{App}{separator}s", separator).GetRedisKey(new CacheKey("Some:Key", CacheKeyCasing.Sensitive))!).Should().Equal(Encoding.UTF8.GetBytes(sharded.Key(part, "Some:Key")));

        var format = RedisKeyFormat.Derive(separator, shardKey: false);
        ((byte[])format.Build(App, "s", "Some:Key")!).Should().Equal(Encoding.UTF8.GetBytes(composer.Key(part, "Some:Key")));
    }

    [Theory]
    [MemberData(nameof(Separators))]
    public void The_notification_channel_is_the_suffix_layout(char separator)
    {
        var options = new CacheOptions { KeyNamespace = App, Separator = separator };
        var streams = new PrefixStrategy("st", options);
        var channel = new StreamSuffixChannelStrategy(streams, options, name: null);
        var composer = new KeyComposer(separator, KeyPlacement.Suffix, shardKey: false);

        channel.GetRedisChannel("topic").ToString().Should().Be(composer.Key("notify", $"myapp{separator}st{separator}topic"));
    }

    [Fact]
    public void The_library_names_join_with_the_separator_as_configured()
    {
        LibraryKeyNames.NodeList('.').Should().Be("Caching.Nodes");
        LibraryKeyNames.MaintainerLock('X').Should().Be("RedisStreamHealthMaintainerXLock2", "the library's own names keep the separator's case");
        LibraryKeyNames.QuarantineMarker('|').Should().Be("caching|meta|stream$");
    }

    [Theory]
    [InlineData("a*b", "a\\*b")]
    [InlineData("a?b", "a\\?b")]
    [InlineData("[x]", "\\[x\\]")]
    [InlineData("a\\b", "a\\\\b")]
    [InlineData("plain", "plain")]
    public void Glob_specials_are_escaped_so_text_matches_only_itself(string text, string expected) =>
        KeyComposer.EscapeGlob(text).Should().Be(expected);

    [Theory]
    [MemberData(nameof(Separators))]
    public void A_prefix_glob_is_the_escaped_head_and_a_suffix_glob_the_escaped_tail(char separator)
    {
        var prefix = new KeyComposer(separator, KeyPlacement.Prefix, shardKey: false);
        var suffix = new KeyComposer(separator, KeyPlacement.Suffix, shardKey: false);
        var part = "a*p?[x]\\";

        prefix.Glob(prefix.Affix(part)).Should().Be($"a\\*p\\?\\[x\\]\\\\{separator}*");
        prefix.LiteralHead(prefix.Affix(part)).Should().Be($"a*p?[x]\\{separator}");
        prefix.LiteralTail(prefix.Affix(part)).Should().BeEmpty();
        suffix.Glob(suffix.Affix(part)).Should().Be($"*{separator}a\\*p\\?\\[x\\]\\\\");
        suffix.LiteralTail(suffix.Affix(part)).Should().Be($"{separator}a*p?[x]\\");
        suffix.LiteralHead(suffix.Affix(part)).Should().BeEmpty();
        prefix.Glob(prefix.Affix("p"), head: "{c*}", name: "n?").Should().Be($"\\{{c\\*}}p{separator}n?".Replace("\\{", "{"));
    }

    [Theory]
    [InlineData(true, "app:st:*", "app:st:", true)]
    [InlineData(true, "*app:st:", "app:st:", false)]
    [InlineData(true, "app:*", "app:st:", false)]
    [InlineData(false, "*:app:st", ":app:st", true)]
    [InlineData(false, "app:st:*", ":app:st", false)]
    [InlineData(false, "*", ":app:st", false)]
    public void A_glob_stays_in_the_affix_only_when_it_is_pinned_at_the_end_the_placement_names(bool leads, string pattern, string affix, bool stays) =>
        new KeyComposer(':', leads ? KeyPlacement.Prefix : KeyPlacement.Suffix, shardKey: false).GlobStaysIn(pattern, affix).Should().Be(stays);

    [Theory]
    [InlineData("*[|app|st", false)]
    [InlineData("*\\[|app|st", true)]
    [InlineData("*[a]|app|st", true)]
    [InlineData("*[a|app|st", false)]
    [InlineData("*|app|s?", false)]
    [InlineData("*|app|st*", false)]
    [InlineData("*|app|st\\", false)]
    [InlineData("*[a-]|app|st", false)]
    [InlineData("*[\\]]|app|st", true)]
    [InlineData("*[a-\\]|app|st", true)]
    [InlineData("*[\\]|app|st", false)]
    [InlineData("*[^a-]|app|st", false)]
    [InlineData("*[^a]|app|st", true)]
    [InlineData("*[a-é-]|app|st", false)]
    [InlineData("*[é]|app|st", false)]
    [InlineData("é*|app|st", true)]
    public void A_suffix_glob_must_end_in_the_literal_tail_and_leave_no_bracket_open(string pattern, bool stays) =>
        new KeyComposer('|', KeyPlacement.Suffix, shardKey: false).GlobStaysIn(pattern, "|app|st").Should().Be(stays);

    [Fact]
    public void A_composer_of_a_layout_composes_and_parses_with_the_exact_affix()
    {
        var layout = new KeyLayout('X', KeyPlacement.Suffix, "lck");
        var composer = KeyComposer.From(layout);

        composer.Affix(layout.CachePart).Should().Be(layout.Affix).And.Be("Xlck");
        composer.Key(layout.CachePart, "name").Should().Be("nameXlck");
        composer.TryParse("nameXlck", layout.CachePart, out var name).Should().BeTrue();
        name.Should().Be("name");
        composer.TryParse("namexlck", layout.CachePart, out _).Should().BeFalse("the separator is not lowercased");
    }

    [Fact]
    public void A_verbatim_layout_adds_no_separator_and_parses_every_key()
    {
        var composer = KeyComposer.From(KeyLayout.Verbatim);

        composer.Affix(KeyLayout.Verbatim.CachePart).Should().Be(KeyLayout.Verbatim.Affix).And.BeEmpty();
        composer.Key(string.Empty, "Name").Should().Be("Name");
        composer.TryParse("a:b", string.Empty, out var name).Should().BeTrue();
        name.Should().Be("a:b");
    }

    [Theory]
    [InlineData(true, "app.st.s1", "app.st.", true)]
    [InlineData(true, "s1.app.st", "app.st.", false)]
    [InlineData(false, "s1.app.st", ".app.st", true)]
    [InlineData(false, "app.st.s1", ".app.st", false)]
    [InlineData(false, ".app.st", ".app.st", true)]
    public void A_key_is_owned_when_it_carries_the_affix_where_the_placement_puts_it(bool leads, string key, string affix, bool owned) =>
        new KeyComposer('.', leads ? KeyPlacement.Prefix : KeyPlacement.Suffix, shardKey: false).Owns(key, affix).Should().Be(owned);

    [Fact]
    public void A_head_stands_before_the_affix()
    {
        var prefix = new KeyComposer(':', KeyPlacement.Prefix, shardKey: false);
        var suffix = new KeyComposer(':', KeyPlacement.Suffix, shardKey: false);

        prefix.Owns("{c}:app:st:s", "app:st:", "{c}:").Should().BeTrue();
        prefix.Owns("app:st:s", "app:st:", "{c}:").Should().BeFalse();
        suffix.Owns("{c}:s:app:st", ":app:st", "{c}:").Should().BeTrue();
        suffix.Owns("s:app:st", ":app:st", "{c}:").Should().BeFalse();
        prefix.GlobStaysIn("\\{c}:app:st:*", "app:st:", "{c}:").Should().BeFalse("the head is escaped as the scanner does not, so a raw brace is not it");
        suffix.GlobStaysIn("{c}:*:app:st", ":app:st", "{c}:").Should().BeTrue();
        suffix.GlobStaysIn("*:app:st", ":app:st", "{c}:").Should().BeFalse();
    }

    [Fact]
    public void A_separator_a_key_strategy_refuses_is_refused()
    {
        FluentActions.Invoking(() => KeyComposer.Checked(' ', KeyPlacement.Prefix, shardKey: false)).Should().Throw<ArgumentException>();
        FluentActions.Invoking(() => KeyComposer.Checked('\uD83D', KeyPlacement.Prefix, shardKey: false)).Should().Throw<ArgumentException>();
    }
}