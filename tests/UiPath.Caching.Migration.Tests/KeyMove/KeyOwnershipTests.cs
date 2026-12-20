using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class KeyOwnershipTests
{
    private const string Connection = "{old}:";
    private static readonly KeyComposer Dots = new('.', KeyPlacement.Prefix, shardKey: false);
    private static readonly KeyComposer Tail = new('|', KeyPlacement.Suffix, shardKey: false);

    [Fact]
    public void Without_a_composer_the_affix_is_read_as_a_leading_prefix()
    {
        KeyComposer? none = null;

        none.OwnsKey("app:st:s", "app:st:").Should().BeTrue();
        none.OwnsKey("s:app:st", "app:st:").Should().BeFalse();
        none.GlobStaysInside("app:st:*", "app:st:").Should().BeTrue();
        none.GlobOf("a*", "{c}:").Should().Be("{c}:a\\**");
    }

    [Fact]
    public void The_streams_of_a_dotted_application_are_named_by_the_layout_of_the_stream_key_strategy()
    {
        var streams = InstanceStreams.Of(["g"], new Dictionary<string, RoutedEntry>(StringComparer.Ordinal), new CacheOptions { KeyNamespace = "App", Separator = '.' });

        streams.Prefix.Should().Be("app.st.");
        streams.Composer!.Separator.Should().Be('.');
        streams.Composer.Placement.Should().Be(KeyPlacement.Prefix);
        streams.Composer.Glob("app.st.").Should().Be("app.st.*");
    }

    [Theory]
    [InlineData("app.st.*", "app.st.stream", null)]
    [InlineData("app.*", "app.st.stream", "destination_pattern")]
    [InlineData("*app.st.", "app.st.stream", "destination_pattern")]
    [InlineData("app.st.*", "other.st.stream", "destination_pattern")]
    public void A_destination_pattern_must_stay_in_a_dotted_stream_namespace(string pattern, string streamKey, string? reason) =>
        new InstanceMaintainerPatterns(Connection, null, pattern, "app.st.", streamKey, Dots).Check()?.Reason.Should().Be(reason);

    [Theory]
    [InlineData("*|app|st", "s1|app|st", null)]
    [InlineData("app|st|*", "s1|app|st", "destination_pattern")]
    [InlineData("*", "s1|app|st", "destination_pattern")]
    [InlineData("*|app|st", "app|st|s1", "destination_pattern")]
    public void A_destination_pattern_must_stay_in_a_trailing_stream_namespace(string pattern, string streamKey, string? reason) =>
        new InstanceMaintainerPatterns(Connection, null, pattern, "|app|st", streamKey, Tail).Check()?.Reason.Should().Be(reason);

    [Fact]
    public void A_source_pattern_is_held_inside_the_connection_prefix_and_the_stream_namespace_for_either_placement()
    {
        new InstanceMaintainerPatterns(Connection, "{old}:app.st.*", "app.st.*", "app.st.", "app.st.s", Dots).Check().Should().BeNull();
        new InstanceMaintainerPatterns(Connection, "app.st.*", "app.st.*", "app.st.", "app.st.s", Dots).Check()!.Reason.Should().Be("source_pattern");
        new InstanceMaintainerPatterns(Connection, "{old}:*|app|st", "*|app|st", "|app|st", "s|app|st", Tail).Check().Should().BeNull();
        new InstanceMaintainerPatterns(Connection, "*|app|st", "*|app|st", "|app|st", "s|app|st", Tail).Check()!.Reason.Should().Be("source_pattern");
        new InstanceMaintainerPatterns(Connection, "{old}:*", "*|app|st", "|app|st", "s|app|st", Tail).Check()!.Reason.Should().Be("source_pattern");
    }

    [Fact]
    public void A_strategy_with_an_opaque_layout_is_refused_by_name()
    {
        var opaque = new OpaqueStrategy();

        FluentActions.Invoking(() => KeyOwnership.ComposerOf(opaque)).Should().Throw<InvalidOperationException>().WithMessage("*OpaqueStrategy*opaque key layout*");
        FluentActions.Invoking(() => new KeyMoveBuilder().UseKeyStrategy(opaque)).Should().Throw<InvalidOperationException>().WithMessage("*OpaqueStrategy*");
    }

    [Fact]
    public void A_strategy_that_reports_its_layout_gives_the_move_its_composer()
    {
        var composer = KeyOwnership.ComposerOf(new PrefixRedisKeyStrategy("App.s", '.'));
        var trailing = KeyOwnership.ComposerOf(new FixedLayout(new KeyLayout('|', KeyPlacement.Suffix, "lck")));

        composer.Placement.Should().Be(KeyPlacement.Prefix);
        composer.Separator.Should().Be('.');
        trailing.Placement.Should().Be(KeyPlacement.Suffix);
    }
    [Fact]
    public void A_standard_format_with_a_dotted_separator_splits_its_prefix_at_the_application()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Create('.', shardKey: false), "App", "Cache", "version");
        var parts = new StandardKeyParts(["version"], "v1");

        var key = format.Format("Key", parts);

        key.Should().Be("app.~v1~cache.Key");
        format.TryParse(key, out var caller, out var read).Should().BeTrue();
        caller.Should().Be("Key");
        read["version"].Should().Be("v1");
        format.Pattern(parts).Should().Be("app.~v1~cache.*");
        format.IsInKeyspace(key).Should().BeTrue();
        format.IsInKeyspace("app:~v1~cache:Key").Should().BeFalse();
    }

    [Fact]
    public void A_standard_format_with_parts_normalizes_an_unpaired_surrogate_in_the_application_as_the_unversioned_prefix_does()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Create(':', shardKey: false), "ap\uD800p", "c", "version");
        var parts = new StandardKeyParts(["version"], "v1");

        var key = format.Format("k", parts);

        key.Should().Be("ap\uFFFDp:~v1~c:k");
        format.TryParse(key, out var caller, out _).Should().BeTrue();
        caller.Should().Be("k");
        format.IsInKeyspace(key).Should().BeTrue();
    }
    [Fact]
    public void A_standard_format_glob_escapes_an_application_with_glob_characters()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Create('|', shardKey: false), "a*b", "c?d", "version");

        format.Pattern(new StandardKeyParts(["version"], (string?)null)).Should().Be("a\\*b|~*~c\\?d|*");
    }

    // The tail is judged as Redis reads the pattern, so a pattern the composer accepts can match nothing the scan would not name.
    [Theory]
    [InlineData("*[a-]:app:st", false, "unrelatedt")]
    [InlineData("*[\\]]:app:st", true, "unrelatedt")]
    [InlineData("*[a-\\]:app:st", true, "unrelatedt")]
    [InlineData("*[\\]:app:st", false, "unrelatedt")]
    [InlineData("*[:app:st", false, "unrelatedt")]
    [InlineData("*\\[:app:st", true, "unrelatedt")]
    [InlineData("*[a]:app:st", true, "unrelatedt")]
    [InlineData("*[^a-]:app:st", false, "unrelatedz")]
    [InlineData("*[^a]:app:st", true, "unrelatedz")]
    [InlineData("*:app:s?", false, "unrelated:app:sx")]
    [InlineData("*:app:st*", false, "unrelated:app:stx")]
    [InlineData("l:*[a-é-]:app:st", false, "l:unrelatedt")]
    public void A_suffix_pattern_is_accepted_only_when_redis_cannot_match_a_key_outside_the_affix(string pattern, bool stays, string outside)
    {
        var composer = new KeyComposer(':', KeyPlacement.Suffix, shardKey: false);

        composer.GlobStaysIn(pattern, ":app:st").Should().Be(stays);
        GlobPatterns.Matches(pattern, outside).Should().Be(!stays, "a refused pattern reaches a key that does not end with the affix, and an accepted one does not");
    }

    private sealed class OpaqueStrategy : IRedisKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public StackExchange.Redis.RedisKey GetRedisKey(CacheKey key) => key.Name;
    }

    private sealed class FixedLayout(KeyLayout layout) : IKeyLayoutSource
    {
        public KeyLayout Layout => layout;
    }
}
