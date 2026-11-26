using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests;

public sealed class NativeKeyFormatTests
{
    private static readonly string[] PartNames = ["version", "region"];
    private static readonly string[] PartValues = ["Ab-2", "west"];

    [Fact]
    public void Part_values_are_immutable_and_equal_in_format_order()
    {
        string[] names = ["version", "region"];
        string?[] values = ["2", null];
        var parts = new NativeKeyParts(names, values);
        var equal = new NativeKeyParts(names, "2", null);
        names[0] = "region";
        values[0] = "3";

        parts[0].Should().Be("2");
        parts["version"].Should().Be("2");
        parts[1].Should().BeNull();
        parts["region"].Should().BeNull();
        (parts == equal).Should().BeTrue();
        (parts != new NativeKeyParts(["region", "version"], "2", null)).Should().BeTrue();
        parts.GetHashCode().Should().Be(equal.GetHashCode());
        parts.Equals((object)equal).Should().BeTrue();
        NativeKeyParts.None["version"].Should().BeNull();
        NativeKeyParts.None.Should().Be(new NativeKeyParts(["version"], (string?)null));
    }

    [Theory]
    [InlineData(0, "app:cache:{Key@2~x}")]
    [InlineData(1, "app:~Ab-2~cache:{Key@2~x}")]
    [InlineData(2, "app:~Ab-2~west~cache:{Key@2~x}")]
    public void Redis_parts_round_trip_and_keep_the_caller_hash_tag(int count, string expected)
    {
        var redis = RedisKeyFormat.Create(':', shardKey: true);
        var format = new RedisNativeKeyFormat(redis, "APP", "Cache", PartNames[..count]);
        var parts = new NativeKeyParts(format.Parts, PartValues[..count]);
        const string caller = "{Key@2~x}";

        format.Format(caller, parts).Should().Be(expected);
        format.Format("Key@2~x", parts).Should().Be(expected);
        Assert.True(format.TryParse(expected, out var key, out var parsed));
        Assert.Equal(caller, key);
        Assert.Equal(parts, parsed);
        redis.Build("APP", "Cache", caller).ToString().Should().Be("app:cache:{Key@2~x}");
    }

    [Fact]
    public void An_unset_part_matches_any_value_and_glob_characters_in_the_keyspace_are_literal()
    {
        var format = new RedisNativeKeyFormat(RedisKeyFormat.Dollar, "app", "~ca*che?", "version", "region");
        var pattern = format.Pattern(new NativeKeyParts(format.Parts, null, "west"));

        foreach (var version in new[] { "2", "other-3" })
        {
            var foreign = format.Format("name", new NativeKeyParts(format.Parts, version, "east"));
            var matching = format.Format("name", new NativeKeyParts(format.Parts, version, "west"));
            Assert.True(GlobPatterns.Matches(pattern, matching));
            Assert.False(GlobPatterns.Matches(pattern, foreign));
            Assert.True(GlobPatterns.Matches(format.Pattern(NativeKeyParts.None), foreign));
        }

        Assert.False(format.TryParse("app$!bad*~west~~ca*che?$name", out _, out _));
        Assert.False(format.TryParse("app$!2~west~other$name", out _, out _));
        Assert.False(format.TryParse("app$~ca*che?$name", out _, out _));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("2")]
    public void A_router_version_does_not_change_an_unversioned_native_key(string? version)
    {
        var format = new RedisNativeKeyFormat(RedisKeyFormat.Colon, "app", "cache");
        var setup = Build(format, routerVersion: version);
        setup.Caches.Single().FormatNative("one@2").Should().Be("app:cache:one@2");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Router_and_key_move_versions_must_agree(bool hash)
    {
        var format = new RedisNativeKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        var differs = () => Build(format, () => "2", "3", hash);
        differs.Should().Throw<InvalidOperationException>().WithMessage("*differs*");
        Build(format, () => "2", "2", hash).Caches.Single().FormatNative("key").Should().Be("app:~2~cache:key");
    }

    [Fact]
    public void A_version_requires_a_named_part_and_can_only_be_set_once()
    {
        var missing = () => Build(new RedisNativeKeyFormat(RedisKeyFormat.Colon, "app", "cache"), () => "2");
        missing.Should().Throw<InvalidOperationException>().WithMessage("*'version' part*");
        var format = new RedisNativeKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        var duplicate = () => Build(format, () => "2", parts: new NativeKeyParts(format.Parts, "3"));
        duplicate.Should().Throw<InvalidOperationException>().WithMessage("*only through Version*");
    }

    [Theory]
    [InlineData("a*b")]
    [InlineData("a:b")]
    [InlineData("")]
    public void Part_values_and_both_versions_use_the_same_grammar(string invalid)
    {
        var format = new RedisNativeKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        Assert.Throws<ArgumentException>(() => new NativeKeyParts(format.Parts, invalid));
        Assert.Throws<InvalidOperationException>(() => Build(format, () => invalid));
        Assert.Throws<ArgumentException>(() => Build(format, routerVersion: invalid));
    }

    [Fact]
    public void A_versioned_format_reuses_parts_and_allocates_only_the_result_string()
    {
        var reads = 0;
        var format = new RedisNativeKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        var cache = Build(format, () => { reads++; return "2"; }).Caches.Single();
        var prefix = "app:~2~cache:";
        var baseline = Bytes(key => prefix + key);
        var actual = Bytes(cache.FormatNative);

        Assert.Equal(1, reads);
        Assert.InRange(actual, 1, baseline);
    }

    [Fact]
    public void A_foreign_version_vetoes_a_claim_from_an_overlapping_keyspace()
    {
        var events = new RedisNativeKeyFormat(RedisKeyFormat.Colon, "app", "events", "version");
        var nested = new RedisNativeKeyFormat(RedisKeyFormat.Colon, "app", "events:nested", "version");
        var first = Build(events, () => "2").Caches.Single();
        var second = Build(nested, () => "3").Caches.Single() with { Name = "nested" };
        var space = new RegisteredKeySpace([first, second], "app:");

        var (owners, blockers) = space.Inspect(first.Group, MoveSide.Native, second.FormatNative("entry"), KeyMoveKind.String);

        owners.Should().BeEmpty();
        blockers.Should().BeEquivalentTo(first.Name, second.Name);
    }

    [Fact]
    public void A_shared_format_can_partition_ownership_by_caller_key()
    {
        var format = new RedisNativeKeyFormat(RedisKeyFormat.Colon, "app", "events", "version");
        var first = Build(format, () => "2").Caches.Single() with { OwnsNative = key => key.EndsWith(":first", StringComparison.Ordinal) };
        var second = Build(format, () => "3").Caches.Single() with { Name = "second", OwnsNative = key => key.EndsWith(":second", StringComparison.Ordinal) };
        var space = new RegisteredKeySpace([first, second], "app:");

        var (owners, blockers) = space.Inspect(first.Group, MoveSide.Native, second.FormatNative("second"), KeyMoveKind.String);

        owners.Should().Equal(second.Name);
        blockers.Should().BeEmpty();
    }

    private static long Bytes(Func<string, string> format)
    {
        _ = format("key");
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 256; i++)
        {
            _ = format("key");
        }

        return GC.GetAllocatedBytesForCurrentThread() - before;
    }

    private static KeyMoveSetup Build(INativeKeyFormat format, Func<string>? version = null, string? routerVersion = null, bool hash = false, NativeKeyParts parts = default)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        Func<string>? router = routerVersion is null ? null : () => routerVersion;
        var builder = hash
            ? new RouterBuilder().AddHash(new RouterHashCacheRegistration<Item> { Name = "cache", Group = "group", RedisKey = key => "legacy:" + key, Version = router, Source = new FakeHashBackend([], clock) })
            : new RouterBuilder().Add(new RouterCacheRegistration<Item> { Name = "cache", Group = "group", RedisKey = key => "legacy:" + key, Version = router, Source = new FakeBackend([], clock) });
        return builder.UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)), moves => moves
            .UseLibraryKeyPrefix("app:").AddGroup("group").AddCache(new KeyMoveCacheRegistration
            {
                Name = "cache", Group = "group", InPlacePattern = "legacy:*",
                ParseInPlaceKey = key => key.StartsWith("legacy:", StringComparison.Ordinal) ? key[7..] : null,
                NativeKeyFormat = format, Parts = parts, Version = version,
            })).BuildKeyMove()!;
    }
}
