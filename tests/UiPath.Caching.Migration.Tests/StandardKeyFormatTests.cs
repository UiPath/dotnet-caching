using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests;

public sealed class StandardKeyFormatTests
{
    private static readonly string[] PartNames = ["version", "region"];
    private static readonly string[] PartValues = ["Ab-2", "west"];

    [Fact]
    public void Part_values_are_immutable_and_equal_in_format_order()
    {
        string[] names = ["version", "region"];
        string?[] values = ["2", null];
        var parts = new StandardKeyParts(names, values);
        var equal = new StandardKeyParts(names, "2", null);
        names[0] = "region";
        values[0] = "3";

        parts[0].Should().Be("2");
        parts["version"].Should().Be("2");
        parts[1].Should().BeNull();
        parts["region"].Should().BeNull();
        (parts == equal).Should().BeTrue();
        (parts != new StandardKeyParts(["region", "version"], "2", null)).Should().BeTrue();
        parts.GetHashCode().Should().Be(equal.GetHashCode());
        parts.Equals((object)equal).Should().BeTrue();
    }

    [Fact]
    public void Named_lookup_distinguishes_an_unset_part_from_an_unknown_part()
    {
        var parts = new StandardKeyParts(["region"], (string?)null);
        parts["region"].Should().BeNull();
        Assert.Throws<KeyNotFoundException>(() => parts["missing"]);
        Assert.Throws<KeyNotFoundException>(() => StandardKeyParts.None["region"]);
        Assert.True(parts.TryGet("region", out var unset));
        Assert.Null(unset);
        Assert.False(parts.TryGet("missing", out _));
    }

    [Theory]
    [InlineData(0, "app:cache:{Key@2~x}")]
    [InlineData(1, "app:~Ab-2~cache:{Key@2~x}")]
    [InlineData(2, "app:~Ab-2~west~cache:{Key@2~x}")]
    public void Redis_parts_round_trip_and_keep_the_caller_hash_tag(int count, string expected)
    {
        var redis = RedisKeyFormat.Create(':', shardKey: true);
        var format = new RedisStandardKeyFormat(redis, "APP", "Cache", PartNames[..count]);
        var parts = new StandardKeyParts(format.Parts, PartValues[..count]);
        const string caller = "{Key@2~x}";

        format.Format(caller, parts).Should().Be(expected);
        format.Format("Key@2~x", parts).Should().Be(expected);
        Assert.True(format.TryParse(expected, out var key, out var parsed));
        Assert.Equal("Key@2~x", key);
        Assert.Equal(parts, parsed);
        var withTag = format.Format("entry:{slot}", parts);
        Assert.True(format.TryParse(withTag, out var tagged, out _));
        Assert.Equal("entry:{slot}", tagged);
        redis.Build("APP", "Cache", caller).ToString().Should().Be("app:cache:{Key@2~x}");
    }

    [Fact]
    public void An_unset_part_matches_any_value_and_glob_characters_in_the_keyspace_are_literal()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Dollar, "app", "ca*che?", "version", "region");
        var pattern = format.Pattern(new StandardKeyParts(format.Parts, null, "west"));

        foreach (var version in new[] { "2", "other-3" })
        {
            var foreign = format.Format("name", new StandardKeyParts(format.Parts, version, "east"));
            var matching = format.Format("name", new StandardKeyParts(format.Parts, version, "west"));
            Assert.True(GlobPatterns.Matches(pattern, matching));
            Assert.False(GlobPatterns.Matches(pattern, foreign));
            Assert.True(GlobPatterns.Matches(format.Pattern(StandardKeyParts.None), foreign));
        }

        Assert.False(format.TryParse("app$~bad*~west~ca*che?$name", out _, out _));
        Assert.False(format.TryParse("app$~2~west~other$name", out _, out _));
        Assert.False(format.TryParse("app$ca*che?$name", out _, out _));
    }

    [Theory]
    [InlineData("users:orders", "version")]
    [InlineData("users~orders", "version")]
    [InlineData("users", "part:name")]
    [InlineData("users", "part~name")]
    public void Keyspace_and_part_names_cannot_contain_layout_delimiters(string keyspace, string name)
    {
        Assert.Throws<ArgumentException>(() => new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", keyspace, name));
    }

    [Fact]
    public void Formatting_and_patterns_check_the_part_schema()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version", "region");
        var wrongOrder = new StandardKeyParts(["region", "version"], "west", "2");
        var wrongName = new StandardKeyParts(["version", "tenant"], "2", "west");
        foreach (var parts in new[] { wrongOrder, wrongName })
        {
            Assert.Throws<ArgumentException>(() => format.Format("key", parts));
            Assert.Throws<ArgumentException>(() => format.Pattern(parts));
        }

        Assert.Throws<ArgumentException>(() => format.Format("key", StandardKeyParts.None));
        format.Pattern(StandardKeyParts.None).Should().Be("app:~*~*~cache:*");
        var unset = new StandardKeyParts(format.Parts, null, null);
        var key = format.Format("key", unset);
        Assert.True(format.TryParse(key, out _, out var parsed));
        parsed.Should().Be(unset);
    }

    [Fact]
    public void An_unversioned_router_cache_keeps_an_unversioned_standard_key()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache");
        var setup = Build(format);
        setup.Caches.Single().FormatStandard("one@2").Should().Be("app:cache:one@2");
    }

    [Theory]
    [InlineData("version")]
    [InlineData("region")]
    public void Standard_parts_require_a_key_move_version(string part)
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", part);
        Assert.Throws<InvalidOperationException>(() => Build(format));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_shared_version_provider_is_read_once_for_both_registrations(bool hash)
    {
        var reads = 0;
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        Build(format, ReadVersion, hash: hash, routerProvider: ReadVersion, inPlaceKey: key => "legacy:" + format.Format(key, new StandardKeyParts(format.Parts, "1"))).Caches.Single().FormatStandard("key").Should().Be("app:~1~cache:key");
        reads.Should().Be(1);

        string ReadVersion() => (++reads).ToString(System.Globalization.CultureInfo.InvariantCulture);
    }

    [Theory]
    [InlineData("legacy:cache-v2:*", "legacy:cache-v2:{key}", true, "v2")]
    [InlineData("legacy:v[2]:*", "legacy:v2:{key}", true, "v2")]
    [InlineData("legacy:v?:*", "legacy:v2:{key}", true, "v2")]
    [InlineData("legacy:1.[2]:*", "legacy:1.2:{key}", true, "1.2")]
    [InlineData("legacy:cache-*:*", "legacy:cache-v2:{key}", false, "v2")]
    [InlineData("legacy:svc:*:*", "legacy:svc:{key}:2", false)]
    [InlineData("legacy:svc:*:2", "legacy:svc:{key}:2", true)]
    [InlineData("legacy:svc:*:[2]", "legacy:svc:{key}:2", true)]
    [InlineData("legacy:service-2:*:*", "legacy:service-2:{key}:2", true)]
    [InlineData("legacy:service-*:*:2", "legacy:service-2:{key}:2", true)]
    [InlineData("legacy:service-2:*:2", "legacy:service-2:{key}:2", true)]
    [InlineData("legacy:v2:*", "legacy:v2:{key}", true)]
    [InlineData("legacy:v2:*", "legacy:2:{key}", true)]
    [InlineData("legacy:?:*", "legacy:2:{key}", true)]
    [InlineData("legacy:??:*", "legacy:2:{key}", true)]
    [InlineData("legacy:[0-9]:*", "legacy:2:{key}", true)]
    [InlineData("legacy:*", "legacy:2:{key}", false)]
    [InlineData("legacy:*:*", "legacy:2:{key}", false)]
    [InlineData("legacy:*", "legacy:{key}:2", false)]
    [InlineData("legacy:*:*", "legacy:{key}", true)]
    public void A_pattern_must_match_the_key_whatever_value_stands_at_the_version(string inPlacePattern, string shape, bool refused, string version = "2")
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        var build = () => Build(format, () => version, inPlacePattern: inPlacePattern, inPlaceKey: key => shape.Replace("{key}", key, StringComparison.Ordinal));
        if (refused)
        {
            build.Should().Throw<InvalidOperationException>().WithMessage("*every version*");
        }
        else
        {
            build.Should().NotThrow();
        }
    }
    [Fact]
    public void A_cache_that_declares_versionless_in_place_keys_registers_without_the_version_check()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");

        Build(format, () => "2").Caches.Should().ContainSingle();
    }

    [Fact]
    public void A_cache_without_the_declaration_is_refused_when_its_keys_hold_no_version()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");

        var build = () => Build(format, () => "2", inPlaceKey: key => "legacy:" + key, versionless: false);

        build.Should().Throw<InvalidOperationException>().WithMessage("*every version*");
    }

    [Fact]
    public void A_versionless_declaration_still_needs_the_pattern_to_match_the_router_key()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");

        var build = () => Build(format, () => "2", inPlacePattern: "other:*");

        build.Should().Throw<InvalidOperationException>().WithMessage("*does not match*");
    }

    [Theory]
    [InlineData(true, "legacy:{42}")]
    [InlineData(false, "app:~2~cache:{42}")]
    public void Keys_move_between_the_two_shard_formats_in_both_directions(bool forward, string key)
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Create(':', shardKey: true), "app", "cache", "version");
        var cache = Build(format, () => "2", inPlaceKey: caller => "legacy:" + (caller.StartsWith('{') ? caller : "{" + caller + "}"), versionless: true).Caches.Single();
        var space = new RegisteredKeySpace([cache], "app:");

        space.IsMovable(cache.Group, forward ? MoveSide.InPlace : MoveSide.Standard, cache.Name, key, null).Should().BeTrue();
    }
    [Fact]
    public void A_sample_key_the_shard_format_canonicalizes_still_registers()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Create(':', shardKey: true), "app", "cache", "version");

        var build = () => Build(format, () => "2", sample: "{42}");

        build.Should().NotThrow();
    }

    [Fact]
    public void A_versioned_in_place_pattern_covers_the_whole_version_segment()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        var pattern = Build(format, () => "2", inPlacePattern: "legacy:service2:*:*", inPlaceKey: key => $"legacy:service2:{key}:2").Caches.Single().InPlacePattern;
        GlobPatterns.Matches(pattern, "legacy:service2:2:entry").Should().BeTrue();
        GlobPatterns.Matches(pattern, "legacy:service2:3:entry").Should().BeTrue();
    }
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Custom_formats_must_round_trip_and_cover_written_keys(bool badParse)
    {
        var format = new DelegateStandardKeyFormat(badParse ? "app:cache:*" : "app:cache:other:*", key => "app:cache:" + key, key => badParse ? "wrong" : key[10..]);
        var build = () => Build(format);
        build.Should().Throw<InvalidOperationException>().WithMessage(badParse ? "*round-trip*" : "*scan pattern*cover*");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Router_and_key_move_versions_must_agree(bool hash)
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        string Legacy(string key, string version) => "legacy:" + format.Format(key, new StandardKeyParts(format.Parts, version));
        var differs = () => Build(format, () => "2", hash, routerProvider: () => "3", inPlaceKey: key => Legacy(key, "3"));
        differs.Should().Throw<InvalidOperationException>().WithMessage("*differs*");
        Build(format, () => "2", hash, routerProvider: () => "2", inPlaceKey: key => Legacy(key, "2")).Caches.Single().FormatStandard("key").Should().Be("app:~2~cache:key");
    }

    [Fact]
    public void A_version_requires_a_named_part_and_can_only_be_set_once()
    {
        var missing = () => Build(new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache"), () => "2");
        missing.Should().Throw<InvalidOperationException>().WithMessage("*'version' part*");
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        var duplicate = () => Build(format, () => "2", parts: new StandardKeyParts(format.Parts, "3"));
        duplicate.Should().Throw<InvalidOperationException>().WithMessage("*only through Version*");
    }

    [Theory]
    [InlineData("a*b")]
    [InlineData("a:b")]
    [InlineData("")]
    public void Key_move_versions_follow_the_standard_part_grammar(string invalid)
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        Assert.Throws<ArgumentException>(() => new StandardKeyParts(format.Parts, invalid));
        Assert.Throws<InvalidOperationException>(() => Build(format, () => invalid));
    }

    [Fact]
    public void A_versioned_format_reuses_parts_and_allocates_only_the_result_string()
    {
        var reads = 0;
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version");
        var cache = Build(format, () => { reads++; return "2"; }).Caches.Single();
        var prefix = "app:~2~cache:";
        var baseline = Bytes(key => prefix + key);
        var actual = Bytes(cache.FormatStandard);

        Assert.Equal(1, reads);
        Assert.InRange(actual, 1, baseline);
    }

    [Fact]
    public void Parsing_a_standard_key_allocates_only_the_values_it_returns()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "cache", "version", "region");
        var cache = Build(format, () => "2", parts: new StandardKeyParts(format.Parts, null, "west")).Caches.Single();
        var binding = cache.StandardBinding!;
        var key = cache.FormatStandard("entry");
        _ = binding.Parse(key);
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 256; i++)
        {
            _ = binding.Parse(key);
        }

        var perKey = (GC.GetAllocatedBytesForCurrentThread() - before) / 256;

        // The caller key, two part strings, the values array and the box that carries the parts: about 170 bytes.
        Assert.InRange(perKey, 1, 200);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_foreign_version_vetoes_a_claim_from_an_overlapping_keyspace(bool foreignHash)
    {
        var events = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "events", "version");
        var nested = new DelegateStandardKeyFormat("app:~3~events:*", key => "app:~3~events:" + key, key => key.StartsWith("app:~3~events:", StringComparison.Ordinal) ? key[14..] : null);
        var first = Build(events, () => "2", hash: foreignHash).Caches.Single();
        var second = Build(nested).Caches.Single() with { Name = "nested" };
        var space = new RegisteredKeySpace([first, second], "app:");

        var inspection = space.Inspect(first.Group, MoveSide.Standard, second.FormatStandard("entry"), KeyMoveKind.String);

        inspection.Owners.Should().BeEmpty();
        inspection.Blockers.Select(b => b.Cache).Should().Contain(second.Name);
    }

    [Fact]
    public void A_shared_format_can_partition_ownership_by_caller_key()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "events", "version");
        var first = Build(format, () => "2").Caches.Single() with { OwnsStandard = key => key.EndsWith(":first", StringComparison.Ordinal) };
        var second = Build(format, () => "3").Caches.Single() with { Name = "second", OwnsStandard = key => key.EndsWith(":second", StringComparison.Ordinal) };
        var space = new RegisteredKeySpace([first, second], "app:");

        var inspection = space.Inspect(first.Group, MoveSide.Standard, second.FormatStandard("second"), KeyMoveKind.String);

        inspection.Owners.Should().Equal(second.Name);
        inspection.Blockers.Should().BeEmpty();
    }

    [Fact]
    public void Siblings_can_share_a_format_and_own_different_part_values()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var builder = new RouterBuilder();
        foreach (var region in new[] { "east", "west" })
        {
            var prefix = $"legacy:{region}:";
            builder.Add(new RouterCacheRegistration<Item> { Name = region, Group = "group", RedisKey = key => prefix + key, Source = new FakeBackend([], clock) });
        }

        var setup = builder.UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)), moves => moves
            .UseLibraryKeyPrefix("app:").AddGroup("group").AddCache(Registration("east")).AddCache(Registration("west"))).BuildKeyMove()!;
        foreach (var cache in setup.Caches)
        {
            var inspection = setup.KeySpace.Inspect("group", MoveSide.Standard, cache.FormatStandard("entry"));
            inspection.Owners.Should().Equal(cache.Name);
            inspection.Blockers.Should().BeEmpty();
        }
    }

    [Fact]
    public void Siblings_that_differ_in_version_and_region_each_own_their_keys_and_a_stale_version_blocks()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var builder = new RouterBuilder();
        foreach (var region in new[] { "east", "west" })
        {
            var prefix = $"legacy:{region}:";
            builder.Add(new RouterCacheRegistration<Item> { Name = region, Group = "group", RedisKey = key => prefix + key, Source = new FakeBackend([], clock) });
        }

        var setup = builder.UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)), moves => moves
            .UseLibraryKeyPrefix("app:").AddGroup("group").AddCache(Registration("east", "2", owns: true)).AddCache(Registration("west", "3", owns: true))).BuildKeyMove()!;
        foreach (var cache in setup.Caches)
        {
            var inspection = setup.KeySpace.Inspect("group", MoveSide.Standard, cache.FormatStandard("entry"));
            inspection.Owners.Should().Equal(cache.Name);
            inspection.Blockers.Should().BeEmpty();
        }

        var west = setup.Caches.Single(c => c.Name == "west");
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "events", "version", "region");
        var stale = setup.KeySpace.Inspect("group", MoveSide.Standard, format.Format("entry", new StandardKeyParts(format.Parts, "2", "west")));
        stale.Owners.Should().BeEmpty();
        stale.Blockers.Select(b => b.Cache).Should().Contain(west.Name);
    }
    [Fact]
    public void Shared_standard_format_is_parsed_once_during_move_validation()
    {
        var format = new CountingFormat(new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "events", "version"));
        var first = Build(format, () => "2").Caches.Single() with { OwnsStandard = key => key.EndsWith(":first", StringComparison.Ordinal) };
        var second = first with
        {
            Name = "second",
            OwnsStandard = key => key.EndsWith(":second", StringComparison.Ordinal),
            InPlacePattern = "other:*",
            FormatInPlace = key => "other:" + key,
            ParseInPlace = key => key.StartsWith("other:", StringComparison.Ordinal) ? key[6..] : null,
        };
        var space = new RegisteredKeySpace([first, second], "app:");
        format.Reads = 0;

        space.IsMovable(first.Group, MoveSide.Standard, first.Name, first.FormatStandard("first"), null).Should().BeTrue();
        format.Reads.Should().Be(1);
    }

    [Fact]
    public void A_format_that_accepts_none_of_the_generic_probes_registers_and_a_sample_key_it_rejects_does_not()
    {
        var format = new RejectingFormat(new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "events", "version"));

        var act = () => Build(format, () => "2");
        var sampled = () => Build(format, () => "2", sample: "entry");

        act.Should().NotThrow();
        sampled.Should().Throw<InvalidOperationException>().WithMessage("*sample key*");
    }

    private static KeyMoveCacheRegistration Registration(string region, string version = "2", bool owns = false)
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "app", "events", "version", "region");
        return new KeyMoveCacheRegistration
        {
            Name = region, Group = "group", Version = () => version, StandardKeyFormat = format, OwnsStandardKey = owns ? _ => true : null,
            Parts = new StandardKeyParts(format.Parts, null, region), InPlaceKeysHaveNoVersion = true, InPlacePattern = $"legacy:{region}:*",
            ParseInPlaceKey = key => key.StartsWith($"legacy:{region}:", StringComparison.Ordinal) ? key[(8 + region.Length)..] : null,
        };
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

    private static KeyMoveSetup Build(IStandardKeyFormat format, Func<string>? version = null, bool hash = false, StandardKeyParts parts = default, Func<string>? routerProvider = null, string inPlacePattern = "legacy:*", string? sample = null, Func<string, string>? inPlaceKey = null, bool? versionless = null)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var router = routerProvider;
        versionless ??= inPlaceKey is null;
        inPlaceKey ??= key => "legacy:" + key;
        var builder = hash
            ? new RouterBuilder().AddHash(new RouterHashCacheRegistration<Item> { Name = "cache", Group = "group", RedisKey = inPlaceKey, Version = router, StandardKeyFormat = router is null ? null : format, Source = new FakeHashBackend([], clock) })
            : new RouterBuilder().Add(new RouterCacheRegistration<Item> { Name = "cache", Group = "group", RedisKey = inPlaceKey, Version = router, StandardKeyFormat = router is null ? null : format, Source = new FakeBackend([], clock) });
        return builder.UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)), moves => moves
            .UseLibraryKeyPrefix("app:").AddGroup("group").AddCache(new KeyMoveCacheRegistration
            {
                Name = "cache", Group = "group", InPlacePattern = inPlacePattern,
                ParseInPlaceKey = key => key.StartsWith("legacy:", StringComparison.Ordinal) ? key[7..] : null,
                StandardKeyFormat = format, Parts = parts, Version = version, SampleKey = sample, InPlaceKeysHaveNoVersion = versionless.Value,
            })).BuildKeyMove()!;
    }

    private sealed class RejectingFormat(IStandardKeyFormat inner) : IStandardKeyFormat
    {
        public IReadOnlyList<string> Parts => inner.Parts;

        public string Format(string key, StandardKeyParts parts) => throw new FormatException();

        public string Pattern(StandardKeyParts parts) => inner.Pattern(parts);

        public bool TryParse(string standardKey, out string key, out StandardKeyParts parts) => inner.TryParse(standardKey, out key, out parts);
    }

    private sealed class CountingFormat(IStandardKeyFormat inner) : IStandardKeyFormat
    {
        public int Reads { get; set; }

        public IReadOnlyList<string> Parts => inner.Parts;

        public string Format(string key, StandardKeyParts parts) => inner.Format(key, parts);

        public string Pattern(StandardKeyParts parts) => inner.Pattern(parts);

        public bool TryParse(string standardKey, out string key, out StandardKeyParts parts)
        {
            Reads++;
            return inner.TryParse(standardKey, out key, out parts);
        }
    }
}
