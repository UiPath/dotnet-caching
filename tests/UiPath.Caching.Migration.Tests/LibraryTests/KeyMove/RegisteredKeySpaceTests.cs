using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class RegisteredKeySpaceTests
{
    private const string Library = RegisteredTraitsTests.Library;

    [Fact]
    public void Patterns_are_the_distinct_patterns_of_the_group_s_caches_on_the_side()
    {
        var space = Space(RegisteredTraitsTests.Cache("a"), RegisteredTraitsTests.Cache("b"), RegisteredTraitsTests.Cache("c", group: "other"));

        space.Patterns("g1", MoveSide.Standard).Should().BeEquivalentTo($"{Library}n:a:*", $"{Library}n:b:*");
        space.Patterns("g1", MoveSide.InPlace).Should().BeEquivalentTo("l:a:*", "l:b:*");
        space.Patterns("none", MoveSide.Standard).Should().BeEmpty();
    }

    [Fact]
    public void The_owner_is_a_managed_cache_of_the_group_whose_predicate_accepts_the_key()
    {
        var space = Space(RegisteredTraitsTests.Cache("a"), RegisteredTraitsTests.Cache("b"), RegisteredTraitsTests.Cache("c"));

        space.OwnersOf("g1", MoveSide.Standard, $"{Library}n:b:k1").Should().Equal("b");
        space.OwnersOf("g1", MoveSide.InPlace, "l:a:k1").Should().Equal("a");
        space.OwnersOf("g1", MoveSide.Standard, $"{Library}n:c:k1").Should().Equal("c");
        space.OwnersOf("g1", MoveSide.Standard, "l:a:k1").Should().BeEmpty("a key of the other side is not standard");
        space.OwnersOf("g2", MoveSide.Standard, $"{Library}n:a:k1").Should().Equal(["a"], "ownership is judged across every registration, whatever the group asks");
    }

    [Fact]
    public void An_instance_move_takes_a_key_no_other_group_owns_leaves_a_key_only_other_groups_own_and_stops_on_a_shared_key()
    {
        static KeyMoveCache Wide(string name, string group) => RegisteredTraitsTests.Cache(name, group) with { OwnsStandard = k => k.StartsWith(Library + "n:", StringComparison.Ordinal) };
        var apart = InstanceKeyOwners.Of(Space(RegisteredTraitsTests.Cache("a"), RegisteredTraitsTests.Cache("c", group: "g2")), "g1");
        var inside = InstanceKeyOwners.Of(Space(Wide("a", "g1"), Wide("b", "g1")), "g1");
        var shared = InstanceKeyOwners.Of(Space(Wide("a", "g1"), Wide("s", "g2")), "g1");

        apart($"{Library}n:a:k1").Should().Be(InstanceKeyOwnership.Group);
        apart($"{Library}n:x:k1").Should().Be(InstanceKeyOwnership.Group, "a key no cache owns is moved, as before");
        apart($"{Library}n:c:k1").Should().Be(InstanceKeyOwnership.Foreign);
        inside($"{Library}n:a:k1").Should().Be(InstanceKeyOwnership.Group, "both owners are caches of the group");
        shared($"{Library}n:a:k1").Should().Be(InstanceKeyOwnership.Shared);
    }

    [Fact]
    public void An_instance_move_of_two_groups_gives_a_key_to_the_one_cache_that_owns_it_and_a_shared_key_to_none()
    {
        static KeyMoveCache Wide(string name, string group) => RegisteredTraitsTests.Cache(name, group) with { OwnsStandard = k => k.StartsWith(Library + "n:s:", StringComparison.Ordinal) };
        var space = Space(RegisteredTraitsTests.Cache("a"), RegisteredTraitsTests.Cache("c", group: "g2"), Wide("s", "g1"), Wide("t", "g2"));
        string? OwnerOf(string key) => InstanceKeyRegistration.FinalDataOwner(space, ["g1", "g2"], Library + key, RedisType.String);

        OwnerOf("n:a:k1").Should().Be("a");
        OwnerOf("n:c:k1").Should().Be("c");
        OwnerOf("n:s:k1").Should().BeNull("caches of two groups own the key");
        OwnerOf("n:x:k1").Should().BeNull("no cache owns the key");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_key_that_caches_of_two_groups_claim_as_different_types_has_no_owner_in_a_move_of_two_groups(bool hash)
    {
        const string key = Library + "n:c:k1";
        var (stored, claimed, type) = hash ? (KeyMoveKind.Hash, KeyMoveKind.String, RedisType.Hash) : (KeyMoveKind.String, KeyMoveKind.Hash, RedisType.String);
        var owner = RegisteredTraitsTests.Cache("c", group: "g2") with { Kind = stored };
        var other = RegisteredTraitsTests.Cache("h", group: "g1") with { Kind = claimed, StandardPattern = Library + "n:*", ParseStandard = k => k[Library.Length..] };

        InstanceKeyRegistration.FinalDataOwner(Space(owner, other), ["g1", "g2"], key, type).Should().BeNull("a cache of the other group claims the name too");
        InstanceKeyRegistration.FinalDataOwner(Space(owner), ["g1", "g2"], key, type).Should().Be("c");
        InstanceKeyRegistration.FinalDataOwner(Space(owner, other with { Group = "g2" }), ["g2"], key, type).Should().Be("c", "a move of one group reads the key as before");
    }

    [Fact]
    public void A_key_two_caches_accept_has_both_owners_and_is_never_movable_even_when_only_one_of_them_manages_it()
    {
        var a = RegisteredTraitsTests.Cache("a") with { OwnsStandard = k => k.StartsWith(Library + "n:", StringComparison.Ordinal) };
        var b = RegisteredTraitsTests.Cache("b") with { OwnsStandard = k => k.StartsWith(Library + "n:", StringComparison.Ordinal) };
        var space = Space(b, a);

        space.OwnersOf("g1", MoveSide.Standard, $"{Library}n:a:k").Should().Equal("a", "b");
        space.IsMovable("g1", MoveSide.Standard, "a", $"{Library}n:a:k", null).Should().BeFalse();
    }

    [Fact]
    public void The_keys_of_the_move_itself_are_excluded_before_any_ownership_delegate_runs()
    {
        var asked = new List<string>();
        var greedy = RegisteredTraitsTests.Cache("a") with
        {
            OwnsStandard = k =>
            {
                asked.Add(k);
                return true;
            },
            OwnsInPlace = k =>
            {
                asked.Add(k);
                return true;
            },
        };
        var space = Space(greedy);
        var nonce = new string('a', 32);

        foreach (var reserved in new[] { $"{Library}mg:{{g1}}:state", $"{Library}mg:{{ab}}:ctl:g1", $"mg:{Library}n:a:k", $"{Library}n:a:k:stg:{nonce}", $"{Library}mg:{{ab}}:l:xyz", $"{Library}mg:{{ab}}:s:{nonce}"})
        {
            space.OwnersOf("g1", MoveSide.Standard, reserved).Should().BeEmpty(reserved);
            space.OwnersOf("g1", MoveSide.InPlace, reserved).Should().BeEmpty(reserved);
        }

        asked.Should().BeEmpty();
        space.OwnersOf("g1", MoveSide.Standard, $"{Library}n:a:fine").Should().Equal("a");
    }

    [Fact]
    public void A_standard_key_outside_the_library_prefix_is_never_owned_or_movable()
    {
        var space = Space(RegisteredTraitsTests.Cache("a") with { OwnsStandard = _ => true, ParseStandard = k => k, FormatStandard = k => k });

        space.OwnersOf("g1", MoveSide.Standard, "other-app:n:a:k").Should().BeEmpty();
        space.IsMovable("g1", MoveSide.Standard, "a", "other-app:n:a:k", null).Should().BeFalse();
    }

    [Theory]
    [InlineData('.', true, "lib.n.a.k", true)]
    [InlineData('.', true, "lib:n:a:k", false)]
    [InlineData('.', true, "n.a.k.lib", false)]
    [InlineData('|', false, "n|a|k|lib", true)]
    [InlineData('|', false, "lib|n|a|k", false)]
    [InlineData('|', false, "n|a|k|other", false)]
    public void A_standard_key_is_owned_only_inside_the_library_affix_where_the_layout_puts_it(char separator, bool leads, string key, bool owned)
    {
        var composer = new KeyComposer(separator, leads ? KeyPlacement.Prefix : KeyPlacement.Suffix, shardKey: false);
        var space = new RegisteredKeySpace([RegisteredTraitsTests.Cache("a") with { OwnsStandard = _ => true, ParseStandard = k => k, FormatStandard = k => k }], composer.Affix("lib"), composer: composer);

        space.OwnersOf("g1", MoveSide.Standard, key).Should().Equal(owned ? ["a"] : []);
    }
    [Fact]
    public void A_suffix_move_finds_the_in_place_keys_its_parser_reads_and_owns_its_standard_keys_by_the_layout_affix()
    {
        var space = SuffixSpace(SuffixCache("a", "l:a:", "n:a:"));

        space.OwnersOf("g1", MoveSide.InPlace, "l:a:x.app.s").Should().Equal("a");
        space.InspectForSweep("g1", "l:a:x.app.s").Owners.Should().Equal("a");
        space.OwnersOf("g1", MoveSide.Standard, "n:a:x.app.s").Should().Equal("a");
        space.OwnersOf("g1", MoveSide.Standard, "n:a:x").Should().BeEmpty("a standard key carries the layout affix, not the record prefix");
    }

    [Fact]
    public void A_suffix_move_with_disjoint_patterns_migrates_with_parser_only_ownership()
    {
        var space = SuffixSpace(SuffixCache("a", "old:", "new:"));

        space.OwnersOf("g1", MoveSide.InPlace, "old:k.app.s").Should().Equal("a");
        space.IsMovable("g1", MoveSide.InPlace, "a", "old:k.app.s", null).Should().BeTrue();
        space.OwnersOf("g1", MoveSide.InPlace, "new:k.app.s").Should().BeEmpty("a key of the standard side is not a source key");
    }

    [Fact]
    public void A_suffix_source_key_inside_the_standard_keyspace_still_needs_a_predicate_of_its_own()
    {
        var overlapping = SuffixCache("a", "n:a:", "n:a:");

        SuffixSpace(overlapping).OwnersOf("g1", MoveSide.InPlace, "n:a:x.app.s").Should().BeEmpty();
        SuffixSpace(overlapping with { OwnsInPlace = _ => true }).OwnersOf("g1", MoveSide.InPlace, "n:a:x.app.s").Should().Equal("a");
    }

    [Fact]
    public void A_suffix_move_leaves_the_standard_keys_of_a_cache_it_does_not_move_to_their_own_cache()
    {
        var layout = KeyComposer.From(new KeyLayout('.', KeyPlacement.Suffix, "app.s"));
        var items = SuffixCache("a", "old:", "new:");
        var guarded = new RegisteredKeySpace([items], Library, composer: layout, guardedPatterns: ["old:queue:*.app.s"]);
        var open = new RegisteredKeySpace([items], Library, composer: layout);

        open.OwnersOf("g1", MoveSide.InPlace, "old:queue:1.app.s").Should().Equal(["a"], "without the guard the parser reads the set key");
        guarded.OwnersOf("g1", MoveSide.InPlace, "old:queue:1.app.s").Should().BeEmpty();
        guarded.InspectForSweep("g1", "old:queue:1.app.s").Owners.Should().BeEmpty();
        guarded.OwnersOf("g1", MoveSide.InPlace, "old:orders:1.app.s").Should().Equal("a");
    }

    [Fact]
    public void A_cache_whose_formatter_emits_another_kinds_affix_does_not_own_the_key_it_makes()
    {
        var layouts = new Dictionary<string, KeyComposer>
        {
            ["a"] = KeyComposer.From(new KeyLayout('.', KeyPlacement.Suffix, "app.s")),
            ["b"] = KeyComposer.From(new KeyLayout('.', KeyPlacement.Suffix, "app.h")),
        };
        var alerts = new List<KeyMoveAlert>();
        var honest = SuffixCache("a", "old:", "new:");
        var straying = honest with
        {
            FormatStandard = k => "new:" + k + ".app.h",
            ParseStandard = k => k.StartsWith("new:", StringComparison.Ordinal) && k.EndsWith(".app.h", StringComparison.Ordinal) ? k["new:".Length..^".app.h".Length] : null,
        };
        var hashes = SuffixCache("b", "hold:", "hash:") with
        {
            FormatStandard = k => "hash:" + k + ".app.h",
            ParseStandard = k => k.StartsWith("hash:", StringComparison.Ordinal) && k.EndsWith(".app.h", StringComparison.Ordinal) ? k["hash:".Length..^".app.h".Length] : null,
        };
        var composer = layouts["a"];
        RegisteredKeySpace Space(KeyMoveCache cache, Action<KeyMoveAlert>? alert = null) => new([cache, hashes], Library, alert, composer: composer, kindComposers: layouts);

        Space(honest).OwnersOf("g1", MoveSide.Standard, "new:x.app.s").Should().Equal("a");
        Space(honest).IsMovable("g1", MoveSide.InPlace, "a", "old:x.app.s", null).Should().BeTrue();

        var space = Space(straying, alerts.Add);
        space.OwnersOf("g1", MoveSide.Standard, "new:x.app.h").Should().BeEmpty("the key carries the affix of the hash caches, which the string cache does not own");
        space.IsMovable("g1", MoveSide.InPlace, "a", "old:x.app.s", null).Should().BeFalse();
        alerts.Should().ContainSingle(alert => alert.Code == "unmovable_destination");
        space.OwnersOf("g1", MoveSide.Standard, "hash:x.app.h").Should().Equal(["b"], "a hash cache still owns its own affix");
    }

    [Fact]
    public void A_key_that_does_not_round_trip_is_owned_but_not_movable()
    {
        var head = $"{Library}n:a:";
        var lossy = RegisteredTraitsTests.Cache("a") with { ParseStandard = k => k.StartsWith(head, StringComparison.Ordinal) ? k[head.Length..].ToLowerInvariant() : null };
        var space = Space(lossy);

        space.OwnersOf("g1", MoveSide.Standard, head + "KEY").Should().Equal("a");
        space.IsMovable("g1", MoveSide.Standard, "a", head + "KEY", null).Should().BeFalse("K1N(K2N(N)) differs");
        space.IsMovable("g1", MoveSide.Standard, "a", head + "key", null).Should().BeTrue();
        space.IsMovable("g1", MoveSide.InPlace, "a", "l:a:key", null).Should().BeTrue();
        space.IsMovable("g1", MoveSide.Standard, "missing", head + "key", null).Should().BeFalse();
    }

    [Fact]
    public void A_key_whose_destination_falls_outside_the_namespace_or_on_a_reserved_key_is_not_movable_and_alerts_once()
    {
        var alerts = new List<KeyMoveAlert>();
        var head = $"{Library}n:a:";
        var stray = RegisteredTraitsTests.Cache("a") with { FormatStandard = k => k == "special" ? "other:n:special" : head + k };
        var space = new RegisteredKeySpace([stray], Library, alerts.Add);

        space.IsMovable("g1", MoveSide.InPlace, "a", "l:a:plain", null).Should().BeTrue();
        space.IsMovable("g1", MoveSide.InPlace, "a", "l:a:special", null).Should().BeFalse("its standard form is outside the library prefix");
        space.IsMovable("g1", MoveSide.InPlace, "a", "l:a:special", null).Should().BeFalse();

        alerts.Should().ContainSingle(a => a.Code == "unmovable_destination" && a.Group == "g1" && a.Detail.StartsWith("a:", StringComparison.Ordinal));
        var reserved = new RegisteredKeySpace([RegisteredTraitsTests.Cache("a") with { FormatStandard = _ => $"{Library}mg:{{g1}}:state" }], Library);
        reserved.IsMovable("g1", MoveSide.InPlace, "a", "l:a:any", null).Should().BeFalse("a standard form on a reserved key is never written");
    }

    [Fact]
    public void In_reverse_the_in_place_destination_is_checked_the_same_way()
    {
        var head = $"{Library}n:a:";
        var space = new RegisteredKeySpace([RegisteredTraitsTests.Cache("a") with { FormatInPlace = k => k == "bad" ? $"{Library}mg:{{g1}}:ctl:g1" : "l:a:" + k, ParseInPlace = k => k.StartsWith("l:a:", StringComparison.Ordinal) ? k[4..] : null }], Library);

        space.IsMovable("g1", MoveSide.Standard, "a", head + "fine", null).Should().BeTrue();
        space.IsMovable("g1", MoveSide.Standard, "a", head + "bad", null).Should().BeFalse();
    }

    [Fact]
    public void A_mapping_into_another_cache_s_keys_or_to_a_key_that_reads_back_differently_is_an_invalid_mapping_in_both_directions()
    {
        var alerts = new List<KeyMoveAlert>();
        var a = RegisteredTraitsTests.Cache("a") with { FormatStandard = k => k == "x" ? $"{Library}n:b:x" : $"{Library}n:a:{k}", FormatInPlace = k => k == "x" ? "l:b:x" : $"l:a:{k}" };
        var b = RegisteredTraitsTests.Cache("b");
        var space = new RegisteredKeySpace([a, b], Library, alerts.Add);

        space.HasValidDestination("g1", MoveSide.InPlace, "a", "l:a:x").Should().BeFalse("its standard form is one of b's keys");
        space.IsMovable("g1", MoveSide.InPlace, "a", "l:a:x", null).Should().BeFalse();
        space.HasValidDestination("g1", MoveSide.Standard, "a", $"{Library}n:a:x").Should().BeFalse("its in-place form is one of b's keys");
        space.IsMovable("g1", MoveSide.Standard, "a", $"{Library}n:a:x", null).Should().BeFalse();
        space.IsMovable("g1", MoveSide.InPlace, "a", "l:a:fine", null).Should().BeTrue();
        space.IsMovable("g1", MoveSide.Standard, "a", $"{Library}n:a:fine", null).Should().BeTrue();

        var skewed = new RegisteredKeySpace([RegisteredTraitsTests.Cache("a") with { ParseStandard = k => k.StartsWith($"{Library}n:a:", StringComparison.Ordinal) ? "always-the-same" : null }], Library);
        skewed.IsMovable("g1", MoveSide.InPlace, "a", "l:a:one", null).Should().BeFalse("the standard key reads back as another caller key");
    }

    [Fact]
    public void An_in_place_key_under_the_library_prefix_is_the_library_s_own_unless_the_cache_says_it_owns_such_keys()
    {
        var greedy = RegisteredTraitsTests.Cache("a") with { ParseInPlace = k => k };
        var explicitOwner = greedy with { OwnsInPlace = _ => true };

        new RegisteredKeySpace([greedy], Library).OwnersOf("g1", MoveSide.InPlace, $"{Library}n:a:k").Should().BeEmpty();
        new RegisteredKeySpace([explicitOwner], Library).OwnersOf("g1", MoveSide.InPlace, $"{Library}n:a:k").Should().Equal("a");
    }

    [Fact]
    public void A_cache_that_maps_validly_again_alerts_again_after_a_new_defect()
    {
        var alerts = new List<KeyMoveAlert>();
        var broken = true;
        var cache = RegisteredTraitsTests.Cache("a") with { FormatStandard = k => broken ? "other:" + k : $"{Library}n:a:{k}" };
        var space = new RegisteredKeySpace([cache], Library, alerts.Add);

        space.IsMovable("g1", MoveSide.InPlace, "a", "l:a:k", null).Should().BeFalse();
        broken = false;
        space.IsMovable("g1", MoveSide.InPlace, "a", "l:a:k", null).Should().BeTrue();
        broken = true;
        space.IsMovable("g1", MoveSide.InPlace, "a", "l:a:k", null).Should().BeFalse();

        alerts.Should().HaveCount(2, "the alert re-arms once the mapping was valid");
    }

    [Fact]
    public void The_source_life_comes_from_the_registration()
    {
        var space = Space(RegisteredTraitsTests.Cache("a", ttl: TimeSpan.FromMinutes(7)));

        space.MaxSourceTtl("g1", "a").Should().Be(TimeSpan.FromMinutes(7));
        space.MaxSourceTtl("g1", "b").Should().BeNull();
    }

    private static RegisteredKeySpace Space(params KeyMoveCache[] caches) => new(caches, Library);

    // The library prefix names the move's records only; the data keys end with the layout's affix.
    private static RegisteredKeySpace SuffixSpace(params KeyMoveCache[] caches) =>
        new(caches, Library, composer: KeyComposer.From(new KeyLayout('.', KeyPlacement.Suffix, "app.s")));

    private static KeyMoveCache SuffixCache(string name, string inPlaceHead, string standardHead)
    {
        static string? Strip(string key, string head) => key.StartsWith(head, StringComparison.Ordinal) && key.EndsWith(".app.s", StringComparison.Ordinal) ? key[head.Length..^".app.s".Length] : null;
        return new(name, "g1", false, false, false, null, inPlaceHead + "*.app.s", k => inPlaceHead + k + ".app.s", k => Strip(k, inPlaceHead), standardHead + "*.app.s", k => standardHead + k + ".app.s", k => Strip(k, standardHead));
    }
}
