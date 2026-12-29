using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class MoveKeyNamesTests
{
    private const string Group = "g1";

    public static TheoryData<string> Prefixes => ["", "app:", "{shard}:"];

    [Theory]
    [InlineData("{customer42}:value")]
    [InlineData("{another}:value")]
    public void On_a_multislot_source_the_control_and_witness_sets_share_the_data_slot(string logical)
    {
        const string prefix = "app:";
        var names = new MoveKeyNames(prefix, "instance:", cluster: true);
        var witness = names.WitnessRecords(RecordSide.Src, Group, logical);
        var slot = HashSlot.Of(prefix + logical);

        names.NeedsContractSlotIndex.Should().BeTrue();
        HashSlot.Of(witness.Effect.Control.Prepend(prefix).ToString()).Should().Be(slot);
        HashSlot.Of(witness.Effect.Tokens.Prepend(prefix).ToString()).Should().Be(slot);
        HashSlot.Of(witness.PeerWitnesses.Prepend(prefix).ToString()).Should().Be(slot);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_marker_record_name_matches_the_marker_scan_and_gives_back_its_data_key_and_no_other_record_does(bool cluster)
    {
        var names = new MoveKeyNames("app:", "lib?*", cluster);
        const string data = "lib?*c1:key1";
        var records = names.InstanceRecords(RecordSide.Dst, Group, data);
        var marker = records.Effect.Marker.ToString();
        var pattern = names.InstanceMarkerPattern();

        GlobPatterns.Matches(pattern, marker).Should().BeTrue();
        GlobPatterns.Matches(pattern, "libXY" + marker["lib?*".Length..]).Should().BeFalse("the library prefix is matched as written");
        names.InstanceMarkedKey(marker).Should().Be(data);
        names.InstanceMarkedKey(records.Effect.Tokens.ToString()).Should().BeNull();
        names.InstanceMarkedKey(marker.Replace(":key:", ":key:x", StringComparison.Ordinal)).Should().Be(cluster ? null : "x" + data, "a name of another slot does not round trip");
    }

    [Theory]
    [InlineData("{shard}:", true)]
    [InlineData("app:{shard}:", true)]
    [InlineData("app:", false)]
    [InlineData("", false)]
    public void The_mark_shares_one_slot_with_the_state_and_the_controls_when_the_prefix_has_a_tag(string prefix, bool cluster)
    {
        var names = new MoveKeyNames(prefix, "lib:", cluster);

        names.Mark.ToString().Should().Be("lib:mg:mark");
        ReservedKeys.IsReserved("lib:", names.Mark.ToString()).Should().BeTrue("no registration and no dry run may take it for a data key");
        if (cluster)
        {
            RedisKey[] keys = [names.Mark, names.State(Group), names.State("other"), names.Control(Group, 77), names.Control("other", 5), names.Claim("app")];
            keys.Select(key => names.SlotOf(key.ToString())).Distinct().Should().Equal(HashSlot.Of(prefix));
        }
    }

    [Theory]
    [MemberData(nameof(Prefixes))]
    public void Contract_journal_and_token_inventory_share_the_data_slot(string prefix)
    {
        var names = new MoveKeyNames(prefix, "app?*", cluster: true);
        const string data = "s:{cache:key}";
        const string group = "g[1]";
        var journal = names.ContractJournal(group, data).ToString();
        var inventory = names.ContractTokens(group, data).ToString();
        names.SlotOf(journal).Should().Be(names.SlotOf(data));
        names.SlotOf(inventory).Should().Be(names.SlotOf(data));
        GlobPatterns.Matches(names.ContractPattern(group, "contract"), journal).Should().BeTrue();
        GlobPatterns.Matches(names.ContractPattern(group, "contract"), inventory).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(Prefixes))]
    public void Reverse_names_and_the_control_record_are_in_the_slot_of_the_in_place_key(string prefix)
    {
        var names = new MoveKeyNames(prefix, "", cluster: true);

        foreach (var key in InPlaceKeys())
        {
            var slot = names.SlotOf(key);
            names.SlotOf(names.ReverseFence(key).ToString()).Should().Be(slot, key);
            names.SlotOf(names.ReverseStaging(key, "abc123").ToString()).Should().Be(slot, key);
            names.SlotOf(names.ControlFor(Group, key).ToString()).Should().Be(slot, key);
        }
    }

    [Theory]
    [MemberData(nameof(Prefixes))]
    public void Forward_names_share_the_slot_of_a_tagged_standard_key(string prefix)
    {
        var names = new MoveKeyNames(prefix, "", cluster: true);
        for (var i = 0; i < 100; i++)
        {
            var standard = $"app:s:{{cache:k{i}}}";

            names.SlotOf(names.ForwardFence(standard).ToString()).Should().Be(names.SlotOf(standard));
            names.SlotOf(names.ForwardStaging(standard, "n0nce").ToString()).Should().Be(names.SlotOf(standard));
        }
    }

    // The cutover reads the state without asking the server whether it is a cluster.
    [Theory]
    [InlineData("")]
    [InlineData("{app}:")]
    public void The_name_of_the_state_is_the_same_on_a_cluster(string connectorPrefix) =>
        new MoveKeyNames(connectorPrefix, "lib:", cluster: true).State("g").Should().Be(new MoveKeyNames(string.Empty, "lib:", cluster: false).State("g"));

    [Fact]
    public void Forward_fence_of_an_untagged_standard_key_throws_under_an_untagged_prefix()
    {
        var names = new MoveKeyNames("app:", "", cluster: true);

        var fence = () => names.ForwardFence("s:plain");
        var staging = () => names.ForwardStaging("s:plain", "n0nce");

        fence.Should().Throw<ArgumentException>();
        staging.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void Forward_fence_of_an_untagged_standard_key_is_fine_under_a_tagged_prefix()
    {
        var names = new MoveKeyNames("{shard}:", "", cluster: true);

        var act = () => names.ForwardFence("s:plain");

        act.Should().NotThrow();
        names.SlotOf(names.ForwardFence("s:plain").ToString()).Should().Be(names.SlotOf("s:plain"));
    }

    [Theory]
    [InlineData("", 16384)]
    [InlineData("app:", 16384)]
    public void Slot_set_covers_every_slot_under_an_untagged_prefix(string prefix, int count)
    {
        var names = new MoveKeyNames(prefix, "", cluster: true);

        names.SlotSet().Should().HaveCount(count).And.OnlyHaveUniqueItems();
        names.ControlRecords(Group).Should().HaveCount(count);
        names.ControlRecords(Group).Select(r => r.Key.ToString()).Distinct().Should().HaveCount(count);
    }

    [Fact]
    public void Slot_set_is_the_prefix_slot_under_a_tagged_prefix()
    {
        var names = new MoveKeyNames("{shard}:", "", cluster: true);

        names.SlotSet().Should().Equal(HashSlot.Of("{shard}:"));
        names.ControlRecords(Group).Should().ContainSingle();
        foreach (var key in InPlaceKeys())
        {
            names.ControlFor(Group, key).ToString().Should().Be(names.ControlRecords(Group)[0].Key.ToString());
        }
    }

    [Fact]
    public void Slot_set_is_one_record_without_a_cluster()
    {
        var names = new MoveKeyNames("app:", "", cluster: false);

        names.SlotSet().Should().HaveCount(1);
        names.ControlRecords(Group).Should().ContainSingle();
    }

    [Fact]
    public void Names_without_a_cluster_carry_no_braces()
    {
        var names = new MoveKeyNames("app:", "", cluster: false);

        names.ControlFor(Group, "n:c,k").ToString().Should().Be("mg:ctl:g1");
        var fence = names.ReverseFence("n:c,k").ToString();
        fence.Should().StartWith("mg:l:");
        fence["mg:l:".Length..].Should().HaveLength(11);
        names.ReverseStaging("n:c,k", "abc").ToString().Should().Be("mg:s:abc");
        names.ReverseFence("n:c,k").ToString().Should().Be(fence);
        foreach (var name in new[] { fence, names.ControlFor(Group, "x").ToString(), names.ReverseStaging("x", "abc").ToString() })
        {
            name.Should().NotContain("{").And.NotContain("}");
        }
    }

    [Fact]
    public void Reverse_fence_hash_is_eleven_characters_and_differs_per_key()
    {
        var names = new MoveKeyNames("", "", cluster: true);
        var fences = InPlaceKeys().Select(k => names.ReverseFence(k).ToString()).ToList();

        foreach (var fence in fences)
        {
            fence[(fence.IndexOf(":l:", StringComparison.Ordinal) + 3)..].Should().HaveLength(11);
        }

        fences.Should().OnlyHaveUniqueItems();
    }

    [Theory]
    [MemberData(nameof(Prefixes))]
    public void The_library_prefix_starts_every_name_that_carries_no_standard_key(string prefix)
    {
        foreach (var cluster in new[] { true, false })
        {
            var names = new MoveKeyNames(prefix, "lib:", cluster);

            names.ControlFor(Group, "n:c,k").ToString().Should().StartWith("lib:mg:");
            names.ControlRecords(Group).Should().OnlyContain(r => r.Key.ToString().StartsWith("lib:mg:", StringComparison.Ordinal));
            names.ReverseFence("n:c,k").ToString().Should().StartWith("lib:mg:");
            names.ReverseStaging("n:c,k", "abc").ToString().Should().StartWith("lib:mg:");
        }
    }

    [Fact]
    public void The_names_have_the_documented_shape_with_a_library_prefix()
    {
        var plain = new MoveKeyNames("", "lib:", cluster: false);
        var tagged = new MoveKeyNames("", "lib:", cluster: true);

        plain.ControlFor(Group, "x").ToString().Should().Be("lib:mg:ctl:g1");
        plain.ReverseFence("x").ToString().Should().StartWith("lib:mg:l:");
        plain.ReverseStaging("x", "abc").ToString().Should().Be("lib:mg:s:abc");
        tagged.ControlFor(Group, "x").ToString().Should().MatchRegex(@"^lib:mg:\{[0-9a-z]{1,4}\}:ctl:g1$");
        tagged.ReverseFence("x").ToString().Should().MatchRegex(@"^lib:mg:\{[0-9a-z]{1,4}\}:l:");
        tagged.ReverseStaging("x", "abc").ToString().Should().MatchRegex(@"^lib:mg:\{[0-9a-z]{1,4}\}:s:abc$");
    }

    [Theory]
    [MemberData(nameof(Prefixes))]
    public void The_forward_names_do_not_get_the_library_prefix(string prefix)
    {
        var names = new MoveKeyNames(prefix, "lib:", cluster: true);
        var standard = "app:s:{cache:k1}";

        names.ForwardFence(standard).ToString().Should().NotStartWith("lib:");
        names.ForwardStaging(standard, "n0nce").ToString().Should().NotStartWith("lib:");
    }

    [Theory]
    [MemberData(nameof(Prefixes))]
    public void Slots_still_equal_the_slot_of_the_data_key_with_a_library_prefix(string prefix)
    {
        var names = new MoveKeyNames(prefix, "lib:", cluster: true);

        foreach (var key in InPlaceKeys())
        {
            var slot = names.SlotOf(key);
            names.SlotOf(names.ReverseFence(key).ToString()).Should().Be(slot, key);
            names.SlotOf(names.ReverseStaging(key, "abc123").ToString()).Should().Be(slot, key);
            names.SlotOf(names.ControlFor(Group, key).ToString()).Should().Be(slot, key);
        }
    }

    [Theory]
    [InlineData("a{b")]
    [InlineData("a}b")]
    [InlineData("{x}:")]
    public void A_library_prefix_with_a_brace_throws(string libraryPrefix)
    {
        foreach (var cluster in new[] { true, false })
        {
            var act = () => new MoveKeyNames("", libraryPrefix, cluster);

            act.Should().Throw<ArgumentException>();
        }
    }

    [Fact]
    public void Two_library_prefixes_name_different_control_records_for_one_group()
    {
        foreach (var cluster in new[] { true, false })
        {
            var one = new MoveKeyNames("", "one:", cluster);
            var two = new MoveKeyNames("", "two:", cluster);

            one.ControlFor(Group, "x").ToString().Should().NotBe(two.ControlFor(Group, "x").ToString());
        }
    }

    [Theory]
    [InlineData("a{b")]
    [InlineData("{}x")]
    public void A_prefix_with_an_empty_or_unmatched_brace_throws_on_a_cluster(string prefix)
    {
        var act = () => new MoveKeyNames(prefix, "", cluster: true);

        act.Should().Throw<ArgumentException>();
    }

    [Theory]
    [InlineData("a+b")]
    [InlineData("a@b")]
    [InlineData("a=b")]
    [InlineData("a{b")]
    [InlineData("a}b")]
    [InlineData("")]
    public void Validate_name_rejects_the_characters_the_names_are_built_with(string name)
    {
        var act = () => MoveKeyNames.ValidateName(name, "p");

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void The_seed_marker_of_a_cache_is_never_the_version_set_of_another_cache()
    {
        var names = new MoveKeyNames("", "", cluster: true);

        names.VersionSeed(Group, "x").Should().NotBe(names.Versions(Group, "x:seed"));
        names.VersionSeed(Group, "x:seed").Should().NotBe(names.Versions(Group, "x:seed:seed"));
        names.SlotOf(names.VersionSeed(Group, "x").ToString()).Should().Be(names.SlotOf(names.Versions(Group, "x").ToString()));
    }

    [Fact]
    public void Validate_name_accepts_an_ordinary_name()
    {
        var act = () => MoveKeyNames.ValidateName("cache-1_x", "p");

        act.Should().NotThrow();
    }

    [Theory]
    [InlineData("{}", true, false)]
    [InlineData("a{}b", false, false)]
    [InlineData("a{b", true, false)]
    [InlineData("a}b{", true, false)]
    [InlineData("a{b}c", true, true)]
    [InlineData("plain", true, true)]
    [InlineData("a{b", false, true)]
    [InlineData("a}b{", false, true)]
    public void Key_text_validity_depends_on_braces_and_the_cluster(string key, bool cluster, bool valid) => MoveKeyNames.IsValidKeyText(key, cluster).Should().Be(valid);

    private static IEnumerable<string> InPlaceKeys() =>
        Enumerable.Range(0, 200).Select(i => $"n:cache{i % 7},c:key{i}");
}
