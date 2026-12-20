using System.Text;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceAllowedKeyPrefixesTests
{
    [Theory]
    [InlineData("app:units:", true)]
    [InlineData("app:units:1", true)]
    [InlineData("app:{units:1}", true)]
    [InlineData("app:teams:x", true)]
    [InlineData("app:unit", false)]
    [InlineData("app:unitsx", false)]
    [InlineData("app:", false)]
    [InlineData("zzz", false)]
    [InlineData("", false)]
    public void A_key_matches_when_one_of_the_prefixes_starts_its_bytes(string key, bool matches)
    {
        var set = Set("app:units:", "app:{units:", "app:teams:");

        set.Matches(Encoding.UTF8.GetBytes(key)).Should().Be(matches);
    }

    [Fact]
    public void A_prefix_another_one_starts_is_merged_into_it_and_duplicates_count_once()
    {
        var set = Set("app:units:", "app:units:team:", "app:", "app:units:", "b");

        set.Prefixes.Select(Encoding.UTF8.GetString).Should().Equal("app:", "b");
        set.Matches("app:units:team:1"u8).Should().BeTrue();
    }

    [Fact]
    public void Prefixes_that_only_share_a_start_stay_apart()
    {
        var set = Set("app:a:", "app:ab:", "app:b:");

        set.Count.Should().Be(3);
        set.Matches("app:ab:1"u8).Should().BeTrue();
        set.Matches("app:a:1"u8).Should().BeTrue();
        set.Matches("app:a"u8).Should().BeFalse();
        set.Matches("app:aa"u8).Should().BeFalse("the greatest prefix below the key does not start it, and no other can");
    }

    [Fact]
    public void A_side_with_no_prefix_keeps_the_first_version_so_a_move_without_factory_caches_writes_what_it_wrote_before()
    {
        var (src, dst) = InstanceAllowedKeys.Encode(new InstanceMoveGateSettings(AllowedSourceKeys: ["k"]), Side(RecordSide.Src), Side(RecordSide.Dst));

        src.Should().Be("v1:" + Convert.ToHexString("app:k"u8) + "," + Convert.ToHexString("{app:k}"u8));
        dst.Should().Be("v1:");
        InstanceAllowedKeys.FromEncoded(1, (src, dst)).HasPrefixes.Should().BeFalse();
    }

    [Fact]
    public void Prefixes_are_written_in_the_second_version_merged_and_read_back_on_both_sides()
    {
        var settings = new InstanceMoveGateSettings(AllowedSourceKeys: ["k"]) { AllowedKeyPrefixes = ["lib:units:", "lib:units:a:", "lib:{units:"] };

        var (src, dst) = InstanceAllowedKeys.Encode(settings, Side(RecordSide.Src), Side(RecordSide.Dst));
        var read = InstanceAllowedKeys.FromEncoded(1, (src, dst));

        src.Should().Be("v2:" + Convert.ToHexString("app:k"u8) + "," + Convert.ToHexString("{app:k}"u8) + "|" + Convert.ToHexString("lib:units:"u8) + "," + Convert.ToHexString("lib:{units:"u8));
        dst.Should().Be("v2:|" + Convert.ToHexString("lib:units:"u8) + "," + Convert.ToHexString("lib:{units:"u8));
        read.HoldsByPrefix(RecordSide.Src, Side(RecordSide.Src), "app:lib:units:1").Should().BeTrue();
        read.HoldsByPrefix(RecordSide.Dst, Side(RecordSide.Dst), "app:lib:{units:1}").Should().BeTrue("the hash-tagged form of a shard key format");
        read.HoldsByPrefix(RecordSide.Dst, Side(RecordSide.Dst), "{app:lib:units:1}").Should().BeTrue("the form that wraps the connector prefix in a hash tag");
        read.HoldsByPrefix(RecordSide.Src, Side(RecordSide.Src), "app:lib:teams:1").Should().BeFalse();
        read.HoldsByPrefix(RecordSide.Src, Side(RecordSide.Src), "other:lib:units:1").Should().BeFalse("a key outside the connector prefix has no name to compare");
        read.Holds(RecordSide.Src, "app:k").Should().BeTrue("the exact keys still read");
    }

    [Theory]
    [InlineData("v1:|AA")]
    [InlineData("v2:")]
    [InlineData("v2:|")]
    [InlineData("v2:AA")]
    [InlineData("v2:|aa")]
    [InlineData("v2:|AA|BB")]
    [InlineData("v2:|6170703A,6170703A61")]
    public void A_prefix_value_that_no_start_writes_reads_as_none(string value) =>
        Read(value, "v1:").Should().BeNull();

    [Fact]
    public void A_node_that_reads_only_the_first_version_reads_no_set_from_a_record_with_prefixes()
    {
        var settings = new InstanceMoveGateSettings { AllowedKeyPrefixes = ["lib:units:"] };
        var (src, dst) = InstanceAllowedKeys.Encode(settings, Side(RecordSide.Src), Side(RecordSide.Dst));

        // An earlier build reads a side only when its value starts with v1:, and takes no set, so touches nothing, when either side does not.
        src.Should().NotStartWith("v1:");
        dst.Should().NotStartWith("v1:");
        ReadFirstVersionOnly(src).Should().BeNull();
    }

    [Fact]
    public void The_signature_tells_apart_two_records_that_differ_only_in_their_prefixes()
    {
        var plain = InstanceAllowedKeys.FromEncoded(1, ("v1:AA", "v1:"));
        var one = InstanceAllowedKeys.FromEncoded(1, ("v2:AA|" + Convert.ToHexString("p:"u8), "v1:"));
        var other = InstanceAllowedKeys.FromEncoded(1, ("v2:AA|" + Convert.ToHexString("q:"u8), "v1:"));

        plain.Signature.Should().Be("AA|", "a record with no prefix keeps the signature it had");
        one.Signature.Should().NotBe(plain.Signature).And.NotBe(other.Signature, "the inventory cache, the mover pass and the drain certificate all compare this signature");
    }

    [Fact]
    public void The_cache_list_entry_names_the_set_of_prefixes_and_none_without_one()
    {
        NodeAdvert.FactoryCachePrefixId(null).Should().BeNull();
        NodeAdvert.FactoryCachePrefixId([]).Should().BeNull();
        NodeAdvert.FactoryCachePrefixId(["a:", "a:b:"]).Should().Be(NodeAdvert.FactoryCachePrefixId(["a:"]), "a merged prefix names the same set");
        NodeAdvert.FactoryCachePrefixId(["a:"]).Should().NotBe(NodeAdvert.FactoryCachePrefixId(["b:"]));
        MoveKeyNames.IsValidName(NodeAdvert.FactoryCachePrefixId(["a:"])).Should().BeFalse("no state may ever adopt it as a cache");
    }

    private static KeyPrefixSet Set(params string[] prefixes) => KeyPrefixSet.Of(prefixes.Select(Encoding.UTF8.GetBytes));

    private static InstanceSide Side(RecordSide role) => InstanceInventoryScopeTests.SideOf(role, "app:");

    private static InstanceAllowedKeys? Read(string source, string destination) =>
        InstanceAllowedKeys.FromRecord([.. InstanceAllowedKeys.ToRecord(1, (source, destination))]);

    // The parse of a side that a build without prefixes runs: v1: and comma-separated upper-case hex, nothing else.
    private static HashSet<string>? ReadFirstVersionOnly(string value)
    {
        if (!value.StartsWith("v1:", StringComparison.Ordinal))
        {
            return null;
        }

        var body = value[3..];
        return body.Length == 0 ? [] : [.. body.Split(',')];
    }
}
