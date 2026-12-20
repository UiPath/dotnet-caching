using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceAllowedKeysTests
{
    [Fact]
    public void The_record_the_start_writes_reads_back_and_a_changed_field_or_a_changed_sum_reads_as_none()
    {
        var entries = InstanceAllowedKeys.ToRecord(7, ("v1:AA", "v1:"));

        entries.Select(entry => (string)entry.Name!).Should().BeEquivalentTo(["v", "mv", "src", "dst", "sum"]);
        InstanceAllowedKeys.FromRecord(entries)!.Signature.Should().Be("AA|");
        InstanceAllowedKeys.FromRecord(entries)!.Sum.Should().Be(InstanceAllowedKeys.Checksum(7, "v1:AA", "v1:"));
        InstanceAllowedKeys.FromRecord([.. entries.Where(entry => entry.Name != "sum"), new HashEntry("sum", "00")]).Should().BeNull("a record whose sum does not match its content is not read");
        InstanceAllowedKeys.FromRecord([.. entries.Where(entry => entry.Name != "src"), new HashEntry("src", "v1:BB")]).Should().BeNull("a changed set breaks the sum");
        InstanceAllowedKeys.FromRecord([.. entries.Where(entry => entry.Name != "mv"), new HashEntry("mv", 8)]).Should().BeNull("a changed move breaks the sum");
        InstanceAllowedKeys.FromRecord([.. entries, new HashEntry("extra", "1")]).Should().BeNull("a record holds exactly its five fields");
        InstanceAllowedKeys.FromRecord([]).Should().BeNull();
    }
    [Fact]
    public void The_stored_record_holds_each_sides_exact_physical_keys_in_both_forms_and_reads_back_by_bytes()
    {
        var source = InstanceInventoryScopeTests.SideOf(RecordSide.Src, "app:");
        var destination = InstanceInventoryScopeTests.SideOf(RecordSide.Dst, "{d}:");
        var settings = new InstanceMoveGateSettings(AllowedSourceKeys: ["router:inventory"], AllowedDestinationKeys: ["router:inventory"]);

        var (src, dst) = InstanceAllowedKeys.Encode(settings, source, destination);
        var read = InstanceAllowedKeys.FromEncoded(1, (src, dst));

        read.Holds(RecordSide.Src, "app:router:inventory").Should().BeTrue();
        read.Holds(RecordSide.Src, "{app:router:inventory}").Should().BeTrue("the form that wraps the prefix in a hash tag");
        read.Holds(RecordSide.Src, "app:router:inventory2").Should().BeFalse();
        read.Holds(RecordSide.Src, "{d}:router:inventory").Should().BeFalse("each side has its own keys");
        read.Holds(RecordSide.Dst, "{d}:router:inventory").Should().BeTrue();
        read.Holds(RecordSide.Dst, "{{d}:router:inventory}").Should().BeFalse("a prefix with a brace has no wrapped form");
    }

    [Theory]
    [InlineData(null, "v1:")]
    [InlineData("v1:", null)]
    [InlineData("v2:AA", "v1:")]
    [InlineData("v1:AA,", "v1:")]
    [InlineData("v1:aa", "v1:")]
    [InlineData("v1:A", "v1:")]
    [InlineData("v1:", "v1:GG")]
    public void A_record_that_is_missing_or_malformed_on_either_side_reads_as_none(string? source, string? destination) =>
        Read(source, destination).Should().BeNull();

    [Fact]
    public void A_record_of_empty_sets_reads_as_a_set_that_holds_nothing() =>
        Read("v1:", "v1:")!.Holds(RecordSide.Src, "anything").Should().BeFalse();

    [Fact]
    public void With_no_allowed_key_on_either_side_nothing_is_covered_and_no_key_is_built_or_encoded()
    {
        var none = Read("v1:", "v1:")!;

        // A side that is never asked for the opposite key: a null one fails the call if it is.
        none.Covers(null!, RecordSide.Src, "app:a", "a").Should().BeFalse();
        none.Covers(null!, RecordSide.Dst, "app:a", "a").Should().BeFalse();
    }

    [Fact]
    public void An_empty_side_is_not_asked_for_its_opposite_key()
    {
        var onlySource = Read("v1:" + Convert.ToHexString("app:a"u8), "v1:")!;

        onlySource.Covers(null!, RecordSide.Src, "app:a", "a").Should().BeTrue("the scanned key is allowed on its own side");
        onlySource.Covers(null!, RecordSide.Src, "app:b", "b").Should().BeFalse("the destination holds no key, so the destination key is never built");
    }

    // A record with the given sets and a checksum that matches them, so only the sets themselves can fail to read; a null set leaves its field out.
    private static InstanceAllowedKeys? Read(string? source, string? destination)
    {
        var entries = new List<HashEntry> { new(InstanceAllowedKeys.VersionField, "1"), new(InstanceAllowedKeys.MoveField, 1) };
        if (source is not null)
        {
            entries.Add(new HashEntry(InstanceAllowedKeys.SourceField, source));
        }

        if (destination is not null)
        {
            entries.Add(new HashEntry(InstanceAllowedKeys.DestinationField, destination));
        }

        entries.Add(new HashEntry(InstanceAllowedKeys.SumField, InstanceAllowedKeys.Checksum(1, source ?? string.Empty, destination ?? string.Empty)));
        return InstanceAllowedKeys.FromRecord([.. entries]);
    }
}
