using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceAllowedKeysTests
{
    private const string Id = "abc";

    [Fact]
    public void Only_the_start_transition_stores_the_approved_keys_with_the_move()
    {
        var approved = (Source: "v1:AA", Destination: "v1:");
        var start = Target(KeyMoveStates.Off, "none", KeyMoveStates.Preparing, "fwd");
        var copy = Target(KeyMoveStates.Preparing, "fwd", KeyMoveStates.Copying, "fwd", nPop: 1);

        StageDriver.WithAllowedKeys(start, null).Set.Should().BeNull("a start with no gate input stores nothing");
        StageDriver.WithAllowedKeys(start, Gate(approved)).Set.Should().Contain([(StateFields.AllowedKeysSource, "v1:AA"), (StateFields.AllowedKeysDestination, "v1:")]);
        StageDriver.WithAllowedKeys(copy, Gate(approved)).Set.Should().BeNull("the record is written once, by the start, and kept by every later transition");
    }

    [Fact]
    public void The_stored_record_holds_each_sides_exact_physical_keys_in_both_forms_and_reads_back_by_bytes()
    {
        var source = InstanceInventoryScopeTests.SideOf(RecordSide.Src, "app:");
        var destination = InstanceInventoryScopeTests.SideOf(RecordSide.Dst, "{d}:");
        var settings = new InstanceMoveGateSettings(AllowedSourceKeys: ["router:inventory"], AllowedDestinationKeys: ["router:inventory"]);

        var (src, dst) = InstanceAllowedKeys.Encode(settings, source, destination);
        var read = InstanceAllowedKeys.Persisted(State(src, dst))!;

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
        InstanceAllowedKeys.Persisted(State(source, destination)).Should().BeNull();

    [Fact]
    public void A_record_of_empty_sets_reads_as_a_set_that_holds_nothing() =>
        InstanceAllowedKeys.Persisted(State("v1:", "v1:"))!.Holds(RecordSide.Src, "anything").Should().BeFalse();

    [Fact]
    public void With_no_allowed_key_on_either_side_nothing_is_covered_and_no_key_is_built_or_encoded()
    {
        var none = InstanceAllowedKeys.Persisted(State("v1:", "v1:"))!;

        // A side that is never asked for the opposite key: a null one fails the call if it is.
        none.Covers(null!, RecordSide.Src, "app:a", "a").Should().BeFalse();
        none.Covers(null!, RecordSide.Dst, "app:a", "a").Should().BeFalse();
    }

    [Fact]
    public void An_empty_side_is_not_asked_for_its_opposite_key()
    {
        var onlySource = InstanceAllowedKeys.Persisted(State("v1:" + Convert.ToHexString("app:a"u8), "v1:"))!;

        onlySource.Covers(null!, RecordSide.Src, "app:a", "a").Should().BeTrue("the scanned key is allowed on its own side");
        onlySource.Covers(null!, RecordSide.Src, "app:b", "b").Should().BeFalse("the destination holds no key, so the destination key is never built");
    }

    private static InstanceMoveGateInput Gate((string Source, string Destination) approved) =>
        new InstanceMoveGateInput(default!, default!, default!, [], [], [], default!, default!, true, true, new ManualTimeProvider(DateTimeOffset.UnixEpoch)) { ApprovedAllowedKeys = approved };

    private static StateTarget Target(string from, string fromDirection, string state, string direction, int nPop = 0) =>
        new(state, direction, nPop, 6, Id, StateRecord.FormatPrev(from, fromDirection, from == KeyMoveStates.Off ? 0 : 1, 5, "old"), 1);

    private static StateRecord State(string? source, string? destination)
    {
        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        if (source is not null)
        {
            values[StateFields.AllowedKeysSource] = source;
        }

        if (destination is not null)
        {
            values[StateFields.AllowedKeysDestination] = destination;
        }

        return new StateRecord(KeyMoveStates.Copying, "fwd", 1, Id, true, 1, string.Empty, 1, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty, Values: values);
    }
}
