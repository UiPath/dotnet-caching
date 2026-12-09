using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Broadcast;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The gate facts the host derives from the router: the bound as configured, the broadcast kind of each side, and the maintainer patterns of every stream key.
public sealed class InstanceHostGatesTests
{
    private const string Group = "g1";
    private static readonly (string Source, string Destination) Prefixes = ("{s}:", "d:");

    [Fact]
    public void The_host_passes_the_bound_as_configured_and_an_unknown_topic_as_an_unknown_broadcast()
    {
        var parts = Parts(Options(bound: null));

        parts.ClockRegressionBound.Should().BeNull("an absent bound refuses every approval");
        parts.Broadcast.Should().Be(new InstanceMoveBroadcast(InstanceBroadcast.Unknown, InstanceBroadcast.Unknown, true, false));
        parts.Settings.CapacityGrowthFactor.Should().Be(3);
    }

    [Theory]
    [InlineData(null, true)]
    [InlineData("d:st:*", true)]
    [InlineData("st:*", false)]
    [InlineData("d:st:a", false)]
    [InlineData("d:other:*", false)]
    public void Every_stream_key_of_the_group_must_match_the_destination_pattern_without_its_prefix(string? written, bool matches)
    {
        var maintainer = InstanceMoveHost.MaintainerOf(Options(TimeSpan.Zero) with { DestinationStreamPattern = written }, Streams(), Prefixes);

        (maintainer(Group).Check() is null).Should().Be(matches);
    }

    private static InstanceGateParts Parts(InstanceHostOptions options) => InstanceMoveHost.GatesOf(
        options,
        new InstanceHostGates(null!, "nodes", new InstanceMoveGateSettings(CapacityGrowthFactor: 3), true, Streams()),
        null!,
        Prefixes,
        (null!, null!),
        new CapabilitySnapshot(null, null!, null!),
        _ => throw new InvalidOperationException("no probe in this row"));

    private static InstanceStreams Streams() => new(
        new Dictionary<string, InstanceStreams.Streams>(StringComparer.Ordinal) { [Group] = new(["st:a", "st:b"], ["st:a@", "st:b@"], ["a", "b"]) },
        "st:");

    private static InstanceHostOptions Options(TimeSpan? bound) => new(
        new InstanceMoveOptions(Group, [Group], null!, new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0))) { ClockRegressionBound = bound },
        null!,
        RedisReadFrom.Master,
        "app",
        new UnknownTopics(),
        new UnknownTopics(),
        NullLogger.Instance);
}
