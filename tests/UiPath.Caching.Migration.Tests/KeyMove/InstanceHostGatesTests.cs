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
    [InlineData(false)]
    [InlineData(true)]
    public void The_host_passes_whether_the_destination_clears_on_a_gap(bool clears)
    {
        var parts = Parts(Options(TimeSpan.Zero) with { DestinationClearsOnGap = clears });

        parts.Broadcast.ClearsOnGap.Should().Be(clears);
    }

    [Theory]
    [InlineData("no_layered_caches", false)]
    [InlineData("defaults", true)]
    [InlineData("memory_only_caches_too", false)]
    [InlineData("no_clear_on_reconnect", false)]
    [InlineData("no_monitor", false)]
    [InlineData("no_library_monitor", false)]
    [InlineData("monitor_on_the_caches_only", true)]
    public void A_destination_clears_on_a_gap_only_when_its_layered_caches_clear_on_a_monitored_reconnect(string setup, bool clears)
    {
        var (layered, memoryOnly, options, cache) = setup switch
        {
            "no_layered_caches" => (false, false, new InMemoryRedisCacheOptions(), new CacheOptions()),
            "defaults" => (true, false, new InMemoryRedisCacheOptions(), new CacheOptions()),
            "memory_only_caches_too" => (true, true, new InMemoryRedisCacheOptions(), new CacheOptions()),
            "no_clear_on_reconnect" => (true, false, new InMemoryRedisCacheOptions { ClearLocalOnReconnect = false }, new CacheOptions()),
            "no_monitor" => (true, false, new InMemoryRedisCacheOptions { ConnectionMonitorEnabled = false }, new CacheOptions()),
            "no_library_monitor" => (true, false, new InMemoryRedisCacheOptions(), new CacheOptions { ConnectionMonitorEnabled = false }),
            _ => (true, false, new InMemoryRedisCacheOptions { ConnectionMonitorEnabled = true }, new CacheOptions { ConnectionMonitorEnabled = false }),
        };

        InstanceMoveHost.ClearsOnGap(layered, memoryOnly, options, cache).Should().Be(clears);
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

    [Theory]
    [InlineData(null)]
    [InlineData("d:other:*")]
    public void With_broadcast_off_a_group_holds_no_stream_so_its_maintainer_pattern_is_not_checked(string? written)
    {
        var streams = InstanceStreams.Of([Group], new Dictionary<string, RoutedEntry>(StringComparer.Ordinal), new CacheOptions { KeyNamespace = "app", BroadcastEnabled = false });
        streams.KeysOf(Group).Should().BeEmpty();

        var maintainer = InstanceMoveHost.MaintainerOf(Options(TimeSpan.Zero) with { DestinationStreamPattern = written }, streams, Prefixes);

        maintainer(Group).Check().Should().BeNull();
    }

    [Fact]
    public void With_broadcast_on_a_source_maintainer_outside_the_group_streams_is_still_refused()
    {
        var options = Options(TimeSpan.Zero);
        options = options with { Move = options.Move with { SourceMaintainerSearchPattern = "s:other:*" } };

        var maintainer = InstanceMoveHost.MaintainerOf(options, Streams(), Prefixes);

        maintainer(Group).Check().Should().Be(new GateFailure("instance.maintainer_pattern", "source_pattern"));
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
        new InstanceMoveSpec([Group], null!, new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0))) { ClockRegressionBound = bound },
        null!,
        RedisReadFrom.Master,
        "app",
        new UnknownTopics(),
        new UnknownTopics(),
        NullLogger.Instance);
}
