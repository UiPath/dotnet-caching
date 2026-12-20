using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    [Fact]
    public async Task Library_caches_with_apart_prefixes_raise_no_prefix_refusal()
    {
        var input = Ready() with { LibraryKeyspaces = [("a", Keyspace("org-unit")), ("b", Keyspace("role"))] };

        (await CheckAsync(input)).Should().NotContain(failure => failure.Gate.StartsWith("start.library_prefix", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("org", "org")]
    [InlineData("org", "org:unit")]
    [InlineData("org:unit", "org")]
    public async Task Two_library_caches_with_overlapping_prefixes_refuse_the_start(string first, string second)
    {
        var input = Ready() with { LibraryKeyspaces = [("b", Keyspace(first)), ("a", Keyspace(second)), ("c", Keyspace("role"))] };

        var failures = await CheckAsync(input);

        failures.Should().ContainSingle().Which.Should().Match<GateFailure>(failure => failure.Gate == "start.library_prefix_overlap" && failure.Reason == "caches=a,b");
    }

    [Fact]
    public async Task Overlapping_library_caches_of_other_groups_refuse_the_start_of_a_group_that_holds_neither()
    {
        // The group being started holds only the cache "a"; the overlapping pair belongs to other groups of the move.
        var input = Ready() with { Caches = [new("a")], LibraryKeyspaces = [("x", Keyspace("org")), ("y", Keyspace("org:unit"))] };

        var failures = await CheckAsync(input);

        failures.Should().ContainSingle().Which.Should().Match<GateFailure>(failure => failure.Gate == "start.library_prefix_overlap" && failure.Reason == "caches=x,y");
    }

    [Fact]
    public void The_library_caches_of_every_group_are_gathered_for_the_overlap_check()
    {
        var one = LibraryCache("x", "g1", "org");
        var other = LibraryCache("y", "g2", "org:unit");
        var routed = new KeyMoveCache("r", "g1", false, false, false, null, "p:*", key => key, key => key, "p:*", key => key, key => key);

        var gathered = InstanceGateInputs.LibraryKeyspacesOf([one, other, routed]);

        gathered.Select(entry => entry.Cache).Should().Equal("x", "y");
    }

    // The factory cache writes the destination at any time, so the keys it owns exactly are no residue; a key that only matches a library scan is invalid and still counts.
    [Fact]
    public void The_destination_keys_a_library_cache_owns_are_not_counted_as_residue_and_an_invalid_one_still_is()
    {
        var live = Inventory(movable: 3) with { Residue = new Dictionary<string, long> { ["units"] = 2, ["items"] = 1 } };
        var stray = Inventory(movable: 2) with { Residue = new Dictionary<string, long> { ["units"] = 2 } };
        var invalid = new InstanceInventory(2, 1, [], new Dictionary<int, long>(), []) { Residue = new Dictionary<string, long> { ["units"] = 2 } };

        InstanceMoveGates.DestinationNotEmpty(live, "g1", allowStreams: true).Should().NotBeNull();
        InstanceMoveGates.DestinationNotEmpty(live, "g1", allowStreams: true, ["units"]).Should().NotBeNull("the routed cache's key still counts");
        InstanceMoveGates.DestinationNotEmpty(stray, "g1", allowStreams: true, ["units"]).Should().BeNull();
        InstanceMoveGates.DestinationNotEmpty(invalid, "g1", allowStreams: true, ["units"]).Should().NotBeNull("a key that fails exact ownership is invalid");
    }
    private static KeyMoveCache LibraryCache(string name, string group, string prefix)
    {
        var keyspace = Keyspace(prefix);
        return new KeyMoveCache(name, group, false, false, false, null, keyspace.Patterns[0], key => key, key => key, keyspace.Patterns[0], key => key, key => key, keyspace.Owns, keyspace.Owns) { Library = keyspace };
    }

    private static LibraryKeyspace Keyspace(string prefix) =>
        LibraryKeyspace.Of(LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy(prefix)), Redis());

    private static IRedisKeyStrategy Redis() =>
        RedisKeyStrategies.Resolve(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "app" }, typeof(RedisCache));
}
