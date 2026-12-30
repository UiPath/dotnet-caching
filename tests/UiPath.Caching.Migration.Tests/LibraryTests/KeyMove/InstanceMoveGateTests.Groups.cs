using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>What another registered group has on a server while this one moves.</summary>
public sealed partial class InstanceMoveGateTests
{
    private const string PeerCache = "b";

    [Fact]
    public async Task A_close_passes_while_a_cache_of_another_registered_group_still_has_keys_on_the_source()
    {
        var input = Closing(Inventory(movable: 8) with { Residue = new Dictionary<string, long> { ["a"] = 1, [PeerCache] = 7 } });

        (await InstanceMoveGates.CloseInventoryAsync(input, Ct)).Should().BeEmpty();
    }

    [Theory]
    [InlineData("shared_key", "unclassified_source_residue")]
    [InlineData("unattributed_key", "unclassified_source_residue")]
    [InlineData("unregistered_cache", "unclassified_source_residue")]
    [InlineData("own_cache_that_must_keep_its_data", "noorigin_source_residue")]
    [InlineData("own_cache_that_grew", "a")]
    public async Task A_close_beside_another_group_still_refuses_what_is_not_that_groups(string condition, string reason)
    {
        var both = Inventory(movable: 8) with { Residue = new Dictionary<string, long> { ["a"] = 1, [PeerCache] = 7 } };
        var input = condition switch
        {
            "shared_key" => Closing(both with { Invalid = 1 }),
            "unattributed_key" => Closing(both with { Movable = 9 }),
            "unregistered_cache" => Closing(both with { Movable = 9, Residue = new Dictionary<string, long> { ["a"] = 1, [PeerCache] = 7, ["c"] = 1 } }),
            "own_cache_that_must_keep_its_data" => Closing(both) with { Caches = [new InstanceMoveCacheRequirements("a", NoOrigin: true)] },
            "own_cache_that_grew" => Closing(both with { Movable = 9, Residue = new Dictionary<string, long> { ["a"] = 2, [PeerCache] = 7 } }),
            _ => throw new ArgumentOutOfRangeException(nameof(condition)),
        };

        (await InstanceMoveGates.CloseInventoryAsync(input, Ct)).Should().Equal(new GateFailure(KeyMoveGateIds.CloseInventory, reason));
    }

    private static InstanceMoveGateInput Closing(InstanceInventory source)
    {
        var input = WithSource(Ready(), source);
        var copied = PlannerKit.State(KeyMoveStates.Copied, residue: new Dictionary<string, long> { ["a"] = 1 });
        return input with { Start = input.Start with { State = copied }, OtherGroups = [Peer], OtherCaches = new HashSet<string> { PeerCache } };
    }
}
