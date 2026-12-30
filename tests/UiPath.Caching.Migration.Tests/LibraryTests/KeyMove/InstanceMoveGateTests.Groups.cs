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

    // The mover never copied such a cache, so after Done the newer node would read it on the destination alone and the older one on the source.
    [Theory]
    [InlineData("a,b", true)]
    [InlineData("a,c", false)]
    public async Task A_close_refuses_while_a_node_registers_a_cache_the_move_did_not_copy(string caches, bool peerHasKeys)
    {
        var (closing, target) = CloseCase();
        var residue = new Dictionary<string, long> { ["a"] = 0 };
        if (peerHasKeys)
        {
            residue[PeerCache] = 7;
        }

        closing = WithSource(closing, Inventory(movable: residue.Values.Sum()) with { Residue = residue }) with { OtherGroups = [Peer], OtherCaches = new HashSet<string> { PeerCache } };
        var older = closing.Start.Fresh.Single();
        var newer = PlannerKit.Advert("newer", fl: 5, ca: caches, acks: closing.Start.State);

        (await InstanceMoveGates.BeforeCloseAsync(OnNodes(older), CloseOptions, target, Ct)).Failures.Should().BeEmpty();
        (await InstanceMoveGates.BeforeCloseAsync(OnNodes(older, newer), CloseOptions, target, Ct)).Failures
            .Should().Equal(new GateFailure("close.cache_set", "src:newer"), new GateFailure("close.cache_set", "dst:newer"));

        InstanceMoveGateInput OnNodes(params NodeAdvert[] nodes)
        {
            var start = closing.Start with { Advertised = nodes, Fresh = nodes };
            var view = new InstanceSideView(start.State, nodes, start.ViewStable);
            return closing with
            {
                Start = start,
                Source = closing.Source with { ReadView = (_, _) => Task.FromResult(view) },
                Destination = closing.Destination with { ReadView = (_, _) => Task.FromResult(view) },
            };
        }
    }

    [Theory]
    [InlineData("done_and_swept", false)]
    [InlineData("done_and_swept", true)]
    [InlineData("enabled_only", false)]
    public async Task A_start_or_a_copy_passes_on_a_destination_that_holds_the_keys_and_records_of_another_registered_group(string peer, bool copy)
    {
        var state = peer == "enabled_only" ? PlannerKit.State() : PlannerKit.State(KeyMoveStates.Done, swept: "id10");
        var destination = PeerDestination(peer == "enabled_only" ? 0 : 5);
        var (copying, target) = CopyCase();

        var failures = copy
            ? (await InstanceMoveGates.BeforeCopyAsync(BesidePeer(copying, destination, state), PlannerKit.Defaults, Ct, target)).Failures
            : await CheckAsync(BesidePeer(Ready(), destination, state));

        failures.Should().BeEmpty();
    }

    [Theory]
    [InlineData("own_key", "standard_keys:1")]
    [InlineData("unknown_control", "standard_keys:1")]
    [InlineData("transfer_record", "standard_keys:1")]
    [InlineData("checkpoint", "standard_keys:1")]
    [InlineData("lock", "standard_keys:1")]
    [InlineData("foreign_key", "standard_keys:1")]
    [InlineData("unregistered_cache", "standard_keys:1")]
    [InlineData("unregistered_slot_control", "standard_keys:1")]
    [InlineData("unregistered_control", "standard_keys:1")]
    [InlineData("key_with_no_owner", "unowned_standard_keys")]
    public async Task A_start_beside_a_finished_group_still_refuses_what_is_not_that_groups(string condition, string reason)
    {
        var finished = PeerDestination(5);
        InstanceInventory With(InstanceKeyClass kind) =>
            finished with { Classes = finished.Classes.Append(new(kind, finished.Classes.GetValueOrDefault(kind) + 1)).GroupBy(entry => entry.Key).ToDictionary(entry => entry.Key, entry => entry.Last().Value) };
        var destination = condition switch
        {
            "own_key" => finished with { Movable = 6, Residue = new Dictionary<string, long> { ["a"] = 1, [PeerCache] = 5 } },
            "unknown_control" => With(InstanceKeyClass.Control),
            "transfer_record" => finished with { TransferRecords = 1 },
            "checkpoint" => With(InstanceKeyClass.Control) with { CheckpointsByGroup = new Dictionary<string, long> { [Peer] = 1 } },
            "lock" => With(InstanceKeyClass.Lock),
            "foreign_key" => With(InstanceKeyClass.ForeignSource),
            "unregistered_cache" => finished with { Movable = 6, Residue = new Dictionary<string, long> { [PeerCache] = 5, ["c"] = 1 } },
            "unregistered_slot_control" => With(InstanceKeyClass.SlotControl) with { SlotControlsByGroup = new Dictionary<string, long> { [Peer] = 2, ["gone"] = 1 } },
            "unregistered_control" => With(InstanceKeyClass.Control) with { AdmissionControlsByGroup = new Dictionary<string, long> { [Peer] = 4, ["gone"] = 1 } },
            "key_with_no_owner" => finished with { Invalid = 1 },
            _ => throw new ArgumentOutOfRangeException(nameof(condition)),
        };

        var failures = await CheckAsync(BesidePeer(Ready(), destination, PlannerKit.State(KeyMoveStates.Done, swept: "id10")));

        failures.Should().Equal(new GateFailure("instance.destination_empty", reason));
    }

    [Theory]
    [InlineData(KeyMoveStates.Done)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task A_start_waits_for_another_group_whose_sweep_is_not_stored(string stage)
    {
        var failures = await CheckAsync(BesidePeer(Ready(), PeerDestination(5), PlannerKit.State(stage)));

        failures.Should().Equal(new GateFailure("instance.other_groups", Peer));
    }

    // The keys, the slot controls and the control records a group has on the destination.
    private static InstanceInventory PeerDestination(long keys) => Inventory(movable: keys, groups: [Peer]) with
    {
        Residue = new Dictionary<string, long> { [PeerCache] = keys },
        Classes = Classes((InstanceKeyClass.Data, keys), (InstanceKeyClass.SlotControl, 2), (InstanceKeyClass.Control, 4)),
        SlotControlsByGroup = new Dictionary<string, long> { [Peer] = 2 },
        AdmissionControlsByGroup = new Dictionary<string, long> { [Peer] = 4 },
    };

    private static InstanceMoveGateInput BesidePeer(InstanceMoveGateInput input, InstanceInventory destination, StateRecord peer)
    {
        var read = input.Destination.ReadState;
        return input with
        {
            OtherGroups = [Peer],
            OtherCaches = new HashSet<string> { PeerCache },
            Destination = input.Destination with
            {
                Inventory = (_, _, _) => Task.FromResult((destination, false)),
                ReadState = (group, cancellationToken) => group == Peer ? Task.FromResult<StateRecord?>(peer) : read(group, cancellationToken),
            },
        };
    }

    private static InstanceMoveGateInput Closing(InstanceInventory source)
    {
        var input = WithSource(Ready(), source);
        var copied = PlannerKit.State(KeyMoveStates.Copied, residue: new Dictionary<string, long> { ["a"] = 1 });
        return input with { Start = input.Start with { State = copied }, OtherGroups = [Peer], OtherCaches = new HashSet<string> { PeerCache } };
    }
}
