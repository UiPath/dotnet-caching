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
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_start_or_a_copy_passes_while_a_finished_group_keeps_its_receiving_streams_on_the_destination(bool copy)
    {
        var destination = PeerDestination(5) with { Streams = 3, ReceivingStreams = 1, StreamsByGroup = new Dictionary<string, long> { [Group] = 1, [Peer] = 2 } };
        var state = PlannerKit.State(KeyMoveStates.Done, swept: "id10");
        var (copying, target) = CopyCase();

        var failures = copy
            ? (await InstanceMoveGates.BeforeCopyAsync(BesidePeer(WithStreams(copying), destination, state), PlannerKit.Defaults, Ct, target)).Failures
            : await CheckAsync(BesidePeer(WithStreams(Ready()), destination, state));

        failures.Should().BeEmpty();
    }

    // A stream of no group, one that two groups use and one of a group that is not registered are all in no count of a registered group.
    [Theory]
    [InlineData("no_group")]
    [InlineData("unregistered_group")]
    public async Task A_start_beside_a_finished_group_still_refuses_a_stream_that_is_not_surely_that_groups(string owner)
    {
        var streams = new Dictionary<string, long> { [Peer] = 2 };
        if (owner == "unregistered_group")
        {
            streams["gone"] = 1;
        }

        var failures = await CheckAsync(BesidePeer(Ready(), PeerDestination(5) with { Streams = 3, StreamsByGroup = streams }, PlannerKit.State(KeyMoveStates.Done, swept: "id10")));

        failures.Should().Equal(new GateFailure("instance.destination_empty", "standard_keys:1"));
    }

    [Fact]
    public async Task A_group_with_no_set_and_no_stream_needs_no_drain_while_another_group_has_some_on_the_source()
    {
        var source = Inventory() with { Streams = 2, Sets = 3, StreamsByGroup = Counts(Peer, 2), SetsByGroup = Counts(Peer, 3) };
        var input = WithSource(WithoutStreamsAndScripts(Ready()), source) with { OtherGroups = [Peer] };

        InstanceCapabilityGates.NeedsStreams(input, source).Should().BeFalse();
        InstanceCapabilityGates.NeedsDrain(input, source).Should().BeFalse();
        (await CopyAsync(input)).Select(failure => failure.Reason).Should().NotContain(reason => reason.Contains("drain", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("stream_of_no_group", true)]
    [InlineData("own_stream", true)]
    [InlineData("stream_of_an_unregistered_group", true)]
    [InlineData("set_of_no_group", false)]
    [InlineData("own_set", false)]
    public void A_group_needs_a_drain_for_what_is_not_surely_another_groups(string condition, bool streams)
    {
        var both = Inventory() with { Streams = 2, Sets = 3, StreamsByGroup = Counts(Peer, 2), SetsByGroup = Counts(Peer, 3) };
        var source = condition switch
        {
            "stream_of_no_group" => both with { Streams = 3 },
            "own_stream" => both with { Streams = 3, StreamsByGroup = new Dictionary<string, long> { [Peer] = 2, [Group] = 1 } },
            "stream_of_an_unregistered_group" => both with { StreamsByGroup = Counts("gone", 2) },
            "set_of_no_group" => both with { Sets = 4 },
            "own_set" => both with { Sets = 4, SetsByGroup = new Dictionary<string, long> { [Peer] = 3, [Group] = 1 } },
            _ => throw new ArgumentOutOfRangeException(nameof(condition)),
        };
        var input = Ready() with { OtherGroups = [Peer] };

        InstanceCapabilityGates.NeedsDrain(input, source).Should().BeTrue();
        InstanceCapabilityGates.NeedsStreams(input, source).Should().Be(streams);
    }

    [Theory]
    [InlineData(1, null)]
    [InlineData(2, "invalid=1,")]
    public async Task A_start_passes_over_the_standard_sets_of_another_group_on_the_source_and_over_no_other_invalid_key(long invalid, string? reason)
    {
        var source = Inventory() with { Invalid = invalid, InvalidSetsByGroup = Counts(Peer, 1) };

        var failures = await CheckAsync(WithSource(Ready(), source) with { OtherGroups = [Peer] });

        failures.Select(failure => failure.Reason.Split("foreign")[0]).Should().Equal(reason is null ? [] : [reason]);
        (await CheckAsync(WithSource(Ready(), source))).Should().ContainSingle("a move of one group counts the key").Which.Gate.Should().Be("instance.source_inventory");
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(2, true)]
    public async Task A_close_passes_over_the_standard_sets_of_another_group_and_over_no_other_invalid_key(long invalid, bool refused)
    {
        var input = Closing(Inventory(movable: 1) with { Invalid = invalid, InvalidSetsByGroup = Counts(Peer, 1), Residue = Counts("a", 1) });

        (await InstanceMoveGates.CloseInventoryAsync(input, Ct)).Should().Equal(refused ? [new GateFailure(KeyMoveGateIds.CloseInventory, "unclassified_source_residue")] : []);
    }

    [Theory]
    [InlineData(KeyMoveStates.Done)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task A_start_waits_for_another_group_whose_sweep_is_not_stored(string stage)
    {
        var failures = await CheckAsync(BesidePeer(Ready(), PeerDestination(5), PlannerKit.State(stage)));

        failures.Should().Equal(new GateFailure("instance.other_groups", Peer));
    }

    [Theory]
    [InlineData("absent", Peer + ":no_state_record")]
    [InlineData("off", Peer + ":not_started")]
    [InlineData("copying", Peer)]
    [InlineData("unswept", Peer)]
    [InlineData("undurable", Peer)]
    [InlineData("swept", null)]
    public async Task A_group_waits_for_the_first_unfinished_group_registered_before_it(string condition, string? reason)
    {
        var peer = condition switch
        {
            "absent" => null,
            "off" => PlannerKit.State(),
            "copying" => PlannerKit.State(KeyMoveStates.Copying),
            "unswept" => PlannerKit.State(KeyMoveStates.Done),
            "undurable" => PlannerKit.State(KeyMoveStates.Done, durable: false, swept: "id10"),
            _ => PlannerKit.State(KeyMoveStates.Done, swept: "id10"),
        };
        var done = PlannerKit.State(KeyMoveStates.Done, swept: "id10");

        var failure = await InstanceMoveGates.EarlierGroupAsync(["first", Peer], group => Task.FromResult(group == Peer ? peer : done));

        failure.Should().Be(reason is null ? null : new GateFailure("instance.other_groups", reason));
    }

    [Fact]
    public async Task Every_group_still_moves_when_a_release_changes_the_order_after_the_first_one_is_done()
    {
        var states = new Dictionary<string, StateRecord?>
        {
            ["one"] = PlannerKit.State(KeyMoveStates.Done, swept: "id10"),
            ["two"] = PlannerKit.State(),
            ["three"] = PlannerKit.State(),
        };
        string[] order = ["three", "one", "two"];
        var moved = new List<string>();
        for (var round = 0; round < order.Length; round++)
        {
            // The last group asks first, so only the order can hold it back.
            foreach (var group in order.Reverse().Where(group => states[group] is { State: KeyMoveStates.Off }).ToArray())
            {
                if (await InstanceMoveGates.EarlierGroupAsync(order.TakeWhile(other => other != group), other => Task.FromResult(states[other])) is null)
                {
                    states[group] = PlannerKit.State(KeyMoveStates.Done, swept: "id10");
                    moved.Add(group);
                }
            }
        }

        moved.Should().Equal("three", "two");
    }

    private static Dictionary<string, long> Counts(string name, long count) => new() { [name] = count };

    private static InstanceMoveGateInput WithoutStreamsAndScripts(InstanceMoveGateInput input)
    {
        var caps = Caps(streams: false);
        caps = caps with { Masters = [.. caps.Masters.Select(master => master with { ScriptAtomic = false, Scripts = false })] };
        return input with { Source = input.Source with { Capabilities = caps } };
    }

    // The group's own cache has a stream topic, and every node says its receiving groups are ready.
    private static InstanceMoveGateInput WithStreams(InstanceMoveGateInput input)
    {
        var ready = InstanceMoveRegistrationEvidence.Tokens(input.Start.Group, input.Start.State.Identity, readsBoth: true, receivingGroupsReady: true);
        var nodes = input.Start.Advertised.Select(node => node with { Tokens = [.. node.Tokens, .. ready] }).ToArray();
        var view = new InstanceSideView(input.Start.State, nodes, input.Start.ViewStable);
        return input with
        {
            Caches = [.. input.Caches.Select(cache => cache with { Streams = true })],
            Start = input.Start with { Advertised = nodes, Fresh = nodes },
            Source = input.Source with { ReadView = (_, _) => Task.FromResult(view) },
            Destination = input.Destination with { ReadView = (_, _) => Task.FromResult(view) },
        };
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
