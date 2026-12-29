using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Some of its tests use the two servers, which the tests that crash one must not run beside.
[Collection("TwoServers")]
public sealed partial class InstanceMoveGateTests
{
    private const string Group = PlannerKit.Group;
    private const string Peer = "peer";
    private const string ClosedClaim = "closed|0123456789abcdef0123456789abcdef|rt|9:S5";
    private const string OpenFormat = "open|0123456789abcdef0123456789abcdef|fmt:old>new|";
    private const string Prefix = "{old}:";
    private static readonly ServerGeneration Generation = new("current", "replication");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // An isolated refusal for each active instance gate, in the same start or copy check as a healthy move.
    [Theory]
    [InlineData("prior_move")]
    [InlineData("format_move")]
    [InlineData("source_inventory")]
    [InlineData("old_library")]
    [InlineData("capabilities")]
    [InlineData("destination_empty")]
    [InlineData("capacity")]
    [InlineData("slot_independence")]
    [InlineData("key_spaces")]
    [InlineData("maintainer_pattern")]
    [InlineData("broadcast_durability")]
    [InlineData("other_groups")]
    public async Task Each_start_gate_can_refuse(string gate)
    {
        var input = Ready();
        input = gate switch
        {
            "prior_move" => input with { Source = input.Source with { ReadClaim = _ => Claim() } },
            "format_move" => input with { Destination = input.Destination with { ReadClaim = _ => Claim(("fm:" + Peer, OpenFormat)) } },
            "source_inventory" => WithSource(input, Inventory(foreignSourceKeys: ["464F524549474E"])),
            "old_library" => WithAdverts(input, InstanceMoveRegistrationEvidence.SlotIndependent),
            "capabilities" => input with { Destination = input.Destination with { PrimaryOnly = false } },
            "destination_empty" => WithDestination(input, Inventory(movable: 1)),
            "capacity" => WithSource(input, Inventory(slots: new Dictionary<int, long> { [1] = 201 })),
            "slot_independence" => WithAdverts(input, InstanceMoveRegistrationEvidence.OldLibraryRemoved),
            "key_spaces" => input with { KeySpacesValid = false },
            "maintainer_pattern" => input with { Maintainer = input.Maintainer with { DestinationPattern = Prefix + "*st:*" } },
            "broadcast_durability" => input with { Destination = input.Destination with { Capabilities = Caps(streams: false) } },
            "other_groups" => input with { Source = input.Source with { ReadState = (_, _) => Task.FromResult<StateRecord?>(PlannerKit.State(KeyMoveStates.Copying)), Inventory = (_, _, _) => Task.FromResult((Inventory(groups: [Peer]), false)) } },
            _ => throw new ArgumentOutOfRangeException(nameof(gate)),
        };

        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == "instance." + gate);
    }

    [Fact]
    public async Task Healthy_start_uses_no_receiving_stream_readiness_or_wait_proof() => (await CheckAsync(Ready())).Should().BeEmpty();

    [Theory]
    [InlineData("claim")]
    [InlineData("source")]
    [InlineData("destination")]
    [InlineData("peer")]
    [InlineData("destination_claim")]
    [InlineData("destination_peer")]
    public async Task A_failed_evidence_read_blocks_start(string read)
    {
        var input = Ready();
        input = read switch
        {
            "claim" => input with { Source = input.Source with { ReadClaim = _ => throw new RedisException("claim denied") } },
            "source" => input with { Source = input.Source with { Inventory = (_, _, _) => throw new RedisException("scan denied") } },
            "destination" => input with { Destination = input.Destination with { Inventory = (_, _, _) => throw new RedisException("scan denied") } },
            "peer" => input with { Source = input.Source with { ReadState = (_, _) => throw new FormatException("bad state"), Inventory = (_, _, _) => Task.FromResult((Inventory(groups: [Peer]), false)) } },
            "destination_claim" => input with { Destination = input.Destination with { ReadClaim = _ => throw new ArgumentException("bad reader") } },
            "destination_peer" => WithSource(input with { Destination = input.Destination with { ReadState = (_, _) => throw new InvalidOperationException("closed reader") } }, Inventory(groups: [Peer])),
            _ => throw new ArgumentOutOfRangeException(nameof(read)),
        };

        (await CheckAsync(input)).Should().Contain(failure => failure.Reason == "evidence_unreadable" || failure.Reason == "connection_unavailable" || failure.Reason == "malformed_evidence");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Foreign_source_keys_require_both_count_and_listing(bool countMatches, bool hashMatches)
    {
        var inventory = Inventory(foreignSourceKeys: ["FF", "FE"]);
        var settings = new InstanceMoveGateSettings(countMatches ? 2 : 1, hashMatches ? inventory.ForeignSourceKeyListingSha256 : Inventory(foreignSourceKeys: ["FF", "FD"]).ForeignSourceKeyListingSha256);

        var failures = await CheckAsync(WithSource(Ready(), inventory), settings);

        failures.Any(failure => failure.Gate == "instance.source_inventory").Should().Be(!(countMatches && hashMatches));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task A_source_inventory_without_a_collected_listing_never_matches_the_foreign_source_keys(int allowed)
    {
        var inventory = Inventory(foreignSourceKeys: allowed == 0 ? [] : ["FF"]) with { ForeignSourceKeysCollected = false };
        var settings = allowed == 0 ? new InstanceMoveGateSettings() : new InstanceMoveGateSettings(1, InstanceInventory.HashForeignSourceKeyListing(["FF"]));

        var failure = (await CheckAsync(WithSource(Ready(), inventory), settings)).Single(item => item.Gate == "instance.source_inventory");

        failure.Reason.Should().EndWith("listing=not_collected");
    }

    [Fact]
    public async Task Foreign_source_key_settings_cannot_excuse_repeated_old_format_observations()
    {
        var inventory = Inventory(foreignSourceKeys: ["FF"]) with { Invalid = 2 };
        var settings = new InstanceMoveGateSettings(1, inventory.ForeignSourceKeyListingSha256);
        (await CheckAsync(WithSource(Ready(), inventory), settings)).Should().Contain(f => f.Gate == "instance.source_inventory");
    }

    [Theory]
    [InlineData(15, true)]
    [InlineData(16, true)]
    [InlineData(17, false)]
    public async Task Hot_slot_uses_the_inventory_count_and_source_average_with_growth(long keys, bool allowed)
    {
        var input = WithSource(Ready(), Inventory(slots: new Dictionary<int, long> { [31] = keys }));
        (await CheckAsync(input)).Any(f => f.Gate == "instance.capacity").Should().Be(!allowed);
    }

    [Theory]
    [InlineData(489, true)]
    [InlineData(490, true)]
    [InlineData(491, false)]
    public async Task Destination_headroom_uses_current_usage_growth_and_reserve(long used, bool allowed)
    {
        var input = Ready();
        var memory = new PrimaryMemory(PlannerKit.UnlimitedPrimary.Endpoint, used, 1000);
        var destination = input.Destination with { ReadPreflight = _ => Task.FromResult(Preflight(input.Start.Now, RecordSide.Dst, memory)) };

        (await CheckAsync(input with { Destination = destination })).Any(f => f.Gate == "instance.capacity").Should().Be(!allowed);
    }

    [Theory]
    [InlineData(true, 1, 1, false)]
    [InlineData(true, 2, 2, false)]
    [InlineData(false, 1, 1, true)]
    [InlineData(false, 2, 1, false)]
    [InlineData(true, 0, 0, true)]
    public async Task Close_counts_source_residue_and_never_accepts_residue_for_no_origin(bool noOrigin, long count, long stored, bool allowed)
    {
        var input = WithSource(Ready(), Inventory(movable: count) with { Residue = new Dictionary<string, long> { ["a"] = count } });
        var state = PlannerKit.State(KeyMoveStates.Copied, residue: new Dictionary<string, long> { ["a"] = stored });
        input = input with { Start = input.Start with { State = state }, Caches = [new InstanceMoveCacheRequirements("a", NoOrigin: noOrigin)] };

        (await InstanceMoveGates.CloseInventoryAsync(input, TestContext.Current.CancellationToken)).Should().HaveCount(allowed ? 0 : 1);
    }

    [Theory]
    [InlineData(false, true, 1, "")]
    [InlineData(false, true, 2, "a")]
    [InlineData(true, true, 1, "noorigin_source_residue")]
    [InlineData(false, false, 1, "noorigin_source_residue")]
    public async Task Close_accepts_leftovers_of_a_cache_without_an_origin_only_when_it_need_not_keep_its_data(bool atMostOnce, bool acceptRefill, long count, string failure)
    {
        var input = WithSource(Ready(), Inventory(movable: count) with { Residue = new Dictionary<string, long> { ["a"] = count } });
        var state = PlannerKit.State(KeyMoveStates.Copied, residue: new Dictionary<string, long> { ["a"] = 1 });
        input = input with { Start = input.Start with { State = state }, Caches = [new InstanceMoveCacheRequirements("a", NoOrigin: true, AtMostOnce: atMostOnce, AcceptRefill: acceptRefill)] };

        var failures = await InstanceMoveGates.CloseInventoryAsync(input, Ct);

        failures.Select(f => f.Reason).Should().Equal(failure.Length == 0 ? [] : [failure]);
    }

    [Theory]
    [InlineData(true, false, false, false)]
    [InlineData(true, true, false, false)]
    [InlineData(true, false, true, false)]
    [InlineData(true, true, true, true)]
    [InlineData(false, false, false, true)]
    public async Task Durability_is_opt_in_and_requires_wait_and_aof_on_both_sides(bool durable, bool wait, bool aof, bool allowed)
    {
        var input = Ready();
        input = input with
        {
            Source = WithDurability(input.Source, RecordSide.Src, wait, aof),
            Destination = WithDurability(input.Destination, RecordSide.Dst, wait, aof),
            Caches = [new InstanceMoveCacheRequirements("a", Durable: durable)],
        };

        (await CheckAsync(input)).Any(f => f.Gate == "instance.broadcast_durability").Should().Be(!allowed);
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    public async Task Restricted_caches_fail_even_on_healthy_servers(bool noOrigin, bool atMostOnce, bool hardExpiry)
    {
        var input = Ready() with { Caches = [new InstanceMoveCacheRequirements("a", NoOrigin: noOrigin, AtMostOnce: atMostOnce, HardExpiry: hardExpiry)] };
        (await CheckAsync(input)).Should().Contain(f => f.Gate == "instance.broadcast_durability");
    }

    [Theory]
    [InlineData(false, false, false, false, "passes", false)]
    [InlineData(true, true, false, false, "passes", true)]
    [InlineData(true, false, false, false, "unsupported", false)]
    [InlineData(true, false, false, true, "proof", false)]
    [InlineData(false, true, true, false, "unsupported", false)]
    [InlineData(false, true, true, true, "proof", false)]
    public async Task Only_a_cache_that_must_keep_its_data_needs_a_confirmed_side_to_start(bool noOrigin, bool acceptRefill, bool atMostOnce, bool durable, string start, bool alerted)
    {
        // The registration marks an at-most-once cache as having no origin too.
        var cache = new InstanceMoveCacheRequirements("a", durable, noOrigin || atMostOnce, atMostOnce, AcceptRefill: acceptRefill);
        var input = Ready() with { Caches = [cache] };
        var proven = input with { Source = WithDurability(input.Source, RecordSide.Src), Destination = WithDurability(input.Destination, RecordSide.Dst) };

        var decision = await DecideAsync(start == "proof" ? proven : input);

        using var scope = new AssertionScope();
        decision.Failures.Select(failure => failure.Reason).Should().Equal(start == "unsupported" ? ["unsupported_cache:a"] : []);
        decision.RefillAccepted.Should().Equal(alerted ? ["a"] : []);
        if (start == "proof")
        {
            (await CheckAsync(input)).Should().Contain(failure => failure.Reason == "src:wait_or_aof_unavailable:a");
        }
    }

    [Fact]
    public async Task A_refused_start_tells_of_no_accepted_refill()
    {
        var input = Ready() with { Caches = [new InstanceMoveCacheRequirements("a", NoOrigin: true, AcceptRefill: true), new InstanceMoveCacheRequirements("b", NoOrigin: true)] };

        (await DecideAsync(input)).RefillAccepted.Should().BeEmpty();
    }

    [Fact]
    public async Task A_durable_start_on_an_unconfirmed_side_names_its_caches()
    {
        var input = Ready();
        input = input with
        {
            Source = WithDurability(input.Source, RecordSide.Src),
            Destination = WithDurability(input.Destination, RecordSide.Dst, wait: false),
            Caches = [new InstanceMoveCacheRequirements("orders", Durable: true), new InstanceMoveCacheRequirements("plain"), new InstanceMoveCacheRequirements("locks", Durable: true, AtMostOnce: true)],
        };

        (await CheckAsync(input)).Select(failure => failure.Reason).Should().Contain("dst:wait_or_aof_unavailable:orders,locks");
    }

    [Theory]
    [InlineData(false, true, false, 0)]
    [InlineData(true, true, false, 0)]
    [InlineData(true, false, false, 64)]
    [InlineData(true, false, true, 64)]
    public async Task The_start_waits_for_a_node_that_does_not_know_refill_moves(bool durable, bool acceptRefill, bool atMostOnce, int hashFields)
    {
        var input = WithoutRefillToken(Ready());
        input = input with
        {
            Source = WithDurability(input.Source, RecordSide.Src),
            Destination = WithDurability(input.Destination, RecordSide.Dst),
            Caches = [new InstanceMoveCacheRequirements("a", durable, NoOrigin: true, AtMostOnce: atMostOnce, MaxHashFields: hashFields, AcceptRefill: acceptRefill)],
        };

        (await CheckAsync(input)).Should().ContainSingle()
            .Which.Should().Be(new GateFailure(KeyMoveGateIds.InstanceFleet, "unsupported_cache_fleet:a"));
    }

    [Fact]
    public async Task The_start_waits_for_an_earlier_build_that_writes_a_durable_hash_without_a_replica()
    {
        var input = WithoutRefillToken(Ready());
        input = input with
        {
            Source = WithDurability(input.Source, RecordSide.Src),
            Destination = WithDurability(input.Destination, RecordSide.Dst),
            Caches = [new InstanceMoveCacheRequirements("a", Durable: true, MaxHashFields: 64)],
        };

        (await CheckAsync(input)).Should().ContainSingle()
            .Which.Should().Be(new GateFailure(KeyMoveGateIds.InstanceFleet, "unsupported_cache_fleet:a"));
    }

    [Theory]
    [InlineData(false, false, false, 0)]
    [InlineData(true, false, false, 0)]
    [InlineData(true, true, true, 0)]
    [InlineData(false, false, false, 64)]
    public async Task A_group_without_such_a_cache_does_not_need_the_token(bool noOrigin, bool acceptRefill, bool atMostOnce, int hashFields)
    {
        var input = WithoutRefillToken(Ready()) with { Caches = [new InstanceMoveCacheRequirements("a", NoOrigin: noOrigin, AtMostOnce: atMostOnce, MaxHashFields: hashFields, AcceptRefill: acceptRefill)] };

        (await CheckAsync(input)).Should().NotContain(failure => failure.Gate == KeyMoveGateIds.InstanceFleet);
    }

    [Fact]
    public async Task Pubsub_requires_explicit_selection_and_gap_invalidation()
    {
        var input = Ready();
        var destination = input.Destination with { Capabilities = Caps(streams: false) };
        input = input with { Destination = destination, Broadcast = new InstanceMoveBroadcast(InstanceBroadcast.Streams, InstanceBroadcast.PubSub, true, false) };

        (await CheckAsync(input)).Should().Contain(f => f.Gate == "instance.broadcast_durability");
        (await CheckAsync(input with { Broadcast = input.Broadcast with { ClearsOnGap = true } })).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true, false, true, false)]
    [InlineData(true, true, false, false)]
    [InlineData(true, true, true, true)]
    [InlineData(false, true, false, true)]
    [InlineData(false, false, true, false)]
    public async Task Copy_requires_the_set_readers_and_where_relevant_the_stream_groups(bool streams, bool sw, bool sg, bool allowed)
    {
        var input = WithSource(Ready(), Inventory() with { Sets = 1, Streams = streams ? 1 : 0 });
        var state = input.Start.State;
        var adverts = new[] { PlannerKit.Advert("node") with { Tokens = [sw ? InstanceMoveRegistrationEvidence.ReadsBoth(Group, state) : "", sg ? InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Group, state) : ""] } };
        input = input with { Start = input.Start with { Advertised = adverts, ViewStable = TimeSpan.FromDays(1) } };

        (await CopyAsync(input))
            .Any(f => f.Gate == "instance.drain_readiness").Should().Be(!allowed);
    }

    [Fact]
    public async Task Copy_rechecks_both_maintainer_patterns()
    {
        var input = Ready();
        input = input with { Maintainer = input.Maintainer with { SourcePattern = "no-match" } };
        (await CopyAsync(input))
            .Should().Contain(f => f.Gate == "instance.maintainer_pattern");
    }

    [Theory]
    [InlineData("plain_write")]
    [InlineData("stage")]
    [InlineData("durable")]
    [InlineData("npop")]
    [InlineData("auto_hold")]
    [InlineData("operator_hold")]
    [InlineData("ack")]
    public async Task Start_refuses_each_unsettled_off_condition(string condition)
    {
        var input = Ready();
        var state = input.Start.State;
        var changed = condition switch
        {
            "stage" => state with { State = KeyMoveStates.Preparing },
            "durable" => state with { Durable = false },
            "npop" => state with { NPop = 1 },
            "auto_hold" => state with { HoldAuto = "automatic" },
            "operator_hold" => state with { HoldOp = "operator" },
            _ => state,
        };
        var fleet = input.Start.Advertised.Select(advert => advert with
        {
            Tokens =
            [
                .. advert.Tokens.Where(token => !token.StartsWith(Group + "@", StringComparison.Ordinal)),
                condition == "ack" ? Group + "@0" : PlannerKit.Advert("ack", acks: changed).Tokens.Single(token => token.StartsWith(Group + "@", StringComparison.Ordinal)),
            ],
        }).ToArray();
        input = input with { PlainWritesDrained = condition != "plain_write", Start = input.Start with { State = changed, Fresh = fleet, Advertised = fleet } };

        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == "instance.off");
    }

    [Fact]
    public async Task Start_refuses_when_the_cache_requirements_do_not_cover_the_managed_cache_set()
    {
        var input = Ready() with { Caches = [new InstanceMoveCacheRequirements("different")] };

        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == "instance.key_spaces");
    }

    [Theory]
    [InlineData("cold_start")]
    [InlineData("off_undurable")]
    [InlineData("off_populated")]
    [InlineData("off_held")]
    [InlineData("off_operator_hold")]
    [InlineData("done_undurable")]
    [InlineData("done_unswept")]
    [InlineData("copying")]
    [InlineData("unknown")]
    public async Task Each_unfinished_peer_branch_refuses_even_when_the_claim_is_gone(string condition)
    {
        var state = condition switch
        {
            "cold_start" => PlannerKit.State(fields: (StateFields.ColdStart, "pending")),
            "off_undurable" => PlannerKit.State(durable: false),
            "off_populated" => PlannerKit.State(nPop: 1),
            "off_held" => PlannerKit.State(holdAuto: "automatic"),
            "off_operator_hold" => PlannerKit.State(holdOp: "operator"),
            "done_undurable" => PlannerKit.State(KeyMoveStates.Done, durable: false, swept: "id10"),
            "done_unswept" => PlannerKit.State(KeyMoveStates.Done),
            "copying" => PlannerKit.State(KeyMoveStates.Copying),
            _ => PlannerKit.State("unknown"),
        };
        var input = WithSource(Ready(), Inventory(groups: [Peer]));
        input = input with { Destination = input.Destination with { ReadState = (_, _) => Task.FromResult<StateRecord?>(state) } };

        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == "instance.other_groups");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Definitively_terminal_peer_states_pass(bool done)
    {
        var input = WithSource(Ready(), Inventory(groups: [Peer]));
        var terminal = done ? PlannerKit.State(KeyMoveStates.Done, swept: "id10") : PlannerKit.State();
        input = input with { Source = input.Source with { ReadState = (_, _) => Task.FromResult<StateRecord?>(terminal) } };

        (await CheckAsync(input)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_definitively_absent_peer_state_passes()
    {
        var input = Ready() with { OtherGroups = [Peer] };

        (await CheckAsync(input)).Should().BeEmpty();
    }

    [Theory]
    [InlineData("unreadable")]
    [InlineData("invalid")]
    [InlineData("unknown_requirements")]
    [InlineData("unknown_residue")]
    [InlineData("unknown_owner")]
    [InlineData("unattributed")]
    public async Task Each_unclassified_close_branch_refuses(string condition)
    {
        var state = condition == "unknown_residue" ? PlannerKit.State(KeyMoveStates.Copied) : PlannerKit.State(KeyMoveStates.Copied, residue: new Dictionary<string, long> { ["a"] = 0 });
        var input = Ready();
        input = input with { Start = input.Start with { State = state } };
        input = condition switch
        {
            "unreadable" => input with { Source = input.Source with { Inventory = (_, _, _) => throw new ObjectDisposedException("connection") } },
            "invalid" => WithSource(input, Inventory() with { Invalid = 1 }),
            "unknown_requirements" => input with { Caches = [new InstanceMoveCacheRequirements("different")] },
            "unknown_owner" => WithSource(input, Inventory(movable: 1) with { Residue = new Dictionary<string, long> { ["different"] = 1 } }),
            "unattributed" => WithSource(input, Inventory(movable: 1)),
            _ => input,
        };

        (await InstanceMoveGates.CloseInventoryAsync(input, TestContext.Current.CancellationToken))
            .Should().Contain(failure => failure.Gate == KeyMoveGateIds.CloseInventory);
    }

    [Theory]
    [InlineData("replica_unhealthy", true)]
    [InlineData("replicas_unknown", false)]
    [InlineData("cluster_layout_incomplete", false)]
    public async Task Each_instance_preflight_failure_blocks_start(string code, bool source)
    {
        var input = Ready();
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var failure = new PreflightFailure(code, "unavailable");
        input = side == RecordSide.Src
            ? input with { Source = input.Source with { ReadPreflight = _ => Task.FromResult(Preflight(input.Start.Now, side, failures: [failure])) } }
            : input with { Destination = input.Destination with { ReadPreflight = _ => Task.FromResult(Preflight(input.Start.Now, side, failures: [failure])) } };

        (await CheckAsync(input)).Should().Contain(gate => gate.Gate == KeyMoveGateIds.StartServerPreflight && gate.Reason.Contains(code, StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Memory_readings_must_be_fresh_and_labelled_for_the_correct_side(bool source, bool stale)
    {
        var input = Ready();
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var wrong = source ? RecordSide.Dst : RecordSide.Src;
        var now = input.Start.Now;
        var evidence = Preflight(now, side) with { Memory = [new InstanceMemoryReading(stale ? side : wrong, stale ? now - TimeSpan.FromMinutes(2) : now, PlannerKit.UnlimitedPrimary)] };
        input = source
            ? input with { Source = input.Source with { ReadPreflight = _ => Task.FromResult(evidence) } }
            : input with { Destination = input.Destination with { ReadPreflight = _ => Task.FromResult(evidence) } };

        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == KeyMoveGateIds.StartMemoryHeadroom);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_hot_slot_check_applies_where_destination_slots_are_enforced(bool clustered)
    {
        var input = WithSource(Ready(), Inventory(movable: 40, slots: new Dictionary<int, long> { [31] = 40 }));
        input = input with { Destination = input.Destination with { Capabilities = Caps() with { SlotEnforced = clustered } } };

        (await CheckAsync(input)).Any(failure => failure.Reason.StartsWith("hot_slot=", StringComparison.Ordinal)).Should().Be(clustered);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(0L)]
    public async Task Each_destination_primary_needs_a_positive_redis_maxmemory(long? maxBytes)
    {
        var input = Ready();
        var memory = PlannerKit.UnlimitedPrimary with { MaxBytes = maxBytes };
        var dst = input.Destination with { ReadPreflight = _ => Task.FromResult(Preflight(input.Start.Now, RecordSide.Dst, memory)) };

        (await CheckAsync(input with { Destination = dst })).Should().Contain(failure => failure.Reason.EndsWith(":capacity_unavailable", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Drain_capabilities_come_from_the_source_inventory(bool stream)
    {
        var input = WithSource(Ready(), Inventory() with { Sets = stream ? 0 : 1, Streams = stream ? 1 : 0 });
        var caps = Caps(streams: !stream);
        if (!stream)
        {
            caps = caps with { Masters = [caps.Masters[0] with { Scripts = false }] };
        }

        input = input with
        {
            Source = input.Source with { Capabilities = caps },
            Broadcast = new InstanceMoveBroadcast(InstanceBroadcast.PubSub, InstanceBroadcast.PubSub, true, true),
        };

        (await CheckAsync(input)).Should().Contain(failure => failure.Reason.Contains(stream ? "stream_drain_requires" : "drain_requires_scripts", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_set_inventory_needs_scripts_on_the_destination_too()
    {
        var input = WithSource(Ready(), Inventory() with { Sets = 1 });
        var caps = Caps();
        input = input with { Destination = input.Destination with { Capabilities = caps with { Masters = [caps.Masters[0] with { Scripts = false }] } } };

        (await CheckAsync(input)).Should().Contain(failure => failure.Reason.Contains("dst: drain_requires_scripts", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task A_source_that_holds_hashes_over_the_cap_is_refused_at_the_start_and_before_the_copy(long tooLarge)
    {
        // Hashes of a cache outside the group do not count, and hashes under the cap pass.
        var inventory = Inventory(movable: 3) with
        {
            HashKeys = new Dictionary<string, long> { ["a"] = 5, ["other"] = 5 },
            HashTooLarge = new Dictionary<string, long> { ["a"] = tooLarge, ["other"] = 7 },
        };
        var caches = new[] { new InstanceMoveCacheRequirements("a", MaxHashFields: 4096) };
        var start = WithSource(Ready() with { Caches = caches }, inventory);
        var (copy, target) = CopyCase();
        copy = WithSource(copy with { Caches = caches }, inventory);

        IReadOnlyList<GateFailure>[] decisions = [await CheckAsync(start), (await InstanceMoveGates.BeforeCopyAsync(copy, PlannerKit.Defaults, Ct, target)).Failures];

        foreach (var failures in decisions)
        {
            if (tooLarge == 0)
            {
                failures.Should().NotContain(failure => failure.Gate == KeyMoveGateIds.StartHashTooLarge);
            }
            else
            {
                failures.Should().ContainSingle(failure => failure.Gate == KeyMoveGateIds.StartHashTooLarge).Which.Reason.Should().Be("src:hash_too_large=2");
            }
        }
    }

    [Fact]
    public async Task A_hash_cache_passes_the_capability_gate_on_a_side_without_hash_field_expiry_but_needs_scripts_on_both_sides()
    {
        var input = Ready() with { Caches = [new InstanceMoveCacheRequirements("a", MaxHashFields: 4096)] };
        var caps = Caps();
        var old = caps with { Masters = [caps.Masters[0] with { Version = new Version(6, 2), HashFieldTtl = false }] };
        var plain = caps with { Masters = [caps.Masters[0] with { Scripts = false }] };

        var passing = await CheckAsync(input with { Source = input.Source with { Capabilities = old }, Destination = input.Destination with { Capabilities = old } });
        var refusing = await CheckAsync(input with { Destination = input.Destination with { Capabilities = plain } });

        passing.Should().NotContain(failure => failure.Reason.Contains("hash_field_expiry_unavailable", StringComparison.Ordinal) || failure.Reason.Contains("hash_scripts_unavailable", StringComparison.Ordinal));
        refusing.Should().Contain(failure => failure.Reason == "dst: hash_scripts_unavailable");
    }

    [Fact]
    public async Task An_instance_start_passes_with_a_set_cache_keyed_the_same_on_both_sides()
    {
        var input = Ready();
        var keyed = input.Start.Advertised.Select(a => a with { Tokens = [.. a.Tokens, NodeAdvert.NewSideSets(Group, ["q"])] }).ToArray();

        (await CheckAsync(input with { Start = input.Start with { Advertised = keyed, Fresh = keyed, Facts = new FakeGroupFacts { NewSideSets = ["q"] } } })).Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_drain_inventory_requires_fresh_copy_adverts(bool stale)
    {
        var input = WithSource(Ready(), Inventory() with { Sets = 1 });
        var start = input.Start;
        var fleet = stale ? new[] { start.Advertised[0] with { Age = TimeSpan.FromHours(1), Tokens = [InstanceMoveRegistrationEvidence.ReadsBoth(Group, start.State)] } } : [];

        var failures = await CopyAsync(input with { Start = start with { Advertised = fleet } });
        var gate = stale ? KeyMoveGateIds.StartNodeList : "instance.drain_readiness";
        failures.Should().Contain(failure => failure.Gate == gate);
    }

    [Fact]
    public async Task An_eligible_start_rechecks_a_reused_source_listing()
    {
        var reads = new List<bool>();
        var input = Ready();
        input = input with
        {
            Source = input.Source with
            {
                Inventory = (_, request, _) =>
                {
                    var refresh = request.Refresh;
                    reads.Add(refresh);
                    return Task.FromResult((refresh ? Inventory(foreignSourceKeys: ["FF"]) : Inventory(), !refresh));
                },
            },
        };

        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == "instance.source_inventory");
        reads.Should().Equal(false, true);
    }

    [Fact]
    public async Task A_blocked_cached_listing_is_reported_without_forcing_another_scan()
    {
        var reads = new List<bool>();
        var input = Ready();
        input = input with
        {
            Source = input.Source with
            {
                Inventory = (_, request, _) =>
                {
                    var refresh = request.Refresh;
                    reads.Add(refresh);
                    return Task.FromResult((Inventory(foreignSourceKeys: [.. Enumerable.Range(1, 100).Select(number => $"{number:X2}")]), true));
                },
            },
        };

        var failure = (await CheckAsync(input)).Single(item => item.Gate == "instance.source_inventory");
        failure.Reason.Should().MatchRegex("^invalid=0,foreign_source_keys=100,in_place=0/0,in_place_no_ttl=0,unclaimed=0/0,unclaimed_no_ttl=0,base=0,listing=[0-9A-F]{64}$");
        reads.Should().Equal(false);
    }

    [Theory]
    [InlineData("invalid")]
    [InlineData("records")]
    [InlineData("controls")]
    public async Task Destination_must_be_empty_of_invalid_keys_and_old_move_records(string kind)
    {
        var inventory = kind switch
        {
            "invalid" => Inventory() with { Invalid = 1 },
            "records" => Inventory() with { TransferRecords = 1 },
            _ => Inventory() with { Classes = new Dictionary<InstanceKeyClass, long> { [InstanceKeyClass.SlotControl] = 1 } },
        };
        (await CheckAsync(WithDestination(Ready(), inventory))).Should().Contain(failure => failure.Gate == "instance.destination_empty");
    }

    [Fact]
    public async Task An_unrelated_terminal_claim_does_not_replace_or_invalidate_the_configured_predecessor()
    {
        var input = Ready();
        input = input with { Source = input.Source with { ReadClaim = _ => Claim(("rt:" + Group, ClosedClaim), ("rt:" + Peer, ClosedClaim), ("rt:another", ClosedClaim.Replace("closed", "idle", StringComparison.Ordinal))) } };
        (await CheckAsync(input)).Should().BeEmpty();

        input = input with { PriorGroups = [Group, "another"] };
        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == "instance.prior_move");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Malformed_claims_fail_closed_on_either_instance(bool source)
    {
        var input = Ready();
        var malformed = (source ? input.Source : input.Destination) with { ReadClaim = _ => Claim(("rt:" + Group, "broken")) };
        input = source ? input with { Source = malformed } : input with { Destination = malformed };
        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == "instance.prior_move");
    }

    [Fact]
    public async Task A_live_source_format_claim_blocks_even_without_a_peer_state()
    {
        var input = Ready();
        input = input with { Source = input.Source with { ReadClaim = _ => Claim(("rt:" + Group, ClosedClaim), ("fm:" + Peer, OpenFormat)) } };

        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == "instance.format_move");
    }

    [Theory]
    [InlineData("lo", "instance.old_library")]
    [InlineData("im_slot_independent", "instance.slot_independence")]
    public async Task One_node_without_registration_evidence_blocks_the_entire_fleet(string token, string gate)
    {
        var input = Ready();
        var first = input.Start.Advertised[0];
        var second = first with { Node = "second", Tokens = [.. first.Tokens.Where(value => value != token)] };
        input = input with { Start = input.Start with { Fresh = [first, second], Advertised = [first, second] } };

        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == gate);
    }

    [Theory]
    [InlineData("*", null)]
    [InlineData("app:st:*", "{old}:*")]
    [InlineData("app:*:st:*", null)]
    public async Task A_maintainer_pattern_must_stay_inside_its_owned_stream_namespace(string destination, string? source)
    {
        var input = Ready();
        input = input with { Maintainer = input.Maintainer with { DestinationPattern = destination, SourcePattern = source } };

        (await CheckAsync(input)).Should().Contain(failure => failure.Gate == "instance.maintainer_pattern");
    }

    [Theory]
    [InlineData("app:", "app:st:*", "app:st:s", true)]
    [InlineData("{old}:", "app:st:*", "app:st:s", true)]
    [InlineData("app:st:", "app:st:*", "app:st:s", true)]
    [InlineData("app:st:router:", "app:st:router:app:st:*", "app:st:router:app:st:items", true)]
    [InlineData("{old}:", "{old}:app:st:*", "app:st:s", false)]
    [InlineData("app:", "app:app:st:*", "app:st:s", false)]
    public void A_source_prefix_may_overlap_the_stream_namespace_and_the_pattern_must_match_the_streams_own_key(string prefix, string destination, string streamKey, bool accepted)
    {
        var failure = new InstanceMaintainerPatterns(prefix, null, destination, "app:st:", streamKey).Check();

        if (accepted)
        {
            failure.Should().BeNull();
        }
        else
        {
            failure.Should().Be(new GateFailure("instance.maintainer_pattern", "destination_pattern"));
        }
    }

    [Theory]
    [InlineData(false, null, false)]
    [InlineData(true, null, true)]
    [InlineData(true, "allkeys-lru", false)]
    public async Task Eviction_attestation_only_covers_an_unknown_policy(bool attested, string? policy, bool allowed)
    {
        var input = Ready();
        var code = policy is null && !attested ? "eviction_policy_unknown" : "eviction_policy";
        var preflight = Preflight(input.Start.Now, RecordSide.Src, failures: allowed ? [] : [new PreflightFailure(code, "unavailable")]);
        input = input with { Source = input.Source with { ReadPreflight = _ => Task.FromResult(preflight) } };

        (await CheckAsync(input)).Any(failure => failure.Gate == KeyMoveGateIds.StartServerPreflight).Should().Be(!allowed);
    }

    [Fact]
    public void The_instance_advert_encoder_includes_only_achieved_readiness()
    {
        var evidence = new InstanceMoveRegistrationEvidence(true, false);
        string[] tokens = [.. evidence.Tokens(), .. InstanceMoveRegistrationEvidence.Tokens(Group, PlannerKit.State().Identity, readsBoth: true, receivingGroupsReady: false)];
        tokens.Should().Equal("lo", $"im_sw={Group}@10:id10");
    }

    [Theory]
    [InlineData(30, true)]
    [InlineData(29, false)]
    public async Task A_close_after_the_drain_scans_again_once_the_failing_cached_scan_is_thirty_seconds_old(int ageSeconds, bool scansAgain)
    {
        var reads = new List<bool>();
        var input = Ready();
        var beforeDrain = Inventory(movable: 3) with { Residue = new Dictionary<string, long> { ["a"] = 3 }, ScannedAt = input.Time.GetUtcNow().AddSeconds(-ageSeconds) };
        var source = input.Source with
        {
            Inventory = (_, request, _) =>
            {
                var refresh = request.Refresh;
                reads.Add(refresh);
                return Task.FromResult(refresh ? (Inventory(), false) : (beforeDrain, true));
            },
        };
        var state = PlannerKit.State(KeyMoveStates.Copied, residue: new Dictionary<string, long> { ["a"] = 0 });

        var failures = await InstanceMoveGates.CloseInventoryAsync(input with { Source = source, Start = input.Start with { State = state } }, Ct);

        if (scansAgain)
        {
            failures.Should().BeEmpty("the close decides on the fresh scan after the drain, not on the cached one from before it");
            reads.Should().Equal(false, true);
        }
        else
        {
            failures.Should().ContainSingle(failure => failure.Gate == KeyMoveGateIds.CloseInventory, "a failing scan younger than the reuse window stands");
            reads.Should().Equal(false);
        }
    }

    [Theory]
    [InlineData("destination")]
    [InlineData("copy")]
    [InlineData("close")]
    public async Task Cached_eligible_inventories_are_rechecked_before_each_transition(string stage)
    {
        var reads = new List<bool>();
        var input = Ready();
        var side = stage == "destination" ? input.Destination : input.Source;
        side = side with
        {
            Inventory = (_, request, _) =>
            {
                var refresh = request.Refresh;
                reads.Add(refresh);
                var changed = stage == "copy" ? Inventory() with { Sets = 1 } : Inventory() with { Invalid = 1 };
                return Task.FromResult((refresh ? changed : Inventory(), !refresh));
            },
        };

        IReadOnlyList<GateFailure> failures;
        switch (stage)
        {
            case "destination":
                failures = await CheckAsync(input with { Destination = side });
                failures.Should().Contain(failure => failure.Gate == "instance.destination_empty");
                break;
            case "copy":
                failures = await CopyAsync(input with { Source = side });
                failures.Should().Contain(failure => failure.Gate == "instance.drain_readiness");
                break;
            default:
                var state = PlannerKit.State(KeyMoveStates.Copied, residue: new Dictionary<string, long> { ["a"] = 0 });
                failures = await InstanceMoveGates.CloseInventoryAsync(input with { Source = side, Start = input.Start with { State = state } }, TestContext.Current.CancellationToken);
                failures.Should().Contain(failure => failure.Gate == KeyMoveGateIds.CloseInventory);
                break;
        }

        reads.Should().Equal(false, true);
    }

    [Fact]
    public async Task Memory_is_resampled_after_the_refresh_even_when_the_scan_takes_minutes()
    {
        var input = Ready();
        var time = (ManualTimeProvider)input.Time;
        var sequence = new List<string>();
        var source = input.Source with
        {
            Inventory = (_, request, _) =>
            {
                var refresh = request.Refresh;
                sequence.Add(refresh ? "refresh" : "cached");
                time.Advance(TimeSpan.FromMinutes(2));
                return Task.FromResult((Inventory(), !refresh));
            },
            ReadPreflight = _ =>
            {
                sequence.Add("source");
                return Task.FromResult(Preflight(time.GetUtcNow(), RecordSide.Src));
            },
        };
        var destination = input.Destination with
        {
            ReadPreflight = _ =>
            {
                sequence.Add("destination");
                return Task.FromResult(Preflight(time.GetUtcNow(), RecordSide.Dst));
            },
        };

        (await CheckAsync(input with { Source = source, Destination = destination })).Should().BeEmpty();
        sequence.Should().Equal("cached", "source", "destination", "refresh", "source", "destination");
    }

    [Fact]
    public async Task A_slow_destination_preflight_can_age_the_source_memory_past_the_limit()
    {
        var input = Ready();
        var time = (ManualTimeProvider)input.Time;
        var destination = input.Destination with
        {
            ReadPreflight = _ =>
            {
                time.Advance(TimeSpan.FromMinutes(2));
                return Task.FromResult(Preflight(time.GetUtcNow(), RecordSide.Dst));
            },
        };

        (await CheckAsync(input with { Destination = destination }))
            .Should().Contain(failure => failure.Gate == KeyMoveGateIds.StartMemoryHeadroom && failure.Reason.StartsWith("src:", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Differing_clocks_refuse_memory_evidence()
    {
        var input = Ready();
        var destination = input.Destination with { TimeProvider = new ManualTimeProvider(input.Time.GetUtcNow()) };

        (await CheckAsync(input with { Destination = destination })).Should().Contain(failure => failure.Reason == "inconsistent_time_provider");
    }

    [Fact]
    public async Task A_foreign_listing_budget_failure_retains_the_specific_gate_reason()
    {
        var input = Ready();
        var source = input.Source with { Inventory = (limit, _, _) => throw new InstanceForeignSourceKeyListingLimitException(limit!.Value) };

        (await CheckAsync(input with { Source = source }, new InstanceMoveGateSettings(ForeignSourceKeyListingMaxBytes: 123)))
            .Should().Contain(failure => failure.Gate == "instance.source_inventory" && failure.Reason == "foreign_source_key_listing_budget_exceeded:limit_bytes=123");
    }

    [Fact]
    public async Task A_start_with_an_allowed_key_a_cache_could_own_or_scan_is_refused_with_that_failure_alone()
    {
        var refusal = new GateFailure(KeyMoveGateIds.StartAllowedKey, "src:cache_pattern:l:sets:k1");

        (await CheckAsync(Ready() with { AllowedKeyRefusal = refusal })).Should().Equal(refusal);
        (await CheckAsync(Ready())).Should().NotContain(failure => failure.Gate == KeyMoveGateIds.StartAllowedKey);
    }

    internal static InstanceMoveGateInput Ready()
    {
        var start = PlannerKit.Input(PlannerKit.State(), [PlannerKit.Advert("node", acks: PlannerKit.State())]);
        var time = new ManualTimeProvider(start.Now);
        var source = new InstanceMoveGateSide(
            _ => Claim(("rt:" + Group, ClosedClaim)),
            (_, _) => Task.FromResult<StateRecord?>(null),
            (_, _, _) => Task.FromResult((Inventory(), false)),
            _ => Task.FromResult(Preflight(time.GetUtcNow(), RecordSide.Src)),
            Caps(),
            true,
            time)
        {
            ReadGeneration = _ => Task.FromResult<ServerGeneration?>(Generation),
            CapabilityGeneration = Generation,
            ReadStartWait = (_, _) => Task.FromResult<InstanceDurabilityReading?>(Reading(RecordSide.Src, time)),
        };
        var destination = source with
        {
            ReadClaim = _ => Claim(),
            ReadPreflight = _ => Task.FromResult(Preflight(time.GetUtcNow(), RecordSide.Dst)),
            ReadStartWait = (_, _) => Task.FromResult<InstanceDurabilityReading?>(Reading(RecordSide.Dst, time)),
        };
        var input = new InstanceMoveGateInput(
            start,
            source,
            destination,
            [Group],
            [],
            [new InstanceMoveCacheRequirements("a")],
            new InstanceMoveBroadcast(InstanceBroadcast.Streams, InstanceBroadcast.Streams, false, false),
            new InstanceMaintainerPatterns(Prefix, Prefix + "app:st:*", "app:st:*", "app:st:", "app:st:s"),
            true,
            true,
            time)
        {
            Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10),
            DestinationBarrierAllowsAdmin = true,
            DestinationClockRegressionBound = TimeSpan.Zero,
            AllowedRecords = FakeAllowedKeyRecords.Empty(Group),
        };
        return WithAdverts(input, InstanceMoveRegistrationEvidence.OldLibraryRemoved, InstanceMoveRegistrationEvidence.SlotIndependent);
    }

    private static Task<InstanceGateDecision> DecideAsync(InstanceMoveGateInput input) =>
        InstanceMoveGates.BeforeStartAsync(WithViews(input), new StageDriverOptions(), Ct);

    private static InstanceMoveGateInput WithoutRefillToken(InstanceMoveGateInput input)
    {
        var adverts = input.Start.Advertised.Select(PlannerKit.Earlier).ToArray();
        return input with { Start = input.Start with { Fresh = adverts, Advertised = adverts } };
    }

    private static async Task<IReadOnlyList<GateFailure>> CheckAsync(InstanceMoveGateInput input, InstanceMoveGateSettings? settings = null) =>
        (await InstanceMoveGates.BeforeStartAsync(WithViews(input) with { Settings = settings is null ? input.Settings : settings with { CapacityReserveBytes = input.Settings.CapacityReserveBytes } }, new StageDriverOptions(), Ct)).Failures;

    private static async Task<IReadOnlyList<GateFailure>> CopyAsync(InstanceMoveGateInput input) =>
        (await InstanceMoveGates.BeforeCopyAsync(WithViews(input), PlannerKit.Defaults, Ct)).Failures;

    private static InstanceMoveGateInput WithViews(InstanceMoveGateInput input)
    {
        Func<string, CancellationToken, Task<InstanceSideView>> read = (_, _) => Task.FromResult(new InstanceSideView(input.Start.State, input.Start.Advertised, input.Start.ViewStable));
        return input with
        {
            Source = input.Source with { ReadView = input.Source.ReadView ?? read },
            Destination = input.Destination with { ReadView = input.Destination.ReadView ?? read },
            ReadPlainWritesDrained = input.ReadPlainWritesDrained ?? (_ => Task.FromResult(input.PlainWritesDrained)),
        };
    }

    private static InstanceMoveGateSide WithDurability(InstanceMoveGateSide side, RecordSide role, bool wait = true, bool? aof = true, int replicas = 1) => side with
    {
        ReadPreflight = _ => Task.FromResult(new InstanceMovePreflight([], [new InstanceMemoryReading(role, side.TimeProvider.GetUtcNow(), new PrimaryMemory(PlannerKit.UnlimitedPrimary.Endpoint, 0, 1000), replicas, aof) { DatasetBytes = 400, DatasetKeys = 40 }])),
        ReadWaitProof = wait ? _ => Task.FromResult<InstanceWaitProof?>(Proof(role, side.TimeProvider)) : null,
        ReadStartWait = (_, _) => Task.FromResult<InstanceDurabilityReading?>(Reading(role, side.TimeProvider) with { Proof = wait ? Proof(role, side.TimeProvider) : null }),
    };

    private static InstanceWaitProof Proof(RecordSide role, TimeProvider time) => new(role, Generation, time.GetUtcNow(), [PlannerKit.UnlimitedPrimary.Endpoint]);

    private static InstanceMoveGateInput WithSource(InstanceMoveGateInput input, InstanceInventory inventory) =>
        input with { Source = input.Source with { Inventory = (_, _, _) => Task.FromResult((inventory, false)) } };

    private static InstanceMoveGateInput WithDestination(InstanceMoveGateInput input, InstanceInventory inventory) =>
        input with { Destination = input.Destination with { Inventory = (_, _, _) => Task.FromResult((inventory, false)) } };

    private static InstanceMoveGateInput WithAdverts(InstanceMoveGateInput input, params string[] registration)
    {
        var adverts = input.Start.Advertised.Select(advert => advert with
        {
            Tokens = [.. advert.Tokens.Where(token => token is not (InstanceMoveRegistrationEvidence.OldLibraryRemoved or InstanceMoveRegistrationEvidence.SlotIndependent)), .. registration],
        }).ToArray();
        return input with { Start = input.Start with { Fresh = adverts, Advertised = adverts } };
    }

    private static InstanceInventory Inventory(long movable = 0, IReadOnlyList<string>? foreignSourceKeys = null, IReadOnlyDictionary<int, long>? slots = null, IReadOnlyList<string>? groups = null) =>
        new(movable, 0, foreignSourceKeys ?? [], slots ?? new Dictionary<int, long>(), groups ?? []) { Generation = Generation, ForeignSourceKeysCollected = true };

    private static InstanceMovePreflight Preflight(DateTimeOffset now, RecordSide side, PrimaryMemory? memory = null, IReadOnlyList<PreflightFailure>? failures = null) =>
        new(failures ?? [], [new InstanceMemoryReading(side, now, memory ?? new PrimaryMemory(PlannerKit.UnlimitedPrimary.Endpoint, 0, 1000)) { DatasetBytes = 400, DatasetKeys = 40 }]);

    private static SideCapabilities Caps(bool streams = true, bool wait = false, bool aof = false)
    {
        var master = new MasterCapabilities(PlannerKit.UnlimitedPrimary.Endpoint, new Version(7, 4), true, true, true, wait, 0, "noeviction")
        {
            ScriptAtomic = true, PExpireTime = true, HashScan = true, HashFieldTtl = true, Streams = streams, AppendOnlyPersistence = aof,
        };
        return new SideCapabilities([master], ScanMode.PerShard, true, [], [])
        {
            TypedScan = true,
            PubSub = true,
        };
    }

    private static Task<ClaimRecord> Claim(params (string Field, string Value)[] entries) =>
        Task.FromResult(ClaimRecord.From([.. entries.Select(e => KeyValuePair.Create(e.Field, e.Value))]));
}
