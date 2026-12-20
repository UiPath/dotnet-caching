using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    [Theory]
    [InlineData(null, 10L, true, true, "source_dataset_unavailable")]
    [InlineData(10L, null, true, true, "source_dataset_unavailable")]
    [InlineData(-1L, 10L, true, true, "source_dataset_unavailable")]
    [InlineData(10L, -1L, true, true, "source_dataset_unavailable")]
    [InlineData(0L, 10L, true, true, "source_average_bytes_unavailable")]
    [InlineData(10L, 0L, true, true, "source_average_bytes_unavailable")]
    [InlineData(0L, 0L, false, true, null)]
    [InlineData(10L, 10L, false, false, "dst:capacity_unavailable")]
    public void The_capacity_margin_refuses_missing_or_unusable_readings(long? bytes, long? keys, bool slotObserved, bool hasDestination, string? reason)
    {
        var endpoint = PlannerKit.UnlimitedPrimary.Endpoint;
        var source = new InstanceMemoryReading(RecordSide.Src, DateTimeOffset.UnixEpoch, new PrimaryMemory(endpoint, 0, 1000)) { DatasetBytes = bytes, DatasetKeys = keys };
        var destination = new InstanceMemoryReading(RecordSide.Dst, DateTimeOffset.UnixEpoch, new PrimaryMemory(endpoint, 0, 1000));
        var inventory = Inventory(slots: slotObserved ? new Dictionary<int, long> { [1] = 1 } : null);
        var failures = InstanceMoveCapacity.Check(new InstanceMoveGateSettings(CapacityReserveBytes: 10), [source], hasDestination ? [destination] : [], inventory, slotEnforced: true).ToArray();

        if (reason is null)
        {
            failures.Should().BeEmpty();
        }
        else
        {
            failures.Should().ContainSingle().Which.Reason.Should().Be(reason);
        }
    }

    [Theory]
    [InlineData(true, 40L, 0L, true)]
    [InlineData(true, 0L, 40L, false)]
    [InlineData(true, 0L, 0L, false)]
    [InlineData(false, 40L, 0L, false)]
    public void An_enforced_destination_with_movable_source_keys_needs_the_slot_distribution(bool slotEnforced, long movable, long other, bool refused)
    {
        var endpoint = PlannerKit.UnlimitedPrimary.Endpoint;
        var keys = movable + other;
        var source = new InstanceMemoryReading(RecordSide.Src, DateTimeOffset.UnixEpoch, new PrimaryMemory(endpoint, 0, 1000)) { DatasetBytes = keys * 10, DatasetKeys = keys };
        var destination = new InstanceMemoryReading(RecordSide.Dst, DateTimeOffset.UnixEpoch, new PrimaryMemory(endpoint, 0, 1000));

        var failures = InstanceMoveCapacity.Check(new InstanceMoveGateSettings(CapacityReserveBytes: 10), [source], [destination], Inventory(movable: movable), slotEnforced).ToArray();

        if (refused)
        {
            failures.Should().ContainSingle().Which.Reason.Should().Be("source_slot_distribution_unavailable");
        }
        else
        {
            failures.Should().BeEmpty();
        }
    }

    [Theory]
    [InlineData(0L, 30_000L, "per primary:source_bytes=100000")]
    [InlineData(100L, 30_000L, "per primary:source_bytes=125600")]
    [InlineData(100L, 200_000L, null)]
    public void A_source_of_library_keys_is_budgeted_at_its_whole_dataset_plus_a_record_for_each_retired_key(long retired, long destinationBytes, string? reason)
    {
        var endpoint = PlannerKit.UnlimitedPrimary.Endpoint;
        var source = new InstanceMemoryReading(RecordSide.Src, DateTimeOffset.UnixEpoch, new PrimaryMemory(endpoint, 0, 1_000_000)) { DatasetBytes = 100_000, DatasetKeys = 100 };
        var destination = new InstanceMemoryReading(RecordSide.Dst, DateTimeOffset.UnixEpoch, new PrimaryMemory(endpoint, 0, destinationBytes));
        var inventory = Inventory(movable: 100) with { Retired = retired };

        var failures = InstanceMoveCapacity.Check(new InstanceMoveGateSettings(CapacityReserveBytes: 0, CapacityGrowthFactor: 1m), [source], [destination], inventory, slotEnforced: false).ToArray();

        if (reason is null)
        {
            failures.Should().BeEmpty();
        }
        else
        {
            failures.Should().ContainSingle().Which.Reason.Should().Contain(reason, "retired keys earn no credit: a few large values could hide among many small cache keys");
        }
    }

    [Theory]
    [InlineData(800L, 1, null)]
    [InlineData(400L, 1, "per primary:source_bytes=500")]
    [InlineData(800L, 15, "hot_slot=1,keys=15,capacity=800")]
    public void The_combined_source_footprint_must_fit_on_each_destination_primary(long secondMaxBytes, int slotKeys, string? reason)
    {
        var first = new System.Net.DnsEndPoint("one", 1);
        var second = new System.Net.DnsEndPoint("two", 1);
        var source = new InstanceMemoryReading(RecordSide.Src, DateTimeOffset.UnixEpoch, new PrimaryMemory(first, 0, 1000)) { DatasetBytes = 250, DatasetKeys = 25 };
        var destination = new InstanceMemoryReading(RecordSide.Dst, DateTimeOffset.UnixEpoch, new PrimaryMemory(first, 0, 900));
        var failures = InstanceMoveCapacity.Check(
            new InstanceMoveGateSettings(CapacityReserveBytes: 10),
            [source, source with { Memory = source.Memory with { Endpoint = second } }],
            [destination, destination with { Memory = new PrimaryMemory(second, 0, secondMaxBytes) }],
            Inventory(slots: new Dictionary<int, long> { [1] = slotKeys }),
            slotEnforced: true).ToArray();

        if (reason is not null)
        {
            failures.Should().ContainSingle().Which.Reason.Should().Contain(reason);
        }
        else
        {
            failures.Should().BeEmpty();
        }
    }

    [Theory]
    [InlineData(0L, null, 1, "one:1:capacity_unavailable")]
    [InlineData(0L, 1000L, 1, null)]
    [InlineData(300L, 1000L, 1, null)]
    [InlineData(1000L, 300L, 1, "insufficient_capacity:per primary:source_bytes=250,available_bytes=300")]
    [InlineData(0L, 800L, 15, "hot_slot=1,keys=15,capacity=800")]
    public void The_configured_memory_is_the_limit_of_each_destination_primary_whatever_its_maxmemory(long maxBytes, long? capacityBytes, int slotKeys, string? reason)
    {
        var endpoint = new System.Net.DnsEndPoint("one", 1);
        var source = new InstanceMemoryReading(RecordSide.Src, DateTimeOffset.UnixEpoch, new PrimaryMemory(endpoint, 0, 1000)) { DatasetBytes = 250, DatasetKeys = 25 };
        var destination = new InstanceMemoryReading(RecordSide.Dst, DateTimeOffset.UnixEpoch, new PrimaryMemory(endpoint, 0, maxBytes));

        var failures = InstanceMoveCapacity.Check(
            new InstanceMoveGateSettings(CapacityReserveBytes: 0), [source], [destination], Inventory(slots: new Dictionary<int, long> { [1] = slotKeys }), slotEnforced: true, capacityBytes).ToArray();

        if (reason is null)
        {
            failures.Should().BeEmpty();
        }
        else
        {
            failures.Should().ContainSingle().Which.Reason.Should().Contain(reason);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_generation_change_after_inventory_refuses_on_each_side(bool destination)
    {
        var input = Ready();
        var failover = false;
        Task<ServerGeneration?> ReadGeneration(CancellationToken _) =>
            Task.FromResult<ServerGeneration?>(failover ? Generation with { ReplicationId = "new" } : Generation);
        var src = destination ? input.Source : input.Source with { ReadGeneration = ReadGeneration };
        var dst = destination ? input.Destination with { ReadGeneration = ReadGeneration } : input.Destination;
        dst = dst with
        {
            ReadPreflight = _ =>
            {
                failover = true;
                return Task.FromResult(Preflight(input.Time.GetUtcNow(), RecordSide.Dst));
            },
        };

        (await CheckAsync(input with { Source = src, Destination = dst })).Should().Contain(failure =>
            failure.Gate == "instance.generation" && failure.Reason == (destination ? "dst:generation_changed" : "src:generation_changed"));
    }

    [Fact]
    public async Task A_inventory_from_another_generation_cannot_authorize_start()
    {
        var input = WithDestination(Ready(), Inventory() with { Generation = Generation with { RunId = "other" } });
        (await CheckAsync(input)).Should().Contain(failure => failure.Reason == "dst:inventory_generation_mismatch");
    }

    [Theory]
    [InlineData("registration", "instance.old_library")]
    [InlineData("state", "start.node_list")]
    [InlineData("age", "start.node_list")]
    [InlineData("stability", "start.node_list")]
    public async Task The_post_inventory_fleet_view_controls_start(string change, string expected)
    {
        var input = Ready();
        var inventoryFinished = false;
        var original = input.Start.Advertised.Single();
        var source = input.Source with
        {
            Inventory = (_, _, _) =>
            {
                inventoryFinished = true;
                return Task.FromResult((Inventory(), false));
            },
            ReadView = (_, _) =>
            {
                inventoryFinished.Should().BeTrue();
                var advert = change == "registration" ? original with { Tokens = [.. original.Tokens.Where(token => token != "lo")] } : original;
                return Task.FromResult(new InstanceSideView(null, [advert], change == "stability" ? TimeSpan.Zero : input.Start.ViewStable));
            },
        };
        var destination = input.Destination with
        {
            ReadView = (_, _) =>
            {
                if (change == "age")
                {
                    ((ManualTimeProvider)input.Time).Advance(TimeSpan.FromSeconds(7));
                }

                return Task.FromResult(new InstanceSideView(change == "state" ? input.Start.State with { Id = "changed" } : input.Start.State, [original], input.Start.ViewStable));
            },
        };

        (await CheckAsync(input with { Source = source, Destination = destination })).Should().Contain(failure => failure.Gate == expected);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Registered_workloads_require_drain_support_and_readiness_with_an_empty_inventory(bool streams)
    {
        var input = Ready() with { Caches = [new InstanceMoveCacheRequirements("a", Sets: !streams, Streams: streams)] };
        var caps = Caps(streams: false);
        var destination = input.Destination with { Capabilities = caps with { Masters = [caps.Masters[0] with { Scripts = false }] } };
        var disabled = await CheckAsync(input with { Destination = destination });
        disabled.Should().Contain(failure => failure.Reason.Contains("drain_requires_scripts", StringComparison.Ordinal));
        if (streams)
        {
            disabled.Should().Contain(failure => failure.Reason.Contains("stream_drain_requires", StringComparison.Ordinal));
        }

        var copy = await CopyAsync(input);
        copy.Should().Contain(failure => failure.Gate == "instance.drain_readiness");
    }

    [Theory]
    [InlineData(false, "aof")]
    [InlineData(true, "aof")]
    [InlineData(false, "replicas")]
    [InlineData(true, "replicas")]
    [InlineData(false, "wait_generation")]
    [InlineData(true, "wait_generation")]
    public async Task Fresh_durability_evidence_is_required_independently_on_each_side(bool destination, string missing)
    {
        var input = Ready() with { Caches = [new InstanceMoveCacheRequirements("a", Durable: true, NoOrigin: true)] };
        var src = Durable(input.Source, RecordSide.Src, !destination);
        var dst = Durable(input.Destination, RecordSide.Dst, destination);
        (await CheckAsync(input with { Source = src, Destination = dst })).Should().Contain(failure =>
            failure.Gate == "instance.broadcast_durability" && failure.Reason == (destination ? "dst:wait_or_aof_unavailable" : "src:wait_or_aof_unavailable"));

        InstanceMoveGateSide Durable(InstanceMoveGateSide original, RecordSide side, bool breakSide)
        {
            var result = WithDurability(original with { Capabilities = Caps(wait: true, aof: true) }, side, aof: !breakSide || missing != "aof", replicas: breakSide && missing == "replicas" ? 0 : 1);
            return breakSide && missing == "wait_generation"
                ? result with { ReadWaitProof = _ => Task.FromResult<InstanceWaitProof?>(new InstanceWaitProof(side, Generation with { RunId = "old" }, input.Time.GetUtcNow(), [PlannerKit.UnlimitedPrimary.Endpoint])) }
                : result;
        }
    }

    [Fact]
    public async Task Producers_do_not_switch_after_destination_aof_is_disabled()
    {
        var input = Ready() with { Caches = [new InstanceMoveCacheRequirements("a", Durable: true)] };
        var src = WithDurability(input.Source, RecordSide.Src);
        var dst = WithDurability(input.Destination, RecordSide.Dst, aof: false);

        (await CopyAsync(input with { Source = src, Destination = dst })).Should().Contain(failure => failure.Reason == "dst:wait_or_aof_unavailable");
    }

    [Theory]
    [InlineData("source_missing", false)]
    [InlineData("destination_missing", false)]
    [InlineData("stale", false)]
    [InlineData("router_collision", false)]
    [InlineData("bypass", false)]
    [InlineData("ready", true)]
    public async Task Readiness_is_bound_to_the_move_and_to_its_reporting_side(string condition, bool allowed)
    {
        var input = Ready() with { Caches = [new InstanceMoveCacheRequirements("a", Streams: true)] };
        var state = input.Start.State;
        var sw = InstanceMoveRegistrationEvidence.ReadsBoth(Group, state);
        var sg = InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Group, state);
        var sourceTokens = condition switch
        {
            "source_missing" => [],
            "stale" => new[] { InstanceMoveRegistrationEvidence.ReadsBoth(Group, state with { Id = "previous" }) },
            "router_collision" => [$"sw={Group}:1"],
            "bypass" => [sw, NodeAdvert.Bypass],
            _ => [sw],
        };
        var destinationTokens = condition == "destination_missing" ? new[] { sw } : [sw, sg];
        var src = input.Source with { ReadView = (_, _) => View(sourceTokens) };
        var dst = input.Destination with { ReadView = (_, _) => View(destinationTokens) };

        sw.Should().NotBe($"sw={Group}:1");
        (await CopyAsync(input with { Source = src, Destination = dst })).Any(failure => failure.Gate == "instance.drain_readiness").Should().Be(!allowed);

        Task<InstanceSideView> View(string[] tokens) => Task.FromResult(new InstanceSideView(state, [new NodeAdvert("node", TimeSpan.Zero, tokens)], input.Start.ViewStable));
    }

    [Fact]
    public async Task Copy_and_close_pass_no_foreign_listing_budget()
    {
        var input = Ready() with { Settings = new InstanceMoveGateSettings(ForeignSourceKeyListingMaxBytes: 123) };
        var budgets = new List<long?>();
        var src = input.Source with
        {
            Inventory = (limit, _, _) =>
            {
                budgets.Add(limit);
                return Task.FromResult((Inventory(), false));
            },
        };
        var copied = PlannerKit.State(KeyMoveStates.Copied, residue: new Dictionary<string, long> { ["a"] = 0 });
        (await CopyAsync(input with { Source = src })).Should().BeEmpty();
        (await InstanceMoveGates.CloseInventoryAsync(input with { Source = src, Start = input.Start with { State = copied } }, Ct)).Should().BeEmpty();
        budgets.Should().HaveCount(2).And.OnlyContain(limit => limit == null);
    }

    [Fact]
    public async Task Peer_reads_are_pipelined_in_bounded_batches_and_absence_is_allowed()
    {
        var input = Ready();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var src = input.Source with { ReadState = ReadPeer };
        var dst = input.Destination with { ReadState = ReadPeer };
        var groups = Enumerable.Range(0, 70).Select(index => $"peer{index}").ToArray();
        var check = CheckAsync(input with { Source = src, Destination = dst, OtherGroups = groups });
        try
        {
            calls.Should().Be(64);
        }
        finally
        {
            release.TrySetResult();
        }

        (await check).Should().BeEmpty();
        calls.Should().Be(140);

        async Task<StateRecord?> ReadPeer(string _, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref calls);
            await release.Task.WaitAsync(cancellationToken);
            return null;
        }
    }

    [Theory]
    [InlineData("open|0123456789abcdef0123456789abcdef|inst|")]
    [InlineData("closed|0123456789abcdef0123456789abcdef|rt|9:S0")]
    public async Task Destination_requires_a_terminal_swept_prior_claim(string recorded)
    {
        var input = Ready();
        var field = recorded.StartsWith("open", StringComparison.Ordinal) ? "im:unrelated" : "rt:" + Group;
        var dst = input.Destination with { ReadClaim = _ => Claim((field, recorded)) };
        (await CheckAsync(input with { Destination = dst })).Should().Contain(failure => failure.Gate == "instance.prior_move");
    }

    [Fact]
    public async Task A_bypassing_registered_node_still_fails_the_old_library_gate()
    {
        var input = Ready();
        var advert = input.Start.Advertised.Single();
        var src = input.Source with { ReadView = (_, _) => Task.FromResult(new InstanceSideView(input.Start.State, [advert with { Tokens = [.. advert.Tokens, NodeAdvert.Bypass] }], input.Start.ViewStable)) };
        (await CheckAsync(input with { Source = src })).Should().Contain(failure => failure.Gate == "instance.old_library");
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("malformed")]
    public async Task Unreadable_evidence_gets_a_specific_reason_without_redis_data(string cause)
    {
        var input = Ready();
        var src = input.Source with { Inventory = (_, _, _) => throw (cause == "timeout" ? new TimeoutException("private") : new FormatException("private")) };
        (await CheckAsync(input with { Source = src })).Should().Contain(failure => failure.Reason == (cause == "timeout" ? "read_timeout" : "malformed_evidence"));
    }
}
