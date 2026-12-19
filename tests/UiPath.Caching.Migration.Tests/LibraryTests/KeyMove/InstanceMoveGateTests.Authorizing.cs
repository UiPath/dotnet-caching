using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    private const string OwnToken = "0123456789abcdef0123456789abcdef";

    private static readonly StageDriverOptions CloseOptions = PlannerKit.Defaults with { CloseDelay = TimeSpan.Zero, CloseConfirm = TimeSpan.Zero };

    [Fact]
    public async Task The_authorizing_fixtures_are_approved_when_nothing_is_wrong()
    {
        var (copy, copyTarget) = CopyCase();
        var (close, closeTarget) = CloseCase();

        (await InstanceMoveGates.BeforeCopyAsync(copy, PlannerKit.Defaults, Ct, copyTarget)).Failures.Should().BeEmpty();
        (await InstanceMoveGates.BeforeCloseAsync(close, CloseOptions, closeTarget, Ct)).Failures.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true, true, true)]
    [InlineData(true, true, false)]
    [InlineData(true, false, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, true)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, false, false)]
    public async Task Copy_and_close_need_this_moves_claim_open_on_both_instances(bool copy, bool onSource, bool onDestination)
    {
        var (input, target) = copy ? CopyCase() : CloseCase();
        input = WithOwnClaims(input, onSource, onDestination);

        var decision = await DecideAsync(copy, input, target);

        var both = onSource && onDestination;
        (decision.Approval is not null).Should().Be(both);
        decision.Failures.Any(failure => failure.Gate == "instance.prior_move").Should().Be(!both);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_pending_claim_cannot_authorize_copy_or_close(bool copy, bool destination)
    {
        var (input, target) = copy ? CopyCase() : CloseCase();
        var pending = $"pend|{OwnToken}|inst|";
        input = destination
            ? input with { Destination = input.Destination with { ReadClaim = _ => Claim(("imd:" + Group, pending)) } }
            : input with { Source = input.Source with { ReadClaim = _ => Claim(("rt:" + Group, ClosedClaim), ("im:" + Group, pending)) } };

        var decision = await DecideAsync(copy, input, target);

        decision.Approval.Should().BeNull();
        decision.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.prior_move", "own_claim_missing"));
    }

    [Theory]
    [InlineData("fresh", true)]
    [InlineData("edge_of_freshness", true)]
    [InlineData("expired", false)]
    [InlineData("future", false)]
    [InlineData("previous_source_primary", false)]
    [InlineData("previous_destination_primary", false)]
    public async Task A_canary_pass_authorizes_close_only_for_the_current_generations_and_while_fresh(string kind, bool allowed)
    {
        var (input, target) = CloseCase();
        var now = input.Time.GetUtcNow();
        var copied = input.Start.State;
        var evidence = kind switch
        {
            "expired" => Canary(copied, now - CloseOptions.AdvertFresh - TimeSpan.FromTicks(1), input.Time),
            "edge_of_freshness" => Canary(copied, now - CloseOptions.AdvertFresh + TimeSpan.FromSeconds(1), input.Time),
            "future" => Canary(copied, now + TimeSpan.FromSeconds(1), input.Time),
            "previous_source_primary" => Canary(copied, now, input.Time) with { Generations = new GenerationPair(Generation with { RunId = "previous" }, Generation) },
            "previous_destination_primary" => Canary(copied, now, input.Time) with { Generations = new GenerationPair(Generation, Generation with { ReplicationId = "previous" }) },
            _ => Canary(copied, now, input.Time),
        };
        input = input with { ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(evidence) };

        var decision = await InstanceMoveGates.BeforeCloseAsync(input, CloseOptions, target, Ct);

        (decision.Approval is not null).Should().Be(allowed);
        decision.Failures.Any(failure => failure.Gate == KeyMoveGateIds.CloseCanary).Should().Be(!allowed);
        if (allowed)
        {
            decision.Approval!.ExpiresAt.Should().BeOnOrBefore(evidence.CompletedAt + CloseOptions.AdvertFresh);
        }
    }

    [Fact]
    public async Task Close_refuses_capabilities_probed_on_a_previous_source_primary()
    {
        var (input, target) = CloseCase();
        var evidence = Canary(input.Start.State, input.Time.GetUtcNow(), input.Time);
        input = input with
        {
            ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(evidence),
            Source = input.Source with { CapabilityGeneration = Generation with { RunId = "promoted" } },
        };

        var decision = await InstanceMoveGates.BeforeCloseAsync(input, CloseOptions, target, Ct);

        decision.Approval.Should().BeNull();
        decision.Failures.Should().Contain(new GateFailure("instance.capabilities", "capability_generation_mismatch"));
    }

    [Theory]
    [InlineData("source_capability_generation", "instance.capabilities", "capability_generation_mismatch")]
    [InlineData("destination_capability_generation", "instance.capabilities", "capability_generation_mismatch")]
    [InlineData("source_replica_unhealthy", KeyMoveGateIds.StartServerPreflight, "src:replica_unhealthy")]
    [InlineData("destination_replica_unhealthy", KeyMoveGateIds.StartServerPreflight, "dst:replica_unhealthy")]
    [InlineData("destination_without_streams", "instance.broadcast_durability", "broadcast_unavailable")]
    [InlineData("stale_source_memory", KeyMoveGateIds.StartMemoryHeadroom, "src:missing_stale_or_mislabelled_memory")]
    public async Task Copy_checks_the_capabilities_and_server_safety_of_the_current_primaries_without_drain_or_durability(string change, string gate, string reason)
    {
        var (input, target) = CopyCase();
        var now = input.Time.GetUtcNow();
        var unhealthy = new PreflightFailure("replica_unhealthy", "unavailable");
        input = change switch
        {
            "source_capability_generation" => input with { Source = input.Source with { CapabilityGeneration = Generation with { RunId = "promoted" } } },
            "destination_capability_generation" => input with { Destination = input.Destination with { CapabilityGeneration = Generation with { RunId = "promoted" } } },
            "source_replica_unhealthy" => input with { Source = input.Source with { ReadPreflight = _ => Task.FromResult(Preflight(now, RecordSide.Src, failures: [unhealthy])) } },
            "destination_replica_unhealthy" => input with { Destination = input.Destination with { ReadPreflight = _ => Task.FromResult(Preflight(now, RecordSide.Dst, failures: [unhealthy])) } },
            "destination_without_streams" => input with { Destination = input.Destination with { Capabilities = Caps(streams: false) } },
            _ => input with { Source = input.Source with { ReadPreflight = _ => Task.FromResult(Preflight(now - TimeSpan.FromMinutes(2), RecordSide.Src)) } },
        };

        var decision = await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        decision.Approval.Should().BeNull();
        decision.Failures.Should().Contain(failure => failure.Gate == gate && failure.Reason.Contains(reason, StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("both", false, null)]
    [InlineData("both", true, "broadcast_disabled_with_streams")]
    [InlineData("destination", false, "broadcast_unavailable")]
    [InlineData("source", false, "broadcast_unavailable")]
    public async Task Broadcast_off_on_both_sides_passes_the_broadcast_check_only_with_no_stream_cache(string off, bool streamCache, string? reason)
    {
        var (input, target) = CopyCase();
        var broadcast = off switch
        {
            "both" => input.Broadcast with { Source = InstanceBroadcast.Disabled, Destination = InstanceBroadcast.Disabled },
            "destination" => input.Broadcast with { Destination = InstanceBroadcast.Disabled },
            _ => input.Broadcast with { Source = InstanceBroadcast.Disabled },
        };
        input = input with { Broadcast = broadcast, Caches = [.. input.Caches.Select(cache => cache with { Streams = streamCache })] };

        var decision = await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        var refused = decision.Failures.Where(failure => failure.Gate == "instance.broadcast_durability").Select(failure => failure.Reason).ToArray();
        if (reason is null)
        {
            refused.Should().BeEmpty();
            decision.Approval.Should().NotBeNull();
        }
        else
        {
            refused.Should().Contain(failure => failure.Contains(reason, StringComparison.Ordinal));
        }
    }

    [Theory]
    [InlineData("unchanged", true)]
    [InlineData("canary_written", false)]
    [InlineData("drained_at_moved", false)]
    [InlineData("residue_grew", false)]
    [InlineData("residue_removed", false)]
    [InlineData("allowed_source_changed", false)]
    [InlineData("allowed_destination_removed", false)]
    public async Task Close_refuses_when_the_stored_close_fields_changed_after_the_state_was_captured(string change, bool allowed)
    {
        var (input, target) = CloseCase();
        var captured = input.Start.State;
        var stored = change switch
        {
            "canary_written" => captured.With((StateFields.CanaryAt, "1")),
            "drained_at_moved" => captured.With((StateFields.CopiedAt, "2")),
            "residue_grew" => captured with { Residue = new Dictionary<string, long> { ["a"] = 3 } },
            "residue_removed" => captured with { Residue = null },
            "allowed_source_changed" => captured.With((StateFields.AllowedKeysSource, "v1:AA")),
            "allowed_destination_removed" => Stored(captured, StoredSource, null),
            _ => captured,
        };
        var view = new InstanceSideView(stored, input.Start.Advertised, input.Start.ViewStable);
        Task<InstanceSideView> Read(string _, CancellationToken __) => Task.FromResult(view);
        input = input with
        {
            Source = input.Source with { ReadView = Read },
            Destination = input.Destination with { ReadView = Read, ReadState = (_, _) => Task.FromResult<StateRecord?>(stored) },
        };

        var decision = await InstanceMoveGates.BeforeCloseAsync(input, CloseOptions, target, Ct);

        (decision.Approval is not null).Should().Be(allowed);
        decision.Failures.Any(failure => failure.Reason.EndsWith("state_identity_changed", StringComparison.Ordinal)).Should().Be(!allowed);
    }

    [Theory]
    [InlineData(5, 5, true)]
    [InlineData(4, 5, false)]
    [InlineData(5, 4, false)]
    [InlineData(5, null, false)]
    public async Task A_flag_that_changed_since_the_sample_does_not_keep_its_confirmed_duration(int? sampled, int? current, bool allowed)
    {
        var (input, target) = CloseCase();
        var copied = input.Start.State;
        var options = PlannerKit.Defaults with { CloseDelay = TimeSpan.Zero };
        var before = PlannerKit.Advert("node", fl: sampled, acks: copied);
        var after = PlannerKit.Advert("node", fl: current, acks: copied);
        var view = new InstanceSideView(copied, [after], input.Start.ViewStable, PlannerKit.Verdict(5, confirmed: TimeSpan.FromHours(1)));
        Task<InstanceSideView> Read(string _, CancellationToken __) => Task.FromResult(view);
        input = input with
        {
            Start = input.Start with { Advertised = [before], Fresh = [before], Flag = PlannerKit.Verdict(5, confirmed: TimeSpan.FromHours(1)) },
            Source = input.Source with { ReadView = Read },
            Destination = input.Destination with { ReadView = Read },
        };

        var decision = await InstanceMoveGates.BeforeCloseAsync(input, options, target, Ct);

        (decision.Approval is not null).Should().Be(allowed);
        decision.Failures.Any(failure => failure.Gate == KeyMoveGateIds.CloseViews).Should().Be(!allowed);
    }

    [Theory]
    [InlineData("healthy", true, "")]
    [InlineData("stale_source_memory", false, KeyMoveGateIds.StartMemoryHeadroom)]
    [InlineData("destination_replica_unhealthy", false, KeyMoveGateIds.StartServerPreflight)]
    [InlineData("no_wait_proof", false, "instance.broadcast_durability")]
    [InlineData("aof_disabled", false, "instance.broadcast_durability")]
    public async Task Close_checks_memory_age_server_safety_and_durability_like_start_and_copy(string change, bool allowed, string gate)
    {
        var (input, target) = CloseCase();
        var source = WithDurability(input.Source, RecordSide.Src);
        var destination = WithDurability(input.Destination, RecordSide.Dst, wait: change != "no_wait_proof", aof: change != "aof_disabled");
        var now = input.Time.GetUtcNow();
        destination = change switch
        {
            "destination_replica_unhealthy" => destination with { ReadPreflight = _ => Task.FromResult(Preflight(now, RecordSide.Dst, failures: [new PreflightFailure("replica_unhealthy", "unavailable")])) },
            _ => destination,
        };
        source = change == "stale_source_memory" ? source with { ReadPreflight = _ => Task.FromResult(Preflight(now - TimeSpan.FromMinutes(2), RecordSide.Src)) } : source;
        input = input with { Source = source, Destination = destination, Caches = [new InstanceMoveCacheRequirements("a", Durable: true)] };

        var decision = await InstanceMoveGates.BeforeCloseAsync(input, CloseOptions, target, Ct);

        (decision.Approval is not null).Should().Be(allowed);
        decision.Failures.Any(failure => failure.Gate == gate).Should().Be(!allowed);
    }

    [Fact]
    public async Task A_close_is_approved_when_the_canary_is_older_than_the_close_delay_but_still_fresh()
    {
        var (input, target) = CloseCase();
        var options = CloseOptions with { CloseDelay = TimeSpan.FromSeconds(1) };
        var completed = input.Time.GetUtcNow() - TimeSpan.FromSeconds(5);
        var evidence = Canary(input.Start.State, completed, input.Time);
        input = input with { ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(evidence) };

        var decision = await InstanceMoveGates.BeforeCloseAsync(input, options, target, Ct);

        decision.Failures.Should().BeEmpty();
        decision.Approval!.ExpiresAt.Should().Be(completed + options.AdvertFresh);
    }

    [Fact]
    public async Task An_approval_expires_the_advert_freshness_after_the_claims_and_peers_were_read()
    {
        var (input, target) = CopyCase();
        var started = input.Time.GetUtcNow();
        var time = (ManualTimeProvider)input.Time;
        var state = input.Start.State;
        input = input with
        {
            Destination = input.Destination with
            {
                ReadState = (_, _) =>
                {
                    time.Advance(TimeSpan.FromSeconds(3));
                    return Task.FromResult<StateRecord?>(state);
                },
            },
        };

        var decision = await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        decision.Failures.Should().BeEmpty();
        decision.Approval!.ExpiresAt.Should().BeOnOrBefore(started + PlannerKit.Defaults.AdvertFresh);
    }

    private static InstanceCanaryEvidence Canary(StateRecord copied, DateTimeOffset completedAt, TimeProvider time) =>
        new(Group, copied.Identity, InstanceAllowedKeys.Persisted(copied)?.Signature ?? string.Empty, new DrainReport(true, copied.Residue!, 0), new GenerationPair(Generation, Generation), completedAt, Stamp(time, completedAt));

    // The monotonic timestamp as far from now as the wall stamp is.
    private static long Stamp(TimeProvider time, DateTimeOffset at) =>
        time.GetTimestamp() - (long)((time.GetUtcNow() - at).TotalSeconds * time.TimestampFrequency);

    private static Task<InstanceGateDecision> DecideAsync(bool copy, InstanceMoveGateInput input, StateTarget target) =>
        copy
            ? InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target)
            : InstanceMoveGates.BeforeCloseAsync(input, CloseOptions, target, Ct);

    private static InstanceMoveGateInput WithOwnClaims(InstanceMoveGateInput input, bool onSource = true, bool onDestination = true)
    {
        var own = $"open|{OwnToken}|inst|";
        return input with
        {
            Source = input.Source with { ReadClaim = _ => Claim(onSource ? [("rt:" + Group, ClosedClaim), ("im:" + Group, own)] : [("rt:" + Group, ClosedClaim)]) },
            Destination = input.Destination with { ReadClaim = _ => Claim(onDestination ? [("imd:" + Group, own)] : []) },
        };
    }

    private static (InstanceMoveGateInput Input, StateTarget Target) CopyCase()
    {
        var prior = PlannerKit.State(KeyMoveStates.Switching, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var input = Ready();
        var advert = PlannerKit.Advert("node", fl: 3, acks: prior);
        input = input with
        {
            Start = input.Start with { State = prior, Advertised = [advert], Fresh = [advert], Facts = new FakeGroupFacts { NoOrigin = true } },
            Destination = input.Destination with { ReadState = (_, _) => Task.FromResult<StateRecord?>(prior) },
        };
        return (WithViews(WithOwnClaims(input)), target);
    }

    private static (InstanceMoveGateInput Input, StateTarget Target) CloseCase()
    {
        var copied = PlannerKit.State(KeyMoveStates.Copied, nPop: 1, claim: OwnToken, residue: new Dictionary<string, long> { ["a"] = 0 })
            .With((StateFields.CopiedAt, "1"));
        var ready = Ready();
        var start = PlannerKit.Input(copied, [PlannerKit.Advert("node", fl: 5, acks: copied)], PlannerKit.Verdict(5));
        var input = ready with
        {
            Start = start,
            ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(Canary(copied, ready.Time.GetUtcNow(), ready.Time)),
        };
        return (WithViews(WithOwnClaims(input)), TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 });
    }
}
