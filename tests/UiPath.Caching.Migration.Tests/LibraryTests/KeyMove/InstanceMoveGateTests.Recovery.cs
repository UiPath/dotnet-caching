using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Copy_recovery_requires_current_stage_flags_and_acknowledgements_on_both_sides(bool streams, bool acknowledged)
    {
        var input = WithOwnClaims(Ready());
        var prior = PlannerKit.State(KeyMoveStates.Switching, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var pending = (prior with { State = target.State, NPop = 1, Ep = target.Ep, Id = target.Id, Prev = target.Prev, Durable = false })
            .With((StateFields.GatedTransit, target.Id));
        var reads = new List<RecordSide>();
        var current = input with
        {
            Start = input.Start with { State = prior, Facts = new FakeGroupFacts { NoOrigin = true } },
            Caches = [new InstanceMoveCacheRequirements("a", Streams: streams)],
            Source = input.Source with { ReadView = (_, _) => Read(RecordSide.Src) },
            Destination = input.Destination with
            {
                ReadState = (group, _) => Task.FromResult(group == Group ? pending : null),
                ReadView = (_, _) => Read(RecordSide.Dst),
            },
        };
        var recovery = InstanceMoveGates.WithRecovery(new SequenceOptions(), current, PlannerKit.Defaults).RecheckInstanceGate!;

        var decision = await recovery(Group, pending, Ct);

        decision.Approval.Should().BeNull();
        decision.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.drain_readiness", "dst:missing_copy_flag_or_acknowledgement"));
        reads.Should().BeEquivalentTo([RecordSide.Src, RecordSide.Dst]);

        Task<InstanceSideView> Read(RecordSide side)
        {
            reads.Add(side);
            var ack = side == RecordSide.Src || acknowledged ? prior : null;
            var flag = side == RecordSide.Src || !acknowledged ? 3 : 1;
            var advert = PlannerKit.Advert("node", fl: flag, acks: ack);
            var tokens = new[] { InstanceMoveRegistrationEvidence.ReadsBoth(Group, prior), InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Group, prior) };
            return Task.FromResult(new InstanceSideView(side == RecordSide.Dst ? pending : null, [advert with { Tokens = [.. advert.Tokens, .. tokens] }], input.Start.ViewStable));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Resuming_copy_reads_current_adverts_proofs_and_peers_after_the_marker(bool peerRestored)
    {
        var input = WithOwnClaims(Ready());
        var predecessor = PlannerKit.State(KeyMoveStates.Switching, claim: OwnToken);
        var target = TwoServerKit.Target(predecessor, KeyMoveStates.Copying) with { NPop = 1 };
        var pending = (predecessor with { State = target.State, NPop = target.NPop, Ep = target.Ep, Id = target.Id, Prev = target.Prev, Durable = false })
            .With((StateFields.GatedTransit, target.Id), (StateFields.CommitBegun, target.Id));
        var age = TimeSpan.FromSeconds(5);
        var proofAge = TimeSpan.FromSeconds(2);
        var current = Generation;
        var observed = predecessor;
        StateRecord? peer = null;
        var src = WithDurability(input.Source, RecordSide.Src);
        var dst = WithDurability(input.Destination, RecordSide.Dst);
        input = input with
        {
            Start = input.Start with { State = predecessor, Facts = new FakeGroupFacts { NoOrigin = true } },
            Caches = [new InstanceMoveCacheRequirements("a", Durable: true, Streams: true)],
            Source = src with
            {
                Inventory = (_, _, _) => Task.FromResult((Inventory(groups: [Peer]) with { Generation = current }, false)),
                ReadState = (group, _) => Task.FromResult(group == Peer ? peer : null),
                ReadGeneration = _ => Task.FromResult<ServerGeneration?>(current),
                ReadView = (_, _) => ReadView(RecordSide.Src),
                ReadWaitProof = _ => ReadWait(RecordSide.Src),
            },
            Destination = dst with
            {
                ReadState = (group, _) => Task.FromResult(group == Group ? observed : null),
                ReadView = (_, _) => ReadView(RecordSide.Dst),
                ReadWaitProof = _ => ReadWait(RecordSide.Dst),
            },
        };

        var options = PlannerKit.Defaults;
        var first = await InstanceMoveGates.BeforeCopyAsync(input, options, Ct, target);
        first.Failures.Should().BeEmpty();
        first.Approval!.ExpiresAt.Should().Be(input.Time.GetUtcNow().AddSeconds(1));
        var recovery = InstanceMoveGates.WithRecovery(new SequenceOptions(), input, options).RecheckInstanceGate!;
        observed = pending;
        if (peerRestored)
        {
            current = current with { RunId = "promoted" };
            peer = PlannerKit.State(KeyMoveStates.Preparing, durable: false);
        }
        else
        {
            age = TimeSpan.FromSeconds(7);
            proofAge = TimeSpan.FromSeconds(7);
        }

        var refused = await recovery(Group, pending, Ct);
        refused.Approval.Should().BeNull();
        if (peerRestored)
        {
            refused.Failures.Should().Contain(failure => failure.Gate == "instance.other_groups" && failure.Reason == Peer);
            // After a promotion, rebuild the capability evidence as a replacement leader also has to do.
            input = input with { Source = input.Source with { CapabilityGeneration = current } };
            recovery = InstanceMoveGates.WithRecovery(new SequenceOptions(), input, options).RecheckInstanceGate!;
        }
        else
        {
            refused.Failures.Should().Contain(failure => failure.Reason.Contains("stale_evidence", StringComparison.Ordinal));
            refused.Failures.Should().Contain(failure => failure.Reason.Contains("wait_or_aof_unavailable", StringComparison.Ordinal));
        }

        peer = null;
        age = TimeSpan.Zero;
        proofAge = TimeSpan.Zero;
        var resumed = await recovery(Group, pending, Ct);
        resumed.Failures.Should().BeEmpty();
        resumed.Approval!.Matches(Group, pending).Should().BeTrue();
        resumed.Approval.Generations.Src.Should().Be(current);

        Task<InstanceSideView> ReadView(RecordSide side)
        {
            var identity = side == RecordSide.Src ? predecessor : observed;
            var sw = InstanceMoveRegistrationEvidence.ReadsBoth(Group, identity);
            var sg = InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Group, identity);
            var advert = PlannerKit.Advert("node", acks: identity);
            return Task.FromResult(new InstanceSideView(side == RecordSide.Dst ? observed : null, [advert with { Age = age, Tokens = [.. advert.Tokens, sw, sg] }], input.Start.ViewStable));
        }

        Task<InstanceWaitProof?> ReadWait(RecordSide side) =>
            Task.FromResult<InstanceWaitProof?>(new InstanceWaitProof(side, side == RecordSide.Src ? current : Generation, input.Time.GetUtcNow() - proofAge, [PlannerKit.UnlimitedPrimary.Endpoint]));
    }

    [Theory]
    [InlineData(true, nameof(ReplicaMode.Confirmed), false)]
    [InlineData(true, nameof(ReplicaMode.Unconfirmed), true)]
    [InlineData(true, null, true)]
    [InlineData(false, nameof(ReplicaMode.Unconfirmed), false)]
    [InlineData(false, null, false)]
    public Task A_resumed_start_of_a_durable_group_needs_a_stored_confirmed_mode(bool durable, string? stored, bool refused) =>
        ResumedStartJudgesModesAsync(durable, stored, recorded: null, marker: false, refused);

    // A deploy can make a cache durable after the start stored its modes: a fresh proof says a replica answers, and the writes still wait for none.
    [Theory]
    [InlineData(true, nameof(ReplicaMode.Confirmed), nameof(ReplicaMode.Unconfirmed), true, KeyMoveStates.Preparing, "dst")]
    [InlineData(true, nameof(ReplicaMode.Unconfirmed), nameof(ReplicaMode.Confirmed), true, KeyMoveStates.Preparing, "src")]
    [InlineData(true, nameof(ReplicaMode.Confirmed), nameof(ReplicaMode.Confirmed), false, KeyMoveStates.Preparing, "")]
    [InlineData(true, null, null, true, KeyMoveStates.Preparing, "")]
    [InlineData(true, null, null, false, KeyMoveStates.Preparing, "src,dst")]
    [InlineData(false, nameof(ReplicaMode.Unconfirmed), nameof(ReplicaMode.Unconfirmed), true, KeyMoveStates.Preparing, "")]
    [InlineData(true, nameof(ReplicaMode.Unconfirmed), nameof(ReplicaMode.Unconfirmed), true, KeyMoveStates.Switching, "")]
    public async Task A_durable_group_leaves_preparing_only_while_the_writes_of_each_side_wait(
        bool durable, string? source, string? destination, bool probed, string state, string refused)
    {
        var modes = Substitute.For<IReplicaModes>();
        modes.ReadAsync(RecordSide.Src, Arg.Any<CancellationToken>()).Returns(source is null ? null : Enum.Parse<ReplicaMode>(source));
        modes.ReadAsync(RecordSide.Dst, Arg.Any<CancellationToken>()).Returns(destination is null ? null : Enum.Parse<ReplicaMode>(destination));

        var failures = await CopyAsync(StepFrom(state, durable) with { ReplicaModes = new ReplicaRules(modes, _ => probed) });

        failures.Where(failure => failure.Gate == "instance.broadcast_durability").Select(failure => failure.Reason)
            .Should().Equal(refused.Split(',', StringSplitOptions.RemoveEmptyEntries).Select(side => side + ":wait_or_aof_unavailable:a"));
    }

    [Fact]
    public async Task A_side_with_no_proof_and_an_unconfirmed_mode_fails_once()
    {
        var modes = Substitute.For<IReplicaModes>();
        modes.ReadAsync(Arg.Any<RecordSide>(), Arg.Any<CancellationToken>()).Returns(ReplicaMode.Unconfirmed);
        var input = StepFrom(KeyMoveStates.Preparing, durable: true);
        input = input with { Destination = input.Destination with { ReadWaitProof = null }, ReplicaModes = new ReplicaRules(modes, _ => true) };

        var failures = await CopyAsync(input);

        failures.Where(failure => failure.Gate == "instance.broadcast_durability").Select(failure => failure.Reason)
            .Should().BeEquivalentTo("src:wait_or_aof_unavailable:a", "dst:wait_or_aof_unavailable:a");
    }

    [Fact]
    public async Task A_mode_that_cannot_be_read_holds_the_step_out_of_preparing()
    {
        var modes = Substitute.For<IReplicaModes>();
        modes.ReadAsync(Arg.Any<RecordSide>(), Arg.Any<CancellationToken>()).Returns(Task.FromException<ReplicaMode?>(new RedisTimeoutException(CommandFlags.None, "no answer", CommandStatus.Sent)));

        var failures = await CopyAsync(StepFrom(KeyMoveStates.Preparing, durable: true) with { ReplicaModes = new ReplicaRules(modes, _ => true) });

        failures.Where(failure => failure.Gate == KeyMoveGateIds.InstanceReplicaEvidence).Select(failure => failure.Reason)
            .Should().Equal("src:unreadable:mode:read_timeout", "dst:unreadable:mode:read_timeout");
    }

    // A group with a cache that has no origin leaves preparing through switching, where the copy step no longer waits.
    [Theory]
    [InlineData(true, nameof(ReplicaMode.Unconfirmed), nameof(ReplicaMode.Confirmed), "src")]
    [InlineData(true, nameof(ReplicaMode.Confirmed), nameof(ReplicaMode.Unconfirmed), "dst")]
    [InlineData(true, nameof(ReplicaMode.Confirmed), nameof(ReplicaMode.Confirmed), "")]
    [InlineData(false, nameof(ReplicaMode.Unconfirmed), nameof(ReplicaMode.Unconfirmed), "")]
    public async Task A_durable_group_leaves_preparing_for_switching_only_while_the_writes_of_each_side_wait(
        bool durable, string source, string destination, string refused)
    {
        var modes = Substitute.For<IReplicaModes>();
        modes.ReadAsync(RecordSide.Src, Arg.Any<CancellationToken>()).Returns(Enum.Parse<ReplicaMode>(source));
        modes.ReadAsync(RecordSide.Dst, Arg.Any<CancellationToken>()).Returns(Enum.Parse<ReplicaMode>(destination));
        var input = StepFrom(KeyMoveStates.Preparing, durable);
        input = WithViews(WithOwnClaims(input with
        {
            Start = input.Start with { Facts = new FakeGroupFacts { NoOrigin = true } },
            Caches = [new InstanceMoveCacheRequirements("a", Durable: durable, NoOrigin: true, AcceptRefill: true)],
            ReplicaModes = new ReplicaRules(modes, _ => true),
        }));

        var verdict = await InstanceMoveGates.BeforeSwitchAsync(input, PlannerKit.Defaults, TwoServerKit.Target(input.Start.State, KeyMoveStates.Switching), Ct);

        verdict.Failures.Where(failure => failure.Gate == "instance.broadcast_durability").Select(failure => failure.Reason)
            .Should().Equal(refused.Split(',', StringSplitOptions.RemoveEmptyEntries).Select(side => side + ":wait_or_aof_unavailable:a"));
    }

    // A resumed step reads the gate again after its commit marker, when it can no longer be called off.
    [Theory]
    [InlineData(KeyMoveStates.Copying)]
    [InlineData(KeyMoveStates.Switching)]
    public async Task A_resumed_step_out_of_preparing_is_not_held_for_the_waits(string state)
    {
        var modes = Substitute.For<IReplicaModes>();
        modes.ReadAsync(Arg.Any<RecordSide>(), Arg.Any<CancellationToken>()).Returns(ReplicaMode.Unconfirmed);
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var pending = ToPending(prior, TwoServerKit.Target(prior, state) with { NPop = state == KeyMoveStates.Copying ? 1 : 0 });
        var noOrigin = state == KeyMoveStates.Switching;
        var input = CopyInput(prior, pending);
        input = input with
        {
            Start = input.Start with { Facts = new FakeGroupFacts { NoOrigin = noOrigin } },
            Caches = [new InstanceMoveCacheRequirements("a", Durable: true, NoOrigin: noOrigin, AcceptRefill: noOrigin)],
            Source = WithDurability(input.Source with { Capabilities = Caps(wait: true, aof: true) }, RecordSide.Src),
            Destination = WithDurability(input.Destination with { Capabilities = Caps(wait: true, aof: true) }, RecordSide.Dst),
            ReplicaModes = new ReplicaRules(modes, _ => true),
        };

        var verdict = await RecoverAsync(input, pending);

        verdict.Failures.Where(failure => failure.Gate == "instance.broadcast_durability").Should().BeEmpty();
        verdict.Approval.Should().NotBeNull();
    }

    // The approved modes a start recorded decide up to its commit marker; a record of another start, or one that does not parse, is none.
    [Theory]
    [InlineData("{id}:Unconfirmed:Unconfirmed", nameof(ReplicaMode.Confirmed), false, true)]
    [InlineData("{id}:Confirmed:Confirmed", nameof(ReplicaMode.Unconfirmed), false, false)]
    [InlineData("{id}:Confirmed:Confirmed", null, false, false)]
    [InlineData("{id}:Confirmed:Confirmed", nameof(ReplicaMode.Unconfirmed), true, true)]
    [InlineData("other:Confirmed:Confirmed", nameof(ReplicaMode.Unconfirmed), false, true)]
    [InlineData("{id}:Confirmed:7", nameof(ReplicaMode.Unconfirmed), false, true)]
    [InlineData("{id}:Confirmed", nameof(ReplicaMode.Unconfirmed), false, true)]
    public Task A_resumed_start_of_a_durable_group_is_judged_by_the_modes_it_approved(string recorded, string? stored, bool marker, bool refused) =>
        ResumedStartJudgesModesAsync(durable: true, stored, recorded, marker, refused);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Resuming_start_only_exempts_its_own_pending_controls_and_claim(bool ownsRecords)
    {
        const string token = "0123456789abcdef0123456789abcdef";
        var input = Ready();
        var predecessor = input.Start.State with { Direction = "none" };
        var target = TwoServerKit.Target(predecessor) with { Claim = token, MoveId = predecessor.Ep + 1 };
        var pending = (predecessor with { State = target.State, Direction = target.Direction, Ep = target.Ep, Id = target.Id, Prev = target.Prev, Durable = false, Claim = token, MoveId = target.MoveId })
            .With((StateFields.GatedTransit, target.Id), (StateFields.CommitBegun, target.Id));
        var dst = input.Destination with
        {
            ReadView = (_, _) => Task.FromResult(new InstanceSideView(pending, input.Start.Advertised, input.Start.ViewStable)),
            ReadClaim = _ => Claim(("imd:" + Group, $"open|{token}|inst|")),
            Inventory = (_, _, _) => Task.FromResult((Inventory() with
            {
                Classes = new Dictionary<InstanceKeyClass, long> { [InstanceKeyClass.SlotControl] = 2 },
                SlotControlsByGroup = new Dictionary<string, long> { [ownsRecords ? Group : Peer] = 2 },
            }, false)),
        };
        var source = input.Source with { ReadClaim = _ => Claim(("rt:" + Group, ClosedClaim), ("im:" + Group, $"open|{token}|inst|")) };
        var liveInput = WithViews(input with { Source = source, Destination = dst });
        var recovery = InstanceMoveGates.WithRecovery(new SequenceOptions(), liveInput, PlannerKit.Defaults).RecheckInstanceGate!;

        var verdict = await recovery(Group, pending, Ct);

        (verdict.Approval is not null).Should().Be(ownsRecords);
        verdict.Failures.Any(failure => failure.Gate == "instance.destination_empty").Should().Be(!ownsRecords);
    }

    [Fact]
    public async Task Resuming_close_reads_the_canary_for_the_copied_state_it_binds_and_refuses_one_of_an_older_identity()
    {
        var input = WithOwnClaims(Ready());
        var copied = PlannerKit.State(KeyMoveStates.Copied, nPop: 1, claim: OwnToken, residue: new Dictionary<string, long> { ["a"] = 0 })
            .With((StateFields.CopiedAt, "1"));
        var start = PlannerKit.Input(copied, [PlannerKit.Advert("node", fl: 5, acks: copied)], PlannerKit.Verdict(5));
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var pending = (copied with { State = target.State, NPop = target.NPop, Ep = target.Ep, Id = target.Id, Prev = target.Prev, Durable = false })
            .With((StateFields.GatedTransit, target.Id), (StateFields.CommitBegun, target.Id));
        var identity = copied.Identity;
        StateRecord? bound = null;
        input = WithViews(input with
        {
            Start = start,
            ReadCanary = (_, state, _) =>
            {
                bound = state;
                return Task.FromResult<InstanceCanaryEvidence?>(Canary(copied, input.Time.GetUtcNow(), input.Time) with { StateIdentity = identity });
            },
            Destination = input.Destination with
            {
                ReadState = (_, _) => Task.FromResult<StateRecord?>(pending),
                ReadView = (_, _) => Task.FromResult(new InstanceSideView(pending, start.Advertised, start.ViewStable)),
            },
        });
        var options = PlannerKit.Defaults with { CloseDelay = TimeSpan.Zero, CloseConfirm = TimeSpan.Zero };
        var recovery = InstanceMoveGates.WithRecovery(new SequenceOptions(), input, options).RecheckInstanceGate!;

        var resumed = await recovery(Group, pending, Ct);
        identity = "older";
        var refused = await recovery(Group, pending, Ct);

        resumed.Failures.Should().BeEmpty();
        resumed.Approval!.Matches(Group, pending).Should().BeTrue();
        bound!.Identity.Should().Be(copied.Identity, "the canary is read for the copied state the gate binds, not the pending record");
        refused.Approval.Should().BeNull();
        refused.Failures.Should().Contain(failure => failure.Gate == KeyMoveGateIds.CloseCanary);
    }

    [Fact]
    public async Task Close_checks_the_generation_of_the_inventory_and_forwards_it_to_the_transition()
    {
        var input = WithOwnClaims(Ready());
        var copied = PlannerKit.State(KeyMoveStates.Copied, nPop: 1, claim: OwnToken, residue: new Dictionary<string, long> { ["a"] = 0 })
            .With((StateFields.CopiedAt, "1"));
        var start = PlannerKit.Input(copied, [PlannerKit.Advert("node", fl: 5, acks: copied)], PlannerKit.Verdict(5));
        input = WithViews(input with
        {
            Start = start,
            ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(Canary(copied, input.Time.GetUtcNow(), input.Time)),
        });
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var pair = new GenerationPair(Generation, Generation);
        var options = PlannerKit.Defaults with { CloseDelay = TimeSpan.Zero, CloseConfirm = TimeSpan.Zero };
        var approved = await InstanceMoveGates.BeforeCloseAsync(input, options, target, Ct);
        approved.Failures.Should().BeEmpty();
        approved.Approval!.Generations.Should().Be(pair);
        approved.Approval.Matches(Group, StateExpectation.Holding(copied.Ep, copied.Id, 1), target).Should().BeTrue();

        foreach (var identity in new[] { null, "different" })
        {
            var noCanary = input with
            {
                ReadCanary = (_, _, _) => Task.FromResult(identity is null ? null : Canary(copied, input.Time.GetUtcNow(), input.Time) with { StateIdentity = identity }),
            };
            var denied = await InstanceMoveGates.BeforeCloseAsync(noCanary, options, target, Ct);
            denied.Approval.Should().BeNull();
            denied.Failures.Should().Contain(failure => failure.Gate == KeyMoveGateIds.CloseCanary);
        }

        var current = Generation;
        var changed = input.Source with
        {
            Inventory = (_, _, _) =>
            {
                current = current with { ReplicationId = "changed" };
                return Task.FromResult((Inventory(), false));
            },
            ReadGeneration = _ => Task.FromResult<ServerGeneration?>(current),
        };
        var refused = await InstanceMoveGates.BeforeCloseAsync(input with { Source = changed }, options, target, Ct);

        refused.Approval.Should().BeNull();
        refused.Failures.Should().Contain(failure => failure.Reason == "src:generation_changed");
    }

    private static async Task ResumedStartJudgesModesAsync(bool durable, string? stored, string? recorded, bool marker, bool refused)
    {
        var (input, pending) = PendingStart(durable, recorded, marker);
        var modes = Substitute.For<IReplicaModes>();
        modes.ReadAsync(Arg.Any<RecordSide>(), Arg.Any<CancellationToken>()).Returns(stored is null ? null : Enum.Parse<ReplicaMode>(stored));
        var recovery = InstanceMoveGates.WithRecovery(new SequenceOptions(), input with { ReplicaModes = new ReplicaRules(modes, _ => true) }, PlannerKit.Defaults).RecheckInstanceGate!;

        var verdict = await recovery(Group, pending, Ct);

        if (refused)
        {
            verdict.Failures.Should().Contain(new GateFailure("instance.broadcast_durability", "src:wait_or_aof_unavailable:a"))
                .And.Contain(new GateFailure("instance.broadcast_durability", "dst:wait_or_aof_unavailable:a"));
        }
        else
        {
            verdict.Failures.Should().BeEmpty();
            verdict.Approval.Should().NotBeNull();
        }
    }

    private static InstanceMoveGateInput StepFrom(string state, bool durable)
    {
        var prior = PlannerKit.State(state, claim: OwnToken);
        var input = Ready();
        var advert = PlannerKit.Advert("node", fl: 3, acks: prior);
        return input with
        {
            Start = input.Start with { State = prior, Advertised = [advert], Fresh = [advert] },
            Caches = [new InstanceMoveCacheRequirements("a", Durable: durable)],
            Source = WithDurability(input.Source with { Capabilities = Caps(wait: true, aof: true) }, RecordSide.Src),
            Destination = WithDurability(input.Destination with { Capabilities = Caps(wait: true, aof: true) }, RecordSide.Dst),
        };
    }

    // A start that stopped with its state written, with the claims it left and what it approved.
    private static (InstanceMoveGateInput Input, StateRecord Pending) PendingStart(bool durable, string? recorded, bool marker)
    {
        const string token = "0123456789abcdef0123456789abcdef";
        var input = Ready() with { Caches = [new InstanceMoveCacheRequirements("a", Durable: durable)] };
        var predecessor = input.Start.State with { Direction = "none" };
        var target = TwoServerKit.Target(predecessor) with { Claim = token, MoveId = predecessor.Ep + 1 };
        var pending = (predecessor with { State = target.State, Direction = target.Direction, Ep = target.Ep, Id = target.Id, Prev = target.Prev, Durable = false, Claim = token, MoveId = target.MoveId })
            .With((StateFields.GatedTransit, target.Id));
        if (recorded is not null)
        {
            pending = pending.With((StateFields.ApprovedReplicaModes, recorded.Replace("{id}", target.Id, StringComparison.Ordinal)));
        }

        if (marker)
        {
            pending = pending.With((StateFields.CommitBegun, target.Id));
        }

        var dst = WithDurability(input.Destination with { Capabilities = Caps(wait: true, aof: true) }, RecordSide.Dst) with
        {
            ReadView = (_, _) => Task.FromResult(new InstanceSideView(pending, input.Start.Advertised, input.Start.ViewStable)),
            ReadClaim = _ => Claim(("imd:" + Group, $"pend|{token}|inst|")),
        };
        var source = WithDurability(input.Source with { Capabilities = Caps(wait: true, aof: true) }, RecordSide.Src) with
        {
            ReadClaim = _ => Claim(("rt:" + Group, ClosedClaim), ("im:" + Group, $"pend|{token}|inst|")),
        };
        return (WithViews(input with { Source = source, Destination = dst }), pending);
    }
}
