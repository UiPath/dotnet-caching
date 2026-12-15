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
}
