using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    [Theory]
    [InlineData(false, false, 2)]
    [InlineData(false, false, null)]
    [InlineData(false, true, 2)]
    [InlineData(false, true, null)]
    [InlineData(true, false, 2)]
    [InlineData(true, false, null)]
    [InlineData(true, true, 2)]
    [InlineData(true, true, null)]
    public async Task Starting_and_resuming_require_stage_three_on_each_live_fleet(bool resume, bool destination, int? flag)
    {
        var input = Ready();
        var prior = input.Start.State with { Direction = "none" };
        var target = TwoServerKit.Target(prior);
        var pending = ToPending(prior, target);
        var stored = resume ? pending : prior;
        input = WithViews(input with
        {
            Start = input.Start with { State = prior },
            Source = input.Source with { ReadView = (_, _) => Read(RecordSide.Src) },
            Destination = input.Destination with { ReadView = (_, _) => Read(RecordSide.Dst) },
        });

        var verdict = resume
            ? await RecoverAsync(input, pending)
            : await InstanceMoveGates.BeforeStartAsync(input, PlannerKit.Defaults, Ct, target);

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().ContainSingle().Which.Should().Be(
            new GateFailure("instance.off", destination ? "dst:missing_start_flag" : "src:missing_start_flag"));

        Task<InstanceSideView> Read(RecordSide side)
        {
            var value = (side == RecordSide.Dst) == destination ? flag : 3;
            var advert = PlannerKit.Advert("node", fl: value, acks: prior);
            return Task.FromResult(new InstanceSideView(side == RecordSide.Dst ? stored : null,
                [advert with { Tokens = [.. advert.Tokens, InstanceMoveRegistrationEvidence.OldLibraryRemoved, InstanceMoveRegistrationEvidence.SlotIndependent] }],
                input.Start.ViewStable));
        }
    }

    [Theory]
    [InlineData(false, false, "string")]
    [InlineData(false, true, "hash")]
    [InlineData(true, false, "hash")]
    [InlineData(true, true, "string")]
    [Trait("Category", "Integration")]
    public async Task Copy_requires_a_fresh_destination_inventory_even_after_x1(bool resume, bool switching, string type)
    {
        var connectionString = TwoServerFixture.Dst;
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(connectionString), "Set TWO_SERVER_DST to the test destination.");
        await using var mux = await ConnectionMultiplexer.ConnectAsync(connectionString + ",allowAdmin=true,defaultDatabase=14");
        var db = mux.GetDatabase();
        using var views = MoveViews.Create(db, db, string.Empty);
        var library = $"copy-{Guid.NewGuid():N}:";
        var names = new MoveKeyNames(string.Empty, library, cluster: false);
        var side = new InstanceSide(views, RecordSide.Dst, names, Caps() with { SlotEnforced = false }, [library]);
        var prior = PlannerKit.State(switching ? KeyMoveStates.Switching : KeyMoveStates.Preparing, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var pending = ToPending(prior, target);
        var input = CopyInput(prior, resume ? pending : prior);
        var topology = new MultiplexerTopology(mux, string.Empty, true, mux.GetServers()[0].Version);
        var scanner = new MasterScanner(mux.GetServers, topology, db.Database, string.Empty, input.Time, TimeSpan.Zero, attempts: 1);
        var receivingStream = library + "stream";
        var claim = names.Claim("app");
        var otherClaim = names.Claim("other");
        var inventory = new InstanceInventoryReader(scanner, side, db, new InstanceKeyRegistration((_, _) => null, StreamPatterns: [receivingStream]), input.Time)
            .ForDestinationClaim(claim);
        var generation = Substitute.For<IGenerationSource>();
        generation.ReadAsync(RecordSide.Dst, Arg.Any<CancellationToken>()).Returns(Generation);
        var foreign = library + "unregistered";
        input = input with
        {
            Destination = input.Destination with
            {
                Inventory = (budget, refresh, ct) =>
                {
                    refresh.Should().BeTrue();
                    return inventory.ReadForGateAsync(generation, RecordSide.Dst, budget, refresh, ct);
                },
            },
        };

        try
        {
            await db.HashSetAsync(names.State(Group), StateFields.State, prior.State);
            await db.StreamAddAsync(receivingStream, "update", "value");
            await db.HashSetAsync(claim, "rt:" + Group, ClosedClaim);
            var eligible = await DecideAsync();
            eligible.Failures.Should().BeEmpty();
            eligible.Approval.Should().NotBeNull();

            if (type == "string")
            {
                await db.StringSetAsync(foreign, "value");
            }
            else
            {
                await db.HashSetAsync(foreign, "field", "value");
            }

            var denied = await DecideAsync();
            denied.Approval.Should().BeNull();
            denied.Failures.Should().ContainSingle().Which.Gate.Should().Be("instance.destination_empty");
            (await db.KeyExistsAsync(foreign)).Should().BeTrue();

            await db.KeyDeleteAsync(foreign);
            await db.HashSetAsync(otherClaim, "rt:" + Group, ClosedClaim);
            var unexpectedClaim = await DecideAsync();
            unexpectedClaim.Approval.Should().BeNull();
            unexpectedClaim.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.destination_empty", "unowned_standard_keys"));
        }
        finally
        {
            await db.KeyDeleteAsync([foreign, receivingStream, names.State(Group), claim, otherClaim]);
        }

        Task<InstanceGateDecision> DecideAsync() => resume
            ? RecoverAsync(input, pending)
            : InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Preparing_requires_both_fleets_to_hold_the_ack_stability_window(bool resume, bool destination)
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var pending = ToPending(prior, target);
        var input = CopyInput(prior, resume ? pending : prior);
        var options = PlannerKit.Defaults with { AckStableWindow = input.Start.ViewStable + TimeSpan.FromMinutes(1) };
        var stable = destination ? input.Source : input.Destination;
        var ready = stable with { ReadView = async (group, ct) => (await stable.ReadView!(group, ct)) with { StableFor = options.AckStableWindow } };
        input = destination ? input with { Source = ready } : input with { Destination = ready };

        var verdict = resume
            ? await RecoverAsync(input, pending, options)
            : await InstanceMoveGates.BeforeCopyAsync(input, options, Ct, target);

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().ContainSingle().Which.Should().Be(
            new GateFailure("instance.drain_readiness", destination ? "dst:ack_stable" : "src:ack_stable"));
    }

    [Theory]
    [InlineData(false, false, "open", false)]
    [InlineData(true, false, "open", false)]
    [InlineData(false, true, "open", false)]
    [InlineData(true, true, "pend", false)]
    [InlineData(true, true, "wrong", false)]
    [InlineData(true, true, "open", true)]
    public async Task Start_rechecks_the_exact_open_claim_records_at_publication(bool source, bool destination, string mirror, bool open)
    {
        const string token = "0123456789abcdef0123456789abcdef";
        const string other = "0123456789abcdef0123456789abcdee";
        var input = Ready();
        var prior = input.Start.State with { Direction = "none" };
        var target = TwoServerKit.Target(prior) with { Claim = token };
        var current = WithViews(input with { Start = input.Start with { State = prior } });
        var opened = false;
        var mirrorStatus = mirror == "wrong" ? "open" : mirror;
        var mirrorToken = mirror == "wrong" ? other : token;
        current = current with
        {
            Source = current.Source with
            {
                ReadClaim = _ => opened && source ? Claim(("rt:" + Group, ClosedClaim), ("im:" + Group, $"open|{token}|inst|")) : Claim(("rt:" + Group, ClosedClaim)),
            },
            Destination = current.Destination with
            {
                ReadClaim = _ => opened && destination ? Claim(("imd:" + Group, $"{mirrorStatus}|{mirrorToken}|inst|")) : Claim(),
            },
        };
        var decision = await InstanceMoveGates.BeforeStartAsync(current, PlannerKit.Defaults, Ct, target);
        decision.Failures.Should().BeEmpty();
        opened = true;

        (await decision.Approval!.ReadOpenClaims!(Ct)).Should().Be(open);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Close_waits_for_the_fleet_whose_flag_dipped_between_captures(bool destination)
    {
        var input = CloseInput(out var copied);
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var time = (ManualTimeProvider)input.Time;
        var options = PlannerKit.Defaults with { CloseDelay = TimeSpan.Zero, CloseConfirm = TimeSpan.FromMinutes(1) };
        var sourceFlags = new FlagViews(options, time);
        var destinationFlags = new FlagViews(options, time);
        var fleet = input.Start.Advertised;
        var dip = new[] { PlannerKit.Advert("node", fl: 4, acks: copied) };
        sourceFlags.Sample(Group, fleet, stageFlag: 4, confirmLevel: 5);
        destinationFlags.Sample(Group, fleet, stageFlag: 4, confirmLevel: 5);
        time.Advance(options.CloseConfirm);
        (destination ? destinationFlags : sourceFlags).Sample(Group, dip, stageFlag: 4, confirmLevel: 5);
        input = input with
        {
            Source = input.Source with { ReadView = (_, _) => View(sourceFlags, null) },
            Destination = input.Destination with { ReadView = (_, _) => View(destinationFlags, copied) },
        };

        var verdict = await InstanceMoveGates.BeforeCloseAsync(input, options, target, Ct);

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().ContainSingle().Which.Should().Be(
            new GateFailure(KeyMoveGateIds.CloseViews, destination ? "dst:views_not_confirmed" : "src:views_not_confirmed"));
        time.Advance(options.CloseConfirm);
        var confirmed = await InstanceMoveGates.BeforeCloseAsync(input, options, target, Ct);
        confirmed.Failures.Should().BeEmpty();
        confirmed.Approval.Should().NotBeNull();

        Task<InstanceSideView> View(FlagViews flags, StateRecord? state) =>
            Task.FromResult(new InstanceSideView(state, fleet, TimeSpan.FromHours(1), flags.Sample(Group, fleet, stageFlag: 4, confirmLevel: 5)));
    }

    [Fact]
    public async Task Close_recovery_refuses_a_newer_canary_time_in_the_pending_hash()
    {
        var input = CloseInput(out var copied);
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var pending = ToPending(copied, target);
        var now = input.Time.GetUtcNow().ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture);
        var stored = pending.With((StateFields.CanaryAt, now));
        input = input with { Destination = input.Destination with { ReadView = (_, _) => Task.FromResult(new InstanceSideView(stored, input.Start.Advertised, input.Start.ViewStable)) } };

        var verdict = await RecoverAsync(input, pending, CloseOptions);

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure(KeyMoveGateIds.StartNodeList, "dst:state_identity_changed"));
    }

    [Fact]
    public async Task The_canary_soak_can_bound_the_approval_before_advert_freshness()
    {
        var input = CloseInput(out var copied);
        var now = input.Time.GetUtcNow();
        var retiredAt = now.AddSeconds(-1);
        var soak = TimeSpan.FromSeconds(2);
        var options = CloseOptions with { CloseDelay = soak };
        input = input with { ReadCanary = (_, _) => Task.FromResult<InstanceCanaryEvidence?>(Canary(copied, retiredAt)) };
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };

        var verdict = await InstanceMoveGates.BeforeCloseAsync(input, options, target, Ct);

        verdict.Failures.Should().BeEmpty();
        verdict.Approval!.ExpiresAt.Should().Be(retiredAt + soak);
    }

    [Fact]
    public async Task Raw_peer_state_is_required_only_on_the_source()
    {
        var input = Ready();
        (await CheckAsync(input)).Should().BeEmpty();

        var refused = await CheckAsync(input with { Source = input.Source with { ReadRawPeerState = null } });

        refused.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.other_groups", "src:raw_peer_state_reader_unavailable"));
    }

    [Fact]
    public async Task Start_refuses_without_admin_on_the_destination_barrier_connection()
    {
        var input = Ready();
        var prior = input.Start.State with { Direction = "none" };
        input = WithViews(input with { Start = input.Start with { State = prior }, DestinationBarrierAllowsAdmin = false });

        var verdict = await InstanceMoveGates.BeforeStartAsync(input, PlannerKit.Defaults, Ct, TwoServerKit.Target(prior));

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.capabilities", "dst:destination_barrier_admin_required"));
    }

    private static Task<InstanceGateDecision> RecoverAsync(InstanceMoveGateInput input, StateRecord pending, StageDriverOptions? options = null) =>
        InstanceMoveGates.WithRecovery(new SequenceOptions(), input, options ?? PlannerKit.Defaults).RecheckInstanceGate!(Group, pending, Ct);

    private static StateRecord ToPending(StateRecord prior, StateTarget target) =>
        (prior with { State = target.State, Direction = target.Direction, NPop = target.NPop, Ep = target.Ep, Id = target.Id, Prev = target.Prev, Durable = false })
        .With((StateFields.GatedTransit, target.Id));

    private static InstanceMoveGateInput CopyInput(StateRecord prior, StateRecord stored)
    {
        var input = Ready();
        var member = PlannerKit.Advert("node", acks: prior);
        var advert = member with { Tokens = [.. member.Tokens, InstanceMoveRegistrationEvidence.ReadsBoth(Group, prior), InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Group, prior)] };
        return WithOwnClaims(input with
        {
            Start = input.Start with { State = prior, Advertised = [advert], Fresh = [advert] },
            Caches = [new InstanceMoveCacheRequirements("a", Streams: true)],
            Source = input.Source with { ReadView = (_, _) => Task.FromResult(new InstanceSideView(null, [advert], input.Start.ViewStable)) },
            Destination = input.Destination with
            {
                ReadView = (_, _) => Task.FromResult(new InstanceSideView(stored, [advert], input.Start.ViewStable)),
                ReadState = (group, _) => Task.FromResult(group == Group ? stored : null),
            },
        });
    }

    private static InstanceMoveGateInput CloseInput(out StateRecord copied)
    {
        var (input, _) = CloseCase();
        copied = input.Start.State;
        return input with { Start = input.Start with { Flag = PlannerKit.Verdict(5, confirmed: TimeSpan.FromHours(1)) } };
    }
}
