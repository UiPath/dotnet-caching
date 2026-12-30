using System.Threading.Channels;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    private const string TypeCommand = "TYPE";

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Copy_requires_the_predecessor_for_the_group_origin_on_entry_and_recovery(bool resume, bool noOrigin)
    {
        foreach (var preparing in new[] { true, false })
        {
            var prior = PlannerKit.State(preparing ? KeyMoveStates.Preparing : KeyMoveStates.Switching, claim: OwnToken);
            var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
            var pending = ToPending(prior, target);
            var input = CopyInput(prior, resume ? pending : prior);
            input = input with { Start = input.Start with { Facts = new FakeGroupFacts { NoOrigin = noOrigin } } };

            var verdict = resume
                ? await RecoverAsync(input, pending)
                : await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

            if (preparing != noOrigin)
            {
                verdict.Failures.Should().BeEmpty();
                verdict.Approval.Should().NotBeNull();
            }
            else
            {
                verdict.Approval.Should().BeNull();
                verdict.Failures.Should().ContainSingle().Which.Reason.Should().Be("gate_scope_mismatch");
            }
        }
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Switching, true)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Copying, true)]
    [InlineData(KeyMoveStates.Switching, KeyMoveStates.Copying, false)]
    public async Task Only_the_step_out_of_preparing_waits_for_a_node_of_an_earlier_build(string from, string to, bool waits)
    {
        var prior = PlannerKit.State(from, claim: OwnToken);
        var target = TwoServerKit.Target(prior, to) with { NPop = to == KeyMoveStates.Copying ? 1 : 0 };
        var input = CopyInput(prior, prior);
        input = input with
        {
            Start = input.Start with { Facts = new FakeGroupFacts { NoOrigin = to == KeyMoveStates.Switching || from == KeyMoveStates.Switching } },
            Caches = [new InstanceMoveCacheRequirements("a", Streams: true, NoOrigin: true, AcceptRefill: true)],
        };
        var member = input.Start.Advertised.Single();

        var joined = await DecideAsync(WithMember(PlannerKit.Earlier(member)));
        var left = await DecideAsync(input);

        joined.Failures.Should().Equal(waits ? [new GateFailure(KeyMoveGateIds.InstanceFleet, "unsupported_cache_fleet:a")] : []);
        left.Failures.Should().BeEmpty();

        Task<InstanceGateDecision> DecideAsync(InstanceMoveGateInput given) => to == KeyMoveStates.Switching
            ? InstanceMoveGates.BeforeSwitchAsync(given, PlannerKit.Defaults, target, Ct)
            : InstanceMoveGates.BeforeCopyAsync(given, PlannerKit.Defaults, Ct, target);

        InstanceMoveGateInput WithMember(NodeAdvert advert) => input with
        {
            Start = input.Start with { Advertised = [advert], Fresh = [advert] },
            Source = input.Source with { ReadView = (_, _) => Task.FromResult(new InstanceSideView(null, [advert], input.Start.ViewStable)) },
            Destination = input.Destination with { ReadView = (_, _) => Task.FromResult(new InstanceSideView(prior, [advert], input.Start.ViewStable)) },
        };
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Switching_refuses_capabilities_probed_on_a_previous_source_primary_on_entry_and_recovery(bool resume)
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Switching);
        var pending = ToPending(prior, target);
        var input = CopyInput(prior, resume ? pending : prior);
        input = input with
        {
            Start = input.Start with { Facts = new FakeGroupFacts { NoOrigin = true } },
            Source = input.Source with { CapabilityGeneration = Generation with { RunId = "promoted" } },
        };

        var verdict = resume
            ? await RecoverAsync(input, pending)
            : await InstanceMoveGates.BeforeSwitchAsync(input, PlannerKit.Defaults, target, Ct);

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().Contain(new GateFailure("instance.capabilities", "capability_generation_mismatch"));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Switching_requires_no_origin_on_entry_and_recovery(bool resume, bool noOrigin)
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Switching);
        var pending = ToPending(prior, target);
        var input = CopyInput(prior, resume ? pending : prior);
        input = input with { Start = input.Start with { Facts = new FakeGroupFacts { NoOrigin = noOrigin } } };

        var verdict = resume
            ? await RecoverAsync(input, pending)
            : await InstanceMoveGates.BeforeSwitchAsync(input, PlannerKit.Defaults, target, Ct);

        (verdict.Approval is not null).Should().Be(noOrigin);
        (verdict.Failures.Count == 0).Should().Be(noOrigin);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Copy_refuses_an_occupied_destination_even_without_redis(bool resume)
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var pending = ToPending(prior, target);
        var input = CopyInput(prior, resume ? pending : prior);
        input = WithDestination(input, Inventory() with { Streams = 2, ReceivingStreams = 1 });

        var verdict = resume
            ? await RecoverAsync(input, pending)
            : await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.destination_empty", "standard_keys:1"));
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(1)]
    public void The_write_deadline_uses_the_redis_clock_and_the_attested_regression_bound(int leaderSkew)
    {
        var redisTime = DateTimeOffset.UnixEpoch.AddDays(1);
        var time = new ManualTimeProvider(redisTime.AddSeconds(leaderSkew));
        var input = Ready();
        var prior = input.Start.State with { Direction = "none" };
        var approval = InstanceGateApproval.ForTarget(
            Group,
            prior,
            TwoServerKit.Target(prior),
            new GenerationPair(Generation, Generation),
            time.GetUtcNow().AddSeconds(6),
            time,
            TimeSpan.FromSeconds(2));

        approval.ForWrite(redisTime)!.Deadline.Should().Be(redisTime.AddSeconds(4).ToUnixTimeMilliseconds() - 1);
    }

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
        var time = (ManualTimeProvider)input.Time;
        var topology = new MultiplexerTopology(mux, string.Empty, true, mux.GetServers()[0].Version);
        // A scan's type reads wait for the hold, so a scan that a gate read starts cannot finish inside that read and be taken by it.
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        hold.SetResult();
        IEnumerable<IServer> Servers() => mux.GetServers().Select(server => InterceptingProxy.Wrap(server, (method, args) =>
            method.Name == nameof(IServer.ExecuteAsync) && args is [int database, TypeCommand, ICollection<object> arguments, CommandFlags flags]
                ? hold.Task.ContinueWith(_ => server.ExecuteAsync(database, TypeCommand, arguments, flags), TaskScheduler.Default).Unwrap()
                : InterceptingProxy.Proceed));
        var scanner = new MasterScanner(Servers, topology, db.Database, string.Empty, input.Time, TimeSpan.Zero, attempts: 1);
        var receivingStream = library + "stream";
        var unrelatedStream = library + "stream-unrelated";
        var claim = names.Claim("app");
        var otherClaim = names.Claim("other");
        var inventory = new InstanceInventoryReader(scanner, side, db, new InstanceKeyRegistration((_, _) => null, StreamPatterns: [receivingStream + "*"]), input.Time)
            .ForDestinationGate(claim, [receivingStream]);
        var generation = Substitute.For<IGenerationSource>();
        generation.ReadAsync(RecordSide.Dst, Arg.Any<CancellationToken>()).Returns(Generation);
        var foreign = library + "unregistered";
        input = input with
        {
            Destination = input.Destination with
            {
                Inventory = (budget, request, ct) =>
                {
                    request.Fence.Should().NotBeNullOrEmpty("the copy takes only a destination scan begun after its state was entered or its last approval");
                    return inventory.ReadForGateAsync(generation, RecordSide.Dst, budget, request, ct);
                },
                RenewInventoryFence = inventory.RenewGateFence,
            },
        };

        try
        {
            await db.HashSetAsync(names.State(Group), StateFields.State, prior.State);
            await db.StreamAddAsync(receivingStream, "update", "value");
            await db.HashSetAsync(claim, "rt:" + Group, ClosedClaim);
            var eligible = await SettledAsync();
            eligible.Failures.Should().BeEmpty();
            eligible.Approval.Should().NotBeNull();

            if (!resume)
            {
                (await DecideAsync()).Approval.Should().NotBeNull("the leader put the first approval off, so nothing was written since the scan");
                InstanceMoveGates.FenceNextCopy(input);
            }

            await db.StreamAddAsync(unrelatedStream, "update", "value");
            hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var fenced = await DecideAsync();
            hold.SetResult();
            fenced.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.destination_empty", InstanceInventoryCache.Pending), "an approval the leader goes on with asks for a destination scan begun after it");
            var unrelated = await SettledAsync();
            unrelated.Approval.Should().BeNull();
            unrelated.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.destination_empty", "standard_keys:1"));
            (await db.KeyDeleteAsync(unrelatedStream)).Should().BeTrue();

            if (type == "string")
            {
                await db.StringSetAsync(foreign, "value");
            }
            else
            {
                await db.HashSetAsync(foreign, "field", "value");
            }

            time.Advance(InventoryMoverStatus.ReuseFor);
            var denied = await SettledAsync();
            denied.Approval.Should().BeNull();
            denied.Failures.Should().ContainSingle().Which.Gate.Should().Be("instance.destination_empty");
            (await db.KeyExistsAsync(foreign)).Should().BeTrue();

            await db.KeyDeleteAsync(foreign);
            await db.HashSetAsync(otherClaim, "rt:" + Group, ClosedClaim);
            time.Advance(InventoryMoverStatus.ReuseFor);
            var unexpectedClaim = await SettledAsync();
            unexpectedClaim.Approval.Should().BeNull();
            unexpectedClaim.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.destination_empty", "unowned_standard_keys"));
        }
        finally
        {
            await db.KeyDeleteAsync([foreign, receivingStream, unrelatedStream, names.State(Group), claim, otherClaim]);
        }

        Task<InstanceGateDecision> DecideAsync() => resume
            ? RecoverAsync(input, pending)
            : InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        Task<InstanceGateDecision> SettledAsync() => BackgroundInventory.GateSettledAsync(DecideAsync, decision => decision.Failures, () => inventory.GateInventoryFlight);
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
    public async Task Close_confirms_both_fleets_during_two_slow_inventory_scans()
    {
        var input = CloseInput(out var copied);
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var time = (ManualTimeProvider)input.Time;
        var options = CloseOptions with { CloseConfirm = TimeSpan.FromSeconds(8) };
        var samples = Channel.CreateUnbounded<bool>();
        var stalled = false;
        input = input with
        {
            Source = Side(input.Source, null) with { Inventory = SlowInventoryAsync },
            Destination = Side(input.Destination, copied),
        };

        var verdict = await InstanceMoveGates.BeforeCloseAsync(input, options, target, Ct);

        stalled.Should().BeFalse("both fleet samplers kept their timers through the scan");
        verdict.Failures.Should().BeEmpty();
        verdict.Approval.Should().NotBeNull();
        time.TimerCount.Should().Be(0);

        InstanceMoveGateSide Side(InstanceMoveGateSide side, StateRecord? state)
        {
            var flags = new FlagViews(options, time);
            return side with
            {
                ObserveCloseFlags = (_, _) =>
                {
                    _ = Sample();
                    samples.Writer.TryWrite(true);
                    return Task.CompletedTask;
                },
                ReadView = (_, _) => Task.FromResult(new InstanceSideView(state, input.Start.Advertised, TimeSpan.FromDays(1), Sample())),
            };

            FlagVerdict Sample() => flags.Sample(Group, input.Start.Advertised, 4, 5, requireContinuousSamples: true);
        }

        async Task<(InstanceInventory, bool)> SlowInventoryAsync(long? _, GateInventoryRead request, CancellationToken ct)
        {
            for (var tick = 0; tick <= 4; tick++)
            {
                // Each sampler waits on a fake timer, so a missing timer fails here instead of waiting for a sample that never comes.
                if (time.TimerCount < 2)
                {
                    stalled = true;
                    break;
                }

                await samples.Reader.ReadAsync(ct);
                await samples.Reader.ReadAsync(ct);
                if (tick < 4)
                {
                    time.Advance(options.AdvertFresh / 3);
                }
            }

            return (Inventory(), !request.Refresh);
        }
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
    public async Task The_canary_soak_does_not_bound_the_approval_before_advert_freshness()
    {
        var input = CloseInput(out var copied);
        var now = input.Time.GetUtcNow();
        var retiredAt = now.AddSeconds(-1);
        var soak = TimeSpan.FromSeconds(2);
        var options = CloseOptions with { CloseDelay = soak };
        input = input with { ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(Canary(copied, retiredAt, input.Time)) };
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };

        var verdict = await InstanceMoveGates.BeforeCloseAsync(input, options, target, Ct);

        verdict.Failures.Should().BeEmpty();
        verdict.Approval!.ExpiresAt.Should().Be(retiredAt + options.AdvertFresh);
    }

    [Fact]
    public async Task A_leader_clock_step_back_after_a_flag_sample_cannot_keep_an_aged_advert_fresh()
    {
        var input = CloseInput(out var copied);
        var time = (ManualTimeProvider)input.Time;
        var aged = input.Start.Advertised.Select(node => node with { Age = CloseOptions.AdvertFresh - TimeSpan.FromSeconds(2) }).ToArray();
        var stepped = false;
        input = input with
        {
            Source = input.Source with
            {
                ReadView = (_, _) =>
                {
                    if (!stepped)
                    {
                        // The sample time is taken before this read. Five seconds pass on both clocks, then the wall clock steps back five seconds.
                        stepped = true;
                        time.Advance(TimeSpan.FromSeconds(5));
                        time.JumpWall(TimeSpan.FromSeconds(-5));
                    }

                    return Task.FromResult(new InstanceSideView(copied, aged, input.Start.ViewStable));
                },
            },
        };
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };

        var verdict = await InstanceMoveGates.BeforeCloseAsync(input, CloseOptions, target, Ct);

        stepped.Should().BeTrue();
        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().Contain(failure => failure.Gate == KeyMoveGateIds.StartNodeList && failure.Reason.EndsWith(":stale_evidence", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_leader_clock_step_back_after_the_canary_cannot_lengthen_the_approval(bool beforeTheGate)
    {
        var input = CloseInput(out var copied);
        var time = (ManualTimeProvider)input.Time;
        var early = beforeTheGate ? StepBackAfterCanary() : null;
        input = input with { ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(early ?? StepBackAfterCanary()) };
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };

        var verdict = await InstanceMoveGates.BeforeCloseAsync(input, CloseOptions, target, Ct);

        verdict.Approval.Should().NotBeNull();
        verdict.Approval!.Remaining().Should().BeLessThanOrEqualTo(CloseOptions.AdvertFresh - TimeSpan.FromSeconds(5));

        InstanceCanaryEvidence StepBackAfterCanary()
        {
            var canary = Canary(copied, time.GetUtcNow(), time);

            // Five seconds pass on both clocks, then the wall clock steps back five seconds.
            time.Advance(TimeSpan.FromSeconds(5));
            time.JumpWall(TimeSpan.FromSeconds(-5));
            return canary;
        }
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

    [Fact]
    public async Task Start_refuses_a_source_that_enforces_slots_since_the_host_placed_its_untagged_records()
    {
        var input = Ready();
        var prior = input.Start.State with { Direction = "none" };
        input = WithViews(input with { Start = input.Start with { State = prior }, SourceControlSplit = true });

        var verdict = await InstanceMoveGates.BeforeStartAsync(input, PlannerKit.Defaults, Ct, TwoServerKit.Target(prior));

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.capabilities", "src:slots_enforced_with_untagged_prefix"));

        // The start check before the claim has no target, and refuses too, so no claim is taken.
        var beforeClaim = await InstanceMoveGates.BeforeStartAsync(input, PlannerKit.Defaults, Ct);
        beforeClaim.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.capabilities", "src:slots_enforced_with_untagged_prefix"));
    }

    [Theory]
    [InlineData("app:", false, false)]
    [InlineData("app:", true, true)]
    [InlineData("{app}:", true, false)]
    [InlineData("", true, true)]
    [InlineData("app{}:", true, true)]
    [InlineData("app{", true, true)]
    public void A_refreshed_source_that_enforces_slots_splits_the_control_records_of_an_untagged_prefix(string prefix, bool slotEnforced, bool splits)
    {
        var capabilities = Ready().Source.Capabilities! with { SlotEnforced = slotEnforced };

        InstanceGateInputs.SplitsControl(new MoveKeyNames(prefix, "lib:", cluster: false), capabilities).Should().Be(splits);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(-1)]
    [InlineData(6)]
    public async Task Start_refuses_without_a_clock_bound_that_fits_the_approval_window(int? seconds)
    {
        var input = Ready();
        var prior = input.Start.State with { Direction = "none" };
        input = WithViews(input with
        {
            Start = input.Start with { State = prior },
            DestinationClockRegressionBound = seconds is { } bound ? TimeSpan.FromSeconds(bound) : null,
        });

        var verdict = await InstanceMoveGates.BeforeStartAsync(input, PlannerKit.Defaults, Ct, TwoServerKit.Target(prior));

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().ContainSingle().Which.Reason.Should().Be(
            seconds == 6 ? "gate_evidence_expired" : "dst:destination_clock_regression_bound_required");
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
            Start = input.Start with { State = prior, Advertised = [advert], Fresh = [advert], Facts = new FakeGroupFacts { NoOrigin = prior.State == KeyMoveStates.Switching } },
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
