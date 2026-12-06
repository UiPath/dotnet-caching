using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class RouterClaimTopologyTests(TwoServerFixture fixture)
{
    [Theory]
    [InlineData(true, ClaimGrammar.Idle)]
    [InlineData(false, ClaimGrammar.Idle)]
    [InlineData(true, ClaimGrammar.Pending)]
    [InlineData(false, ClaimGrammar.Pending)]
    [InlineData(true, ClaimGrammar.Open)]
    [InlineData(false, ClaimGrammar.Open)]
    public async Task Recovery_restores_the_durable_router_claim_over_an_older_idle_only(bool source, string survivingStatus)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var initial = await kit.SeedAsync();
        var (here, _, _, _) = Claims(kit, source);
        var field = "rt:" + kit.Group;
        var previous = MoveScripts.NewNonce();
        (await here.PendAsync(field, previous, "rt", string.Empty)).Should().Be(ClaimCodes.Done);
        (await here.IdleAsync(field, previous, confirm: false)).Code.Should().Be(ClaimCodes.Done);
        var oldIdle = await here.ReadFieldAsync(field, ct);
        oldIdle.Should().Be($"idle|{previous}|rt|");
        var (claim, _, fence, token) = await RouterAsync(kit, source, ct);
        (await claim.PendAsync(kit.Group, token, "rt", fence, ct)).Should().Be(ClaimOutcome.Done);
        (await claim.OpenAsync(kit.Group, token, restore: false, fence, ct)).Should().Be(ClaimOutcome.Done);
        var target = TwoServerKit.Target(initial) with { Claim = token, Move = "rt" };
        (await kit.RunAsync(initial, target)).Outcome.Should().Be(TransitionOutcome.Completed);

        var side = source ? RecordSide.Src : RecordSide.Dst;
        var db = source ? kit.RawSrc : kit.RawDst;
        var surviving = survivingStatus == ClaimGrammar.Idle ? oldIdle : $"{survivingStatus}|{previous}|rt|";
        kit.Generations.Change(side);
        await db.HashSetAsync(here.Key, field, surviving);

        var outcome = await claim.RefreshAsync(kit.Group, await kit.ReadStateAsync(), fence, ct);

        outcome.Should().Be(survivingStatus == ClaimGrammar.Idle ? ClaimOutcome.Done : ClaimOutcome.Refused);
        (await here.ReadFieldAsync(field, ct)).Should().Be(survivingStatus == ClaimGrammar.Idle ? $"open|{token}|rt|" : surviving);
    }

    [Fact]
    public async Task A_router_move_requiring_guarded_activation_refuses_before_claim_or_transit_with_eval_disabled()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var endpoint = TwoServerFixture.Dst!;
        var ct = TestContext.Current.CancellationToken;
        await using var redis = new RedisContainerFixture();
        await redis.InitializeAsync(endpoint, static async config => await ConnectionMultiplexer.ConnectAsync(config));
        await using var driverKit = await DriverKit.CreateAsync(redis, useScripts: false);
        await driverKit.SetLeaseFenceAsync();
        driverKit.Facts.Claims = true;
        await driverKit.PrepareAsync();
        var initial = await driverKit.StateAsync();
        await using var connection = await ConnectionMultiplexer.ConnectAsync($"{endpoint},allowAdmin=true");
        var node = new KeyMoveNode(Setup(kit) with { RouterClaimTopology = (kit.Conns, RecordSide.Dst) }, kit.Time);
        var state = driverKit.Kit;
        var claim = node.WireClaim(state.Db, state.Names, state.Scripts, redis.ServerVersion, connection, string.Empty);

        await driverKit.CreateDriver(claim).StepAsync(driverKit.Group, ct);

        var stored = await driverKit.StateAsync();
        stored.Id.Should().Be(initial.Id);
        stored.Field(StateFields.PendToken).Should().BeEmpty();
        stored.Field(StateFields.CommitBegun).Should().BeEmpty();
        stored.Field(StateFields.Blocked).Should().Be("start_blocked:start.claim_available:guarded_activation_unavailable");
        (await kit.RawDst.HashExistsAsync(kit.Placement.Claim(RecordSide.Dst).Key, "rt:" + driverKit.Group)).Should().BeFalse();
    }

    [Fact]
    public async Task An_instance_registered_router_cannot_start_without_remote_claim_evidence()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        using var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(kit.RawDst);
        connector.Version.Returns(kit.DstCapabilities.Version);
        var node = new KeyMoveNode(Setup(kit), kit.Time);

        try
        {
            var start = () => node.StartAsync(connector, string.Empty, null, null, TestContext.Current.CancellationToken);
            await start.Should().ThrowAsync<InvalidOperationException>().WithMessage("*claim topology*");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_production_router_claim_keeps_the_driver_off_while_the_remote_claim_survives(bool source)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var endpoint = source ? TwoServerFixture.Src! : TwoServerFixture.Dst!;
        await using var redis = new RedisContainerFixture();
        await redis.InitializeAsync(endpoint, static async config => await ConnectionMultiplexer.ConnectAsync(config));
        await using var driverKit = await DriverKit.CreateAsync(redis);
        await driverKit.SetLeaseFenceAsync();
        driverKit.Facts.Claims = true;
        await driverKit.PrepareAsync();
        await using var connection = await ConnectionMultiplexer.ConnectAsync($"{endpoint},allowAdmin=true");
        var (here, peer, field, remoteField) = Claims(kit, source);
        var token = MoveScripts.NewNonce();
        await here.OpenAsync(field, token, "inst", restore: true);
        await peer.OpenAsync(remoteField, token, "inst", restore: true);
        await here.DropAsync(field, $"open|{token}|inst|", "simulate the lost primary claim");

        var node = new KeyMoveNode(Setup(kit) with { RouterClaimTopology = (kit.Conns, side) }, kit.Time);
        var driverState = driverKit.Kit;
        var claim = node.WireClaim(driverState.Db, driverState.Names, driverState.Scripts, redis.ServerVersion, connection, source ? kit.SrcPrefix : string.Empty);
        var driver = driverKit.CreateDriver(claim);

        await driver.StepAsync(driverKit.Group, ct);
        var off = await driverKit.StateAsync();
        off.State.Should().Be(KeyMoveStates.Off);
        off.Field(StateFields.Blocked).Should().Be("start_blocked:start.claim_available:claim_held");

        await peer.DropAsync(remoteField, $"open|{token}|inst|", "release the survivor");
        await driver.StepAsync(driverKit.Group, ct);
        var preparing = await driverKit.StateAsync();
        preparing.State.Should().Be(KeyMoveStates.Preparing);
        preparing.Durable.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_local_promotion_after_open_blocks_router_publication(bool source)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var endpoint = source ? TwoServerFixture.Src! : TwoServerFixture.Dst!;
        await using var redis = new RedisContainerFixture();
        await redis.InitializeAsync(endpoint, static async config => await ConnectionMultiplexer.ConnectAsync(config));
        await using var driverKit = await DriverKit.CreateAsync(redis);
        await driverKit.SetLeaseFenceAsync();
        driverKit.Facts.Claims = true;
        await driverKit.PrepareAsync();
        await using var connection = await ConnectionMultiplexer.ConnectAsync($"{endpoint},allowAdmin=true");
        var db = source ? kit.RawSrc : kit.RawDst;
        var key = kit.Placement.Claim(side).Key;
        var field = "rt:" + driverKit.Group;
        var promoted = false;
        var promotedConnection = InterceptingProxy.Wrap<IConnectionMultiplexer>(connection, (method, args) =>
            method.Name == nameof(IConnectionMultiplexer.GetServer) && args is [System.Net.EndPoint server, ..]
                ? PromotionInfo(connection.GetServer(server), () => promoted)
                : InterceptingProxy.Proceed);
        var node = new KeyMoveNode(Setup(kit) with { RouterClaimTopology = (kit.Conns, side) }, kit.Time);
        var state = driverKit.Kit;
        var claim = node.WireClaim(state.Db, state.Names, state.Scripts, redis.ServerVersion, promotedConnection, source ? kit.SrcPrefix : string.Empty);
        var driver = driverKit.CreateDriver(claim);
        state.Topology.BeforeCommitMarker = () =>
        {
            if (!promoted && db.HashGet(key, field).ToString().StartsWith("open|", StringComparison.Ordinal))
            {
                db.HashDelete(key, field);
                promoted = true;
            }
        };

        await driver.StepAsync(driverKit.Group, ct);

        promoted.Should().BeTrue();
        (await driverKit.StateAsync()).Durable.Should().BeFalse();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task Lost_or_delayed_PEND_replies_retire_only_the_provisional_token_when_the_peer_blocks(bool source, bool delayed)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var (here, peer, _, remoteField) = Claims(kit, source);
        await peer.OpenAsync(remoteField, MoveScripts.NewNonce(), "inst", restore: true);
        var (claim, tokens, fence, token) = await RouterAsync(kit, source, ct);
        Func<Task>? deliver = null;
        if (delayed)
        {
            kit.DelayPend = send => deliver = send;
            (await claim.PendAsync(kit.Group, token, "rt", fence, ct)).Should().Be(ClaimOutcome.Failed);
            await deliver!();
        }
        else
        {
            kit.SrcPendCut = new TwoServerKit.Cut(source ? RecordSide.Src : RecordSide.Dst, "pend", TwoServerKit.CutMode.Lost, times: 1);
        }

        (await claim.PendAsync(kit.Group, token, "rt", fence, ct)).Should().Be(ClaimOutcome.Refused);
        (await here.ReadFieldAsync("rt:" + kit.Group, ct)).Should().Be($"idle|{token}|rt|");
        (await tokens.ReadAsync(kit.Group, ct)).Should().BeNull();
        (await here.PendAsync("rt:" + kit.Group, token, "rt", string.Empty)).Should().Be(ClaimCodes.TokenSpent);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_router_rechecks_PENDING_OPEN_and_the_marker_in_the_generations_that_supplied_the_claim(bool source)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var (here, peer, _, remoteField) = Claims(kit, source);
        var local = source ? RecordSide.Src : RecordSide.Dst;
        var remote = source ? RecordSide.Dst : RecordSide.Src;
        var (claim, _, fence, token) = await RouterAsync(kit, source, ct);
        kit.BeforeDstHashGetAll = () =>
        {
            kit.BeforeDstHashGetAll = null;
            kit.Generations.Change(remote);
        };
        (await claim.PendAsync(kit.Group, token, "rt", fence, ct)).Should().Be(ClaimOutcome.Failed);
        (await claim.PendAsync(kit.Group, token, "rt", fence, ct)).Should().Be(ClaimOutcome.Done);

        var peerToken = MoveScripts.NewNonce();
        await peer.OpenAsync(remoteField, peerToken, "inst", restore: true);
        (await claim.OpenAsync(kit.Group, token, false, fence, ct)).Should().Be(ClaimOutcome.Refused);
        (await here.ReadFieldAsync("rt:" + kit.Group, ct)).Should().Be($"pend|{token}|rt|");
        await peer.DropAsync(remoteField, $"open|{peerToken}|inst|", "release the survivor");

        (await claim.OpenAsync(kit.Group, token, false, fence, ct)).Should().Be(ClaimOutcome.Done);
        var localGeneration = (await kit.Generations.ReadAsync(local, ct))!.Value;
        var marker = new ConnectionProof(1, localGeneration.RunId, localGeneration.ReplicationId);
        (await claim.CommitGuardAsync(kit.Group, token, marker, ct)).Should().BeNull();
        kit.Generations.Change(remote);
        (await claim.CommitGuardAsync(kit.Group, token, marker, ct))!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await claim.OpenAsync(kit.Group, token, false, fence, ct)).Should().Be(ClaimOutcome.Done);
        (await claim.CommitGuardAsync(kit.Group, token, marker, ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_router_binds_publication_only_while_the_claim_shares_the_state_primary(bool source, bool split)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var (claim, _, fence, token) = await RouterAsync(kit, source, ct, splitPrimaries: split);
        var local = (await kit.Generations.ReadAsync(source ? RecordSide.Src : RecordSide.Dst, ct))!.Value;
        var marker = new ConnectionProof(1, local.RunId, local.ReplicationId);

        (await claim.CanBindPublicationAsync(kit.Group, ct)).Should().Be(!split);
        var guard = await claim.CommitGuardAsync(kit.Group, token, marker, ct);

        if (split)
        {
            guard!.Detail.Should().Be(KeyMoveGateIds.ClaimPrimarySplit);
        }
        else
        {
            (await claim.PendAsync(kit.Group, token, "rt", fence, ct)).Should().Be(ClaimOutcome.Done);
            (await claim.OpenAsync(kit.Group, token, false, fence, ct)).Should().Be(ClaimOutcome.Done);
            (await claim.CommitGuardAsync(kit.Group, token, marker, ct)).Should().BeNull();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_router_that_cannot_locate_the_state_primary_refuses_to_bind_publication(bool unreachable)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        var dst = kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities);
        var stateKey = kit.LibraryPrefix + "claim-state";
        var tokens = new StateAcquisitionTokens(new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version), kit.RawDst, _ => stateKey);
        var db = InterceptingProxy.Wrap<IDatabase>(kit.RawDst, (method, _) =>
            method.Name == nameof(IDatabase.IdentifyEndpointAsync)
                ? Task.FromException<System.Net.EndPoint?>(new TimeoutException("state primary unreachable"))
                : InterceptingProxy.Proceed);
        var evidence = new InstanceClaimEvidence(src, dst, kit.Generations);
        var claim = new RouterMoveClaim(dst, db, tokens, kit.Options, kit.Time, instance: (evidence, RecordSide.Dst), stateKey: unreachable ? _ => stateKey : null);

        (await claim.CanBindPublicationAsync(kit.Group, ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_router_refresh_retires_pending_after_the_first_abandon_idle_does_not_apply()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ct = TestContext.Current.CancellationToken;
        await using var redis = new RedisContainerFixture();
        await redis.InitializeAsync(TwoServerFixture.Dst!, static async config => await ConnectionMultiplexer.ConnectAsync(config));
        await using var dk = await DriverKit.CreateAsync(redis);
        await dk.SetLeaseFenceAsync();
        dk.Facts.Claims = true;
        var off = await dk.PrepareAsync();
        var node = new KeyMoveNode(Setup(kit) with { Groups = [new GroupRegistration(dk.Group, true, true)] }, kit.Time);
        var connection = InterceptingProxy.Wrap<IConnectionMultiplexer>(kit.DstMux, (method, _) =>
            method.Name == nameof(IConnectionMultiplexer.GetDatabase) ? kit.DstDb : InterceptingProxy.Proceed);
        var claim = node.WireClaim(dk.Kit.Db, dk.Kit.Names, dk.Kit.Scripts, redis.ServerVersion, connection, string.Empty)!;
        var token = (await claim.AcquireTokenAsync(dk.Group, dk.Fence, ct))!;
        (await claim.PendAsync(dk.Group, token, "rt", dk.Fence, ct)).Should().Be(ClaimOutcome.Done);
        var target = StateKit.TargetFrom(off, KeyMoveStates.Preparing, "fwd", 0) with { Claim = token };
        var options = new SequenceOptions(Fence: dk.Fence, BeforeCommit: _ => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck)));
        await dk.Kit.Sequence.RunAsync(dk.Group, StateKit.Expecting(off), target, options, ct);
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "claim", TwoServerKit.CutMode.Unsent, times: 1);
        kit.Cuts.Add(cut);
        dk.Fleet.All(n => n.Fl = 0);
        var driver = dk.CreateDriver(claim);

        (await driver.StepAsync(dk.Group, ct))!.Plan.Kind.Should().Be(StepKind.Abandon);
        (await dk.StateAsync()).Should().Match<StateRecord>(s => s.State == KeyMoveStates.Off && s.Durable && s.Claim == token);
        cut.Fired.Should().BeGreaterThan(0);
        cut.Lift();
        await driver.StepAsync(dk.Group, ct);

        (await dk.StateAsync()).Claim.Should().BeEmpty();
        (await claim.StatusAsync(dk.Group, token, ct)).Should().Be(ClaimStatus.Absent);
    }

    private static IServer PromotionInfo(IServer server, Func<bool> promoted) =>
        InterceptingProxy.Wrap(server, (method, args) =>
            promoted() && method.Name == nameof(IServer.ExecuteAsync) && args is ["INFO", ..]
                ? ShiftRunIdAsync(server)
                : InterceptingProxy.Proceed);

    private static async Task<RedisResult> ShiftRunIdAsync(IServer server)
    {
        var info = (string)(await server.ExecuteAsync("INFO"))!;
        var run = ConnectionProof.InfoField(info, "run_id:");
        return RedisResult.Create((RedisValue)info.Replace($"run_id:{run}", $"run_id:{run}#promoted", StringComparison.Ordinal));
    }

    private static KeyMoveSetup Setup(TwoServerKit kit) =>
        new(
            [new GroupRegistration(kit.Group, true, true, InstanceMove: true)],
            new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)),
            new FakeGroupFacts(),
            new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix),
            new FakeMoveClaim(),
            kit.LibraryPrefix)
        {
            RouterClaimKey = kit.Placement.Claim(RecordSide.Dst).Key.ToString(),
        };

    private static (ClaimStore Here, ClaimStore Peer, string Field, string RemoteField) Claims(TwoServerKit kit, bool source)
    {
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        var dst = kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities);
        var im = "im:" + kit.Group;
        var imd = "imd:" + kit.Group;
        return source ? (src, dst, im, imd) : (dst, src, imd, im);
    }

    private static async Task<(RouterMoveClaim Claim, StateAcquisitionTokens Tokens, LeaseFence Fence, string Token)> RouterAsync(
        TwoServerKit kit, bool source, CancellationToken cancellationToken, bool splitPrimaries = false)
    {
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        var dst = kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities);
        var db = source ? kit.RawSrc : kit.RawDst;
        var caps = source ? kit.SrcCapabilities : kit.DstCapabilities;
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var stateKey = kit.LibraryPrefix + "claim-state";
        var fence = new LeaseFence(kit.LibraryPrefix + "claim-lease", MoveScripts.NewNonce());
        var tokens = new StateAcquisitionTokens(new MoveScripts(db, true, caps.Version), db, _ => stateKey);
        await db.StringSetAsync(fence.Key, fence.Token);
        await db.HashSetAsync(stateKey, StateFields.Id, MoveScripts.NewNonce());
        var evidence = new InstanceClaimEvidence(src, dst, kit.Generations);

        // A split places the claim on the other server, as a cluster does when the claim and state slots have different owners.
        var store = source != splitPrimaries ? src : dst;
        var claim = new RouterMoveClaim(store, db, tokens, kit.Options, kit.Time, instance: (evidence, side), stateKey: _ => stateKey);
        var token = await claim.AcquireTokenAsync(kit.Group, fence, cancellationToken);
        token.Should().NotBeNull();
        return (claim, tokens, fence, token!);
    }
}
