using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Durable writes: a replica wait after every effect while the move runs, and an unknown result when it does not confirm.
public sealed partial class InstancePromotionTests
{
    private static readonly InstanceMoveCacheRequirements DurableCache = new("durable", Durable: true);

    [Theory]
    [InlineData(KeyMoveStates.Preparing, "fwd", false)]
    [InlineData(KeyMoveStates.Copying, "fwd", false)]
    [InlineData(KeyMoveStates.Copying, "fwd", true)]
    [InlineData(KeyMoveStates.Done, "fwd", false)]
    [InlineData(KeyMoveStates.Copying, "rev", false)]
    [InlineData(KeyMoveStates.Copying, "rev", true)]
    public async Task A_durable_write_whose_replica_wait_does_not_confirm_ends_unknown_with_its_effect_never_witnessed(string stage, string direction, bool noOrigin)
    {
        await using var kit = await OpenAsync(scripts: true, reverse: direction == "rev");
        var state = (await kit.ReadStateAsync())! with { State = stage };
        var logical = kit.LibraryPrefix + "durable-unconfirmed";
        var waited = new List<RecordSide>();
        var writer = new InstanceWriter(Witness(kit), Breaker(kit), TimeSpan.FromHours(1), new ReplicaWaitHook((side, _, _) =>
        {
            waited.Add(side);
            return Task.FromResult(false);
        }));

        var result = await writer.WriteAsync(kit.Group, logical, noOrigin ? NoOriginCache : DurableCache, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ReplicaUnconfirmed));
        waited.Should().ContainSingle();
        var first = waited[0];
        var peer = first == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;
        (await Raw(kit, peer).SetLengthAsync(Records(kit, peer, logical).PeerWitnesses)).Should().Be(0, "an unconfirmed effect is given up before WIT");
    }

    [Theory]
    [InlineData(false, false, false, false, true, false)]
    [InlineData(true, true, false, false, true, false)]
    [InlineData(true, false, false, false, false, false)]
    [InlineData(true, false, false, true, true, true)]
    [InlineData(false, true, true, false, false, false)]
    [InlineData(false, true, true, true, true, true)]
    public async Task A_write_during_the_move_needs_the_durable_tier_only_for_a_cache_that_must_keep_its_data(bool noOrigin, bool acceptRefill, bool atMostOnce, bool durable, bool sent, bool waits)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying };
        var logical = kit.LibraryPrefix + "kept-or-refilled";
        // The registration marks an at-most-once cache as having no origin too.
        var cache = new InstanceMoveCacheRequirements("cache", durable, noOrigin || atMostOnce, atMostOnce, AcceptRefill: acceptRefill);
        var waited = new List<RecordSide>();
        var writer = new InstanceWriter(Witness(kit), Breaker(kit), TimeSpan.FromHours(1), new ReplicaWaitHook((side, _, _) =>
        {
            waited.Add(side);
            return Task.FromResult(true);
        }));

        var result = await writer.WriteAsync(kit.Group, logical, cache, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(sent ? InstanceWriteResult.Applied : new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.UnsupportedCache));
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().Be(sent);
        (waited.Count > 0).Should().Be(waits);
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing, "src", false)]
    [InlineData(KeyMoveStates.Preparing, "dst", true)]
    [InlineData(KeyMoveStates.Copying, "dst", false)]
    [InlineData(KeyMoveStates.Done, "src", false)]
    public async Task A_durable_write_to_a_side_whose_wait_is_known_to_fail_sends_no_effect(string stage, string failing, bool applied)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = stage };
        var logical = kit.LibraryPrefix + "durable-known-failing";
        var waited = new List<RecordSide>();
        var failingSide = failing == "src" ? RecordSide.Src : RecordSide.Dst;
        var writer = new InstanceWriter(Witness(kit), Breaker(kit), TimeSpan.FromHours(1), new ReplicaWaitHook(
            (side, _, _) =>
            {
                waited.Add(side);
                return Task.FromResult(true);
            },
            side => side == failingSide));

        var result = await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        if (applied)
        {
            // A source write before the copy waits on the source only, so a failing destination does not stop it.
            result.Should().Be(InstanceWriteResult.Applied);
            return;
        }

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ReplicaUnavailable));
        waited.Should().BeEmpty();
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Theory]
    [InlineData("src")]
    [InlineData("dst")]
    public async Task A_side_whose_wait_was_not_answered_at_the_start_takes_a_durable_write_after_the_recheck_time(string unanswered)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying };
        var logical = kit.LibraryPrefix + "durable-unanswered-at-start";
        var (src, dst) = (new WaitAnswers { Acknowledged = 1 }, new WaitAnswers { Acknowledged = 1 });
        var servers = unanswered == "src" ? src : dst;
        servers.Acknowledged = 0;
        var (writer, _) = await StartedDurableAsync(kit, src, dst);

        (await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v1", MoveScripts.NoExpiry, Ct))
            .Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ReplicaUnavailable));
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();

        servers.Acknowledged = 1;
        kit.Time.Advance(new InstanceDurableWaitOptions().Recheck);

        (await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v2", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v2");
    }

    [Fact]
    public async Task A_confirmed_probe_reopens_a_side_whose_wait_was_not_answered_at_the_start()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying };
        var logical = kit.LibraryPrefix + "durable-reopened";
        var servers = new WaitAnswers { Acknowledged = 0 };
        var (writer, wait) = await StartedDurableAsync(kit, servers, servers);
        servers.Acknowledged = 1;

        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            wait.Observe(new InstanceDurabilityReading(side, kit.Time.GetUtcNow(), true, true, null, null));
        }

        (await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
    }

    [Theory]
    [InlineData("src")]
    [InlineData("dst")]
    public async Task A_side_that_refused_wait_at_the_start_takes_a_durable_write_after_the_recheck_time(string refusing)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying };
        var logical = kit.LibraryPrefix + "durable-refused";
        var (src, dst) = (new WaitAnswers { Acknowledged = 1 }, new WaitAnswers { Acknowledged = 1 });
        var servers = refusing == "src" ? src : dst;
        servers.Refused = true;
        var (writer, _) = await StartedDurableAsync(kit, src, dst);
        var unavailable = new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ReplicaUnavailable);

        (await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(unavailable);
        servers.Refused = false;
        kit.Time.Advance(new InstanceDurableWaitOptions().Recheck);

        (await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v2", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v2");
    }

    [Theory]
    [InlineData("src")]
    [InlineData("dst")]
    public async Task A_confirmed_reading_of_the_leader_pass_reopens_a_stopped_side_before_the_recheck_time(string stopped)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying };
        var logical = kit.LibraryPrefix + "durable-probed";
        var (src, dst) = (new WaitAnswers { Acknowledged = 1 }, new WaitAnswers { Acknowledged = 1 });
        var servers = stopped == "src" ? src : dst;
        servers.Acknowledged = 0;
        var (writer, wait) = await StartedDurableAsync(kit, src, dst);
        servers.Acknowledged = 1;
        await using var pass = InstanceMovePassTests.DurablePass(kit, InstanceMovePassTests.Replicated(kit), readingTaken: wait.Observe);

        await pass.RunAsync(kit.Group, state, await InstanceMovePassTests.FenceAsync(kit), Ct);

        (await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
    }

    [Theory]
    [InlineData("src")]
    [InlineData("dst")]
    public async Task A_failed_reading_of_the_leader_pass_refuses_the_next_durable_write_before_its_effect(string failing)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying };
        var logical = kit.LibraryPrefix + "durable-probe-failed";
        var answers = new WaitAnswers { Acknowledged = 1 };
        var (writer, wait) = await StartedDurableAsync(kit, answers, answers);
        var (src, dst) = (InstanceMovePassTests.Replicated(kit, RecordSide.Src), InstanceMovePassTests.Replicated(kit));
        (failing == "src" ? src : dst).Wait = (_, _) => 0;
        await using var pass = InstanceMovePassTests.DurablePass(kit, dst, src, readingTaken: wait.Observe);

        await pass.RunAsync(kit.Group, state, await InstanceMovePassTests.FenceAsync(kit), Ct);
        var result = await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ReplicaUnavailable));
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Fact]
    public async Task A_wait_that_the_connection_has_disabled_leaves_a_durable_write_unconfirmed()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying };
        var logical = kit.LibraryPrefix + "durable-disabled";
        var servers = new WaitAnswers { Disabled = true };
        var (writer, _) = await StartedDurableAsync(kit, servers, servers);
        kit.Time.Advance(new InstanceDurableWaitOptions().Recheck);

        var result = await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ReplicaUnconfirmed));
    }

    [Fact]
    public async Task A_durable_write_in_done_before_the_sweep_waits_after_the_source_delete_and_after_the_destination_write()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Done };
        var logical = kit.LibraryPrefix + "durable-swept";
        var waited = new List<RecordSide>();
        var writer = new InstanceWriter(Witness(kit), Breaker(kit), TimeSpan.FromHours(1), new ReplicaWaitHook((side, _, _) =>
        {
            waited.Add(side);
            return Task.FromResult(side == RecordSide.Src);
        }));

        var result = await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ReplicaUnconfirmed));
        waited.Should().Equal(RecordSide.Src, RecordSide.Dst);
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(KeyMoveStates.Off)]
    [InlineData(DoneSwept)]
    public async Task A_durable_write_while_the_cache_lives_on_one_server_waits_for_no_replica(string stage)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = At((await kit.ReadStateAsync())!, stage);
        var logical = kit.LibraryPrefix + "durable-one-server";
        var waited = new List<RecordSide>();
        var writer = new InstanceWriter(Witness(kit), Breaker(kit), TimeSpan.FromHours(1), new ReplicaWaitHook((side, _, _) =>
        {
            waited.Add(side);
            return Task.FromResult(false);
        }));

        (await writer.WriteAsync(kit.Group, logical, DurableCache, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        waited.Should().BeEmpty();
    }

    [Theory]
    [InlineData("fwd", false, "failure:dst:rolled")]
    [InlineData("fwd", true, "failure:src:rolled")]
    [InlineData("rev", false, "failure:dst:rolled")]
    public async Task A_no_origin_write_under_the_hold_of_a_rolled_copy_is_closed_and_reads_nothing(string direction, bool delete, string hold)
    {
        await using var kit = await OpenAsync(scripts: true, reverse: direction == "rev");
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying, HoldAuto = hold };
        var logical = kit.LibraryPrefix + "no-origin-rolled";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        var calls = 0;
        var src = InterceptingProxy.Wrap(kit.RawSrc, (_, _) =>
        {
            Interlocked.Increment(ref calls);
            return InterceptingProxy.Proceed;
        });
        var dst = InterceptingProxy.Wrap(kit.RawDst, (_, _) =>
        {
            Interlocked.Increment(ref calls);
            return InterceptingProxy.Proceed;
        });

        var result = await Writer(kit, src, dst).WriteAsync(kit.Group, logical, NoOriginCache, state, delete ? RedisValue.Null : (RedisValue)"v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.NoOriginHold));
        calls.Should().Be(0, "the leader's hold in the adopted state is the rolled flag: no server is read");
        (await kit.RawDst.SetLengthAsync(n.Effect.Tokens)).Should().Be(0);
        (await kit.RawSrc.SetLengthAsync(l.Effect.Tokens)).Should().Be(0);
    }

    [Fact]
    public async Task An_origin_backed_write_still_runs_under_the_hold_of_a_rolled_copy()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying, HoldAuto = "failure:src:rolled" };
        var logical = kit.LibraryPrefix + "origin-rolled";

        (await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
    }

    // Probes both servers as a host does at its start, and writes with the durable wait built from what the probe learned.
    private static async Task<(InstanceWriter Writer, InstanceDurableWait Wait)> StartedDurableAsync(TwoServerKit kit, WaitAnswers srcServer, WaitAnswers dstServer)
    {
        var (src, dst) = (srcServer.On(kit.RawSrc), dstServer.On(kit.RawDst));
        Task<SideCapabilities> ProbeAsync(IDatabase database) =>
            SideProbe.ProbeAsync(database, kit.LibraryPrefix, kit.LibraryPrefix + "*", scanBudget: null, unlistedWait: new UnlistedWait(database), cancellationToken: Ct);
        var placement = new MovePlacement(kit.Views, TwoServerKit.App, kit.LibraryPrefix, await ProbeAsync(src), await ProbeAsync(dst), dstCluster: false);
        var wait = placement.DurableWait(
            new InstanceDurableWaitOptions { Retries = 0 }, kit.Time, side => new MoveScripts(side == RecordSide.Src ? src : dst, true, kit.DstCapabilities.Version), kit.Views.Changes);
        return (new InstanceWriter(Witness(kit), Breaker(kit), TimeSpan.FromHours(1), wait), wait);
    }

    // What every WAIT on the wrapped servers answers, so the test does not depend on the replicas the servers have.
    private sealed class WaitAnswers
    {
        public long Acknowledged { get; set; }

        public bool Refused { get; set; }

        public bool Disabled { get; set; }

        public IDatabase On(IDatabase real)
        {
            var multiplexer = InterceptingProxy.Wrap(real.Multiplexer, (method, args) =>
                method.Name == nameof(IConnectionMultiplexer.GetServer) && args is [System.Net.EndPoint endpoint, ..]
                    ? Server(real.Multiplexer.GetServer(endpoint))
                    : InterceptingProxy.Proceed);
            return InterceptingProxy.Wrap(real, (method, _) => method.Name == "get_Multiplexer" ? multiplexer : InterceptingProxy.Proceed);
        }

        private IServer Server(IServer real) => InterceptingProxy.Wrap(real, (method, args) =>
            method.Name == nameof(IServer.ExecuteAsync) && args is ["WAIT", ..]
                ? Disabled
                    ? Task.FromException<RedisResult>(new RedisCommandException("This operation has been disabled in the command-map and cannot be used: WAIT"))
                    : Refused
                    ? Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'wait' command"))
                    : Task.FromResult(RedisResult.Create((RedisValue)Acknowledged))
                : InterceptingProxy.Proceed);
    }
}
