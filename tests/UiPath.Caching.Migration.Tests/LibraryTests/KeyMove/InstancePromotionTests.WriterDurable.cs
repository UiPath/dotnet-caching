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
}
