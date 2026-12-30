using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The writer programs of every state (WProg in Mv4.tla), each asserted by its end image on both instances and by a read of that state.
public sealed partial class InstancePromotionTests
{
    private const string DoneSwept = "swept";
    private const string OldFence = "f0";

    private static readonly InstanceMoveCacheRequirements OriginBacked = new("origin");
    private static readonly InstanceMoveCacheRequirements NoOriginCache = new("no-origin", Durable: true, NoOrigin: true);

    public static TheoryData<bool, string, bool, bool> ForwardWrites
    {
        get
        {
            var data = new TheoryData<bool, string, bool, bool>();
            foreach (var scripts in new[] { true, false })
            {
                foreach (var stage in new[] { KeyMoveStates.Off, KeyMoveStates.Preparing, KeyMoveStates.Switching, KeyMoveStates.Copying, KeyMoveStates.Copied, KeyMoveStates.Done, DoneSwept })
                {
                    data.Add(scripts, stage, false, false);
                    data.Add(scripts, stage, false, true);
                }

                foreach (var stage in new[] { KeyMoveStates.Copying, KeyMoveStates.Copied })
                {
                    data.Add(scripts, stage, true, false);
                    data.Add(scripts, stage, true, true);
                }
            }

            return data;
        }
    }

    [Theory]
    [MemberData(nameof(ForwardWrites))]
    public async Task A_forward_write_runs_the_program_of_its_state_and_a_read_returns_it(bool scripts, string stage, bool noOrigin, bool delete)
    {
        await using var kit = await OpenAsync(scripts);
        var state = At((await kit.ReadStateAsync())!, stage);
        var logical = kit.LibraryPrefix + "forward-write";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawSrc.StringSetAsync(l.Effect.Data, "v0");
        await kit.RawDst.StringSetAsync(n.Effect.Fence, OldFence);
        var written = delete ? RedisValue.Null : (RedisValue)"v1";

        var result = await Writer(kit).WriteAsync(kit.Group, logical, noOrigin ? NoOriginCache : OriginBacked, state, written, MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(InstanceWriteResult.Applied);
        var oneSourceCopy = stage is KeyMoveStates.Off or KeyMoveStates.Preparing or KeyMoveStates.Switching;
        var sourceLeft = stage == DoneSwept ? (RedisValue)"v0" : RedisValue.Null;
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be(oneSourceCopy ? written : sourceLeft);
        (await kit.RawDst.StringGetAsync(n.Effect.Data)).Should().Be(oneSourceCopy ? RedisValue.Null : written);
        if (stage is KeyMoveStates.Copying or KeyMoveStates.Copied)
        {
            // The program ends on the destination under a new fence, and each side's token is witnessed on the other.
            (await kit.RawDst.StringGetAsync(n.Effect.Fence)).Should().NotBe((RedisValue)OldFence).And.NotBe(RedisValue.Null);
            (await kit.RawDst.KeyExistsAsync(n.Effect.Marker)).Should().BeFalse();
            await ShouldWitnessEachOtherAsync(kit, l, n);
            (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(written);
        }
        else
        {
            (await kit.RawSrc.SetLengthAsync(l.Effect.Tokens)).Should().Be(0);
            (await kit.RawDst.SetLengthAsync(n.Effect.Tokens)).Should().Be(0);
        }
    }

    [Theory]
    [InlineData(true, KeyMoveStates.Preparing, false)]
    [InlineData(true, KeyMoveStates.Preparing, true)]
    [InlineData(true, KeyMoveStates.Copying, false)]
    [InlineData(true, KeyMoveStates.Copying, true)]
    [InlineData(true, KeyMoveStates.Copied, false)]
    [InlineData(false, KeyMoveStates.Preparing, false)]
    [InlineData(false, KeyMoveStates.Copying, false)]
    [InlineData(false, KeyMoveStates.Copying, true)]
    public async Task A_reverse_write_runs_the_program_of_its_state_and_a_read_returns_it(bool scripts, string stage, bool delete)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())! with { State = stage };
        var logical = kit.LibraryPrefix + "reverse-write";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, "v0");
        await kit.RawSrc.StringSetAsync(l.Effect.Data, "v0");
        await kit.RawSrc.StringSetAsync(l.Effect.Fence, OldFence);
        var written = delete ? RedisValue.Null : (RedisValue)"v1";

        var result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, written, MoveScripts.NoExpiry, Ct);

        // Returning writes the destination and deletes the source copy; the reverse two-copy states delete the destination copy and end on the source.
        using var scope = new AssertionScope();
        result.Should().Be(InstanceWriteResult.Applied);
        var returning = stage == KeyMoveStates.Preparing;
        (await kit.RawDst.StringGetAsync(n.Effect.Data)).Should().Be(returning ? written : RedisValue.Null);
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be(returning ? RedisValue.Null : written);
        (await kit.RawSrc.StringGetAsync(l.Effect.Fence)).Should().NotBe((RedisValue)OldFence).And.NotBe(RedisValue.Null);
        await ShouldWitnessEachOtherAsync(kit, l, n);
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(written);
    }

    [Theory]
    [InlineData(KeyMoveStates.Switching, "fwd", "no-origin", "", false, nameof(InstanceWriteOutcome.Closed), InstanceWriteResult.StateCloses)]
    [InlineData(KeyMoveStates.Switching, "fwd", "no-origin", "", true, nameof(InstanceWriteOutcome.Closed), InstanceWriteResult.StateCloses)]
    [InlineData(KeyMoveStates.Preparing, "rev", "no-origin", "", false, nameof(InstanceWriteOutcome.Closed), InstanceWriteResult.StateCloses)]
    [InlineData(KeyMoveStates.Copying, "fwd", "no-origin", "failure", false, nameof(InstanceWriteOutcome.Closed), InstanceWriteResult.NoOriginHold)]
    [InlineData(KeyMoveStates.Copied, "fwd", "no-origin", "failure", true, nameof(InstanceWriteOutcome.Closed), InstanceWriteResult.NoOriginHold)]
    [InlineData(KeyMoveStates.Copying, "fwd", "no-origin-default-tier", "", false, nameof(InstanceWriteOutcome.Closed), InstanceWriteResult.UnsupportedCache)]
    [InlineData(KeyMoveStates.Preparing, "fwd", "at-most-once", "", false, nameof(InstanceWriteOutcome.Closed), InstanceWriteResult.UnsupportedCache)]
    [InlineData(KeyMoveStates.Copying, "rev", "hard-expiry", "", true, nameof(InstanceWriteOutcome.Closed), InstanceWriteResult.UnsupportedCache)]
    [InlineData(KeyMoveStates.Copying, "fwd", "pending", "", false, nameof(InstanceWriteOutcome.NotSent), InstanceWriteResult.StatePending)]
    public async Task A_write_the_state_or_the_cache_closes_sends_nothing(string stage, string direction, string cache, string hold, bool delete, string outcome, string reason)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = stage, Direction = direction, HoldAuto = hold, Durable = cache != "pending" };
        var logical = kit.LibraryPrefix + "closed-write";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawSrc.StringSetAsync(l.Effect.Data, "v0");
        var requirements = cache switch
        {
            "no-origin" => NoOriginCache,
            "no-origin-default-tier" => new InstanceMoveCacheRequirements("no-origin", NoOrigin: true),
            "at-most-once" => new InstanceMoveCacheRequirements("lease", AtMostOnce: true),
            "hard-expiry" => new InstanceMoveCacheRequirements("token", Durable: true, HardExpiry: true),
            _ => OriginBacked,
        };

        var result = await Writer(kit).WriteAsync(kit.Group, logical, requirements, state, delete ? RedisValue.Null : "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(Enum.Parse<InstanceWriteOutcome>(outcome), reason));
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)"v0");
        (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
        (await kit.RawSrc.SetLengthAsync(l.Effect.Tokens)).Should().Be(0);
        (await kit.RawDst.SetLengthAsync(n.Effect.Tokens)).Should().Be(0);
    }

    [Theory]
    [InlineData(KeyMoveStates.Off)]
    [InlineData(KeyMoveStates.Done)]
    [InlineData(DoneSwept)]
    public async Task A_one_copy_state_runs_its_write_for_any_cache_because_no_move_runs(string stage)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = At((await kit.ReadStateAsync())!, stage);
        var logical = kit.LibraryPrefix + "one-copy-write";
        var unsupported = new InstanceMoveCacheRequirements("no-origin", NoOrigin: true);

        (await Writer(kit, noWait: true).WriteAsync(kit.Group, logical, unsupported, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);

        var written = stage == KeyMoveStates.Off ? kit.RawSrc.StringGetAsync(L(kit, logical)) : kit.RawDst.StringGetAsync(N(kit, logical));
        (await written).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(KeyMoveStates.Copying, "fwd", "no-origin")]
    [InlineData(KeyMoveStates.Preparing, "fwd", "at-most-once")]
    [InlineData(KeyMoveStates.Copying, "rev", "at-most-once")]
    public async Task A_cache_that_cannot_take_a_miss_is_closed_without_a_replica_wait_and_waits_after_each_effect_with_one(string stage, string direction, string cache)
    {
        await using var kit = await OpenAsync(scripts: true, reverse: direction == "rev");
        var state = (await kit.ReadStateAsync())! with { State = stage };
        var logical = kit.LibraryPrefix + "replica-wait";
        var requirements = cache == "no-origin" ? NoOriginCache : new InstanceMoveCacheRequirements("lease", Durable: true, AtMostOnce: true);
        var waited = new List<RecordSide>();
        var withWait = new InstanceWriter(Witness(kit), Breaker(kit), TimeSpan.FromHours(1), new ReplicaWaitHook((side, _, _) =>
        {
            waited.Add(side);
            return Task.FromResult(true);
        }));

        var closed = await Writer(kit, noWait: true).WriteAsync(kit.Group, logical, requirements, state, "v1", MoveScripts.NoExpiry, Ct);
        var applied = await withWait.WriteAsync(kit.Group, logical, requirements, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        closed.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.ReplicaWaitRequired));
        applied.Should().Be(InstanceWriteResult.Applied);
        // Preparing waits after its source write. The no-origin write and the reverse write both start on the destination.
        waited.Should().Equal(stage == KeyMoveStates.Preparing ? [RecordSide.Src] : [RecordSide.Dst, RecordSide.Src]);
    }

    private static StateRecord At(StateRecord copying, string stage) => stage == DoneSwept
        ? copying with { State = KeyMoveStates.Done, Swept = copying.Id }
        : copying with { State = stage };

    // A writer with a replica wait that returns at once, so durable no-origin caches are admitted; a test that needs none passes noWait.
    private static InstanceWriter Writer(
        TwoServerKit kit, IDatabase? src = null, IDatabase? dst = null, InstanceSourceBreaker? breaker = null, Action<string, string, RecordSide>? report = null, bool noWait = false, Action<KeyMoveAlert>? alert = null) =>
        new(Witness(kit, src, dst, report), breaker ?? Breaker(kit), TimeSpan.FromHours(1), noWait ? null : new ReplicaWaitHook((_, _, _) => Task.FromResult(true)), alert);

    private static InstanceSourceBreaker Breaker(TwoServerKit kit, int failures = 20) =>
        new(new InstanceSourceBreakerOptions { SrcDownBreaker = failures }, kit.Time, _ => Task.CompletedTask);

    private static async Task ShouldWitnessEachOtherAsync(TwoServerKit kit, InstanceKeyRecords l, InstanceKeyRecords n)
    {
        var sourceToken = (await kit.RawSrc.SetMembersAsync(l.Effect.Tokens)).Should().ContainSingle().Which;
        (await kit.RawDst.SetContainsAsync(n.PeerWitnesses, sourceToken)).Should().BeTrue();
        var destinationToken = (await kit.RawDst.SetMembersAsync(n.Effect.Tokens)).Should().ContainSingle().Which;
        (await kit.RawSrc.SetContainsAsync(l.PeerWitnesses, destinationToken)).Should().BeTrue();
    }
}
