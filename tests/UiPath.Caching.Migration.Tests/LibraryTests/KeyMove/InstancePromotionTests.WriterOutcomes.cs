using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Unknown and NotSent results of the writer programs, and a failover of either instance after an acknowledged write or delete.
public sealed partial class InstancePromotionTests
{
    // Destination calls of a forward origin-backed write: 1 WIT of the source delete, 2 BUMP, 3 CHK of the BUMP.
    // Destination calls of a no-origin write: 1 BUMP with the marker, 2 CHK, 3 WIT of the source delete, 4 UNMK.
    private const int WriterSourceWitnessCall = 1;
    private const int WriterBumpCall = 2;
    private const int WriterUnmarkCall = 4;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_refused_first_step_applies_nothing(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "refused-write";
        var l = Records(kit, RecordSide.Src, logical).Effect;
        await kit.RawSrc.StringSetAsync(l.Data, "v0");
        await kit.RawSrc.HashSetAsync(l.Control, StateFields.Id, "newer");

        var result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Outcome.Should().Be(InstanceWriteOutcome.NotSent);
        (await kit.RawSrc.StringGetAsync(l.Data)).Should().Be((RedisValue)"v0");
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true, WriterSourceWitnessCall)]
    [InlineData(false, WriterSourceWitnessCall)]
    [InlineData(true, WriterBumpCall)]
    [InlineData(false, WriterBumpCall)]
    public async Task A_destination_identity_that_moves_after_the_source_delete_leaves_the_write_unknown(bool scripts, int call)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "moved-identity";
        var n = Records(kit, RecordSide.Dst, logical).Effect;
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var cut = AtCall(kit.RawDst, call, before: () => kit.RawDst.HashSetAsync(n.Control, StateFields.Id, "newer"));

        var result = await Writer(kit, dst: cut).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        // The source copy is gone and the destination holds nothing: a miss, which the contract allows, and never a success.
        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(n.Data)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_destination_token_lost_before_its_check_is_unknown_and_reports_the_side(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "lost-token";
        var n = Records(kit, RecordSide.Dst, logical).Effect;
        var cut = AtCall(kit.RawDst, WriterBumpCall, after: () => kit.RawDst.KeyDeleteAsync([n.Data, n.Tokens]));
        var reported = new List<RecordSide>();

        var result = await Writer(kit, dst: cut, report: (_, _, side) => reported.Add(side)).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        reported.Should().Equal(RecordSide.Dst);
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(RedisValue.Null);
    }

    [Theory]
    [InlineData(true, KeyMoveStates.Preparing)]
    [InlineData(false, KeyMoveStates.Switching)]
    public async Task A_checked_source_write_whose_destination_identity_moved_is_unknown(bool scripts, string stage)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())! with { State = stage };
        var logical = kit.LibraryPrefix + "checked-source";
        await kit.RawDst.HashSetAsync(Records(kit, RecordSide.Dst, logical).Effect.Control, StateFields.Id, "newer");

        var result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.IdentityChanged));
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_no_origin_write_whose_marker_clear_is_refused_is_unknown_and_keeps_a_marker_its_write_proves(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "kept-marker";
        var n = Records(kit, RecordSide.Dst, logical).Effect;
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var cut = AtCall(kit.RawDst, WriterUnmarkCall, before: () => kit.RawDst.HashSetAsync(n.Control, StateFields.Id, "newer"));

        var result = await Writer(kit, dst: cut).WriteAsync(kit.Group, logical, NoOriginCache, state, "v1", MoveScripts.NoExpiry, Ct);

        // The marker left behind is the token of the destination write, so a cleanup can prove it.
        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.IdentityChanged));
        (await kit.RawDst.StringGetAsync(n.Data)).Should().Be((RedisValue)"v1");
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        var marker = await kit.RawDst.StringGetAsync(n.Marker);
        (await kit.RawDst.SetContainsAsync(n.Tokens, marker)).Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_unreachable_source_is_not_sent_and_its_breaker_stops_the_next_write(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "source-down";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var breaker = Breaker(kit, failures: 1);
        var down = InterceptingProxy.Wrap(kit.RawSrc, (method, _) => method.Name switch
        {
            nameof(IDatabase.ScriptEvaluateAsync) => Task.FromException<RedisResult>(NotSent()),
            nameof(IDatabase.CreateTransaction) => throw NotSent(),
            _ => InterceptingProxy.Proceed,
        });

        var first = await Writer(kit, src: down, breaker: breaker).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var second = await Writer(kit, breaker: breaker).WriteAsync(kit.Group, logical, NoOriginCache, state, "v2", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        first.Outcome.Should().Be(InstanceWriteOutcome.NotSent);
        breaker.State.Should().Be(SourceBreakerState.Open);
        second.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.SourceDown));
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v0");
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();

        static RedisConnectionException NotSent() => new(ConnectionFailureType.UnableToConnect, CommandFlags.None, "No connection is active/available to service this operation.");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_delete_whose_first_side_fails_over_reads_a_miss_and_never_the_older_copy(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "deleted-then-failover";
        var first = reverse ? RecordSide.Dst : RecordSide.Src;
        await Raw(kit, first).StringSetAsync(Records(kit, first, logical).Effect.Data, "v0");
        var beforeDelete = await ImageAsync(kit, first, logical);

        (await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, RedisValue.Null, MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        await beforeDelete();

        // The failover brings the older copy back without the delete's token, which the other instance holds as a witness.
        (await Raw(kit, first).StringGetAsync(Records(kit, first, logical).Effect.Data)).Should().Be((RedisValue)"v0");
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(RedisValue.Null);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_write_whose_last_side_fails_over_reads_a_miss_and_never_the_older_copy(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "written-then-failover";
        var last = reverse ? RecordSide.Src : RecordSide.Dst;
        await Raw(kit, last).StringSetAsync(Records(kit, last, logical).Effect.Data, "v0");
        var beforeWrite = await ImageAsync(kit, last, logical);

        (await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
        await beforeWrite();

        (await Raw(kit, last).StringGetAsync(Records(kit, last, logical).Effect.Data)).Should().Be((RedisValue)"v0");
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(RedisValue.Null);
    }
}
