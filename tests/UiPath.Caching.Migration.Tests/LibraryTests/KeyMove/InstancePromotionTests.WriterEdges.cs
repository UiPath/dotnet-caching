using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The writer at the token cap, against a source that takes a command and does not answer, and at the steps no other test reaches.
public sealed partial class InstancePromotionTests
{
    // Source calls of a forward origin-backed write: 1 the source delete, 2 its CHK. Source calls of a reverse write: 1 WIT, 2 BUMP, 3 CHK.
    private const int WriterSourceCheckCall = 2;
    private const int ReverseBumpCall = 2;

    [Theory]
    [InlineData(true, true, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, true, true)]
    [InlineData(true, false, true)]
    public async Task A_write_at_the_token_cap_is_busy_and_applies_nothing_unless_its_first_effect_has_landed(bool scripts, bool sourceFull, bool peerWitnesses)
    {
        var landed = scripts && !sourceFull;
        var full = sourceFull ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "at-the-cap";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawSrc.StringSetAsync(l.Effect.Data, "v0");
        var records = full == RecordSide.Src ? l : n;
        var filled = Enumerable.Range(0, MoveScripts.WitnessTokenLimit).Select(i => (RedisValue)$"{state.Id}/filler-{i}").ToArray();
        await Raw(kit, full).SetAddAsync(peerWitnesses ? records.PeerWitnesses : records.Effect.Tokens, filled);

        var result = await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(landed ? InstanceWriteOutcome.Unknown : InstanceWriteOutcome.Busy, CheckedMoveResult.TokenCapacity));
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be(landed ? RedisValue.Null : "v0");
        (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
        (await Raw(kit, full).SetLengthAsync(peerWitnesses ? records.PeerWitnesses : records.Effect.Tokens)).Should().Be(MoveScripts.WitnessTokenLimit);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_source_that_takes_the_command_and_does_not_answer_is_unknown_and_opens_the_breaker(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "source-silent";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var breaker = Breaker(kit, failures: 1);
        var silent = InterceptingProxy.Wrap(kit.RawSrc, (method, args) => method.Name switch
        {
            nameof(IDatabase.ScriptEvaluateAsync) when args is [string text, ..] && !text.Contains(RoomStep, StringComparison.Ordinal) => Task.FromException<RedisResult>(Sent()),
            nameof(IDatabase.CreateTransaction) => Silent(kit.RawSrc.CreateTransaction(args.Length > 0 ? args[0] : null)),
            _ => InterceptingProxy.Proceed,
        });

        var first = await Writer(kit, src: silent, breaker: breaker).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);
        var second = await Writer(kit, breaker: breaker).WriteAsync(kit.Group, logical, OriginBacked, state, "v2", MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        first.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        breaker.State.Should().Be(SourceBreakerState.Open);
        second.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.SourceDown));
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();

        static RedisTimeoutException Sent() => new(CommandFlags.None, "Timeout awaiting the reply.", CommandStatus.Sent);

        static ITransaction Silent(ITransaction transaction) => InterceptingProxy.Wrap(transaction, (method, _) =>
            method.Name == nameof(ITransaction.ExecuteAsync) ? Task.FromException<bool>(Sent()) : InterceptingProxy.Proceed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_done_write_whose_destination_step_is_not_sent_after_the_source_delete_is_unknown(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = At((await kit.ReadStateAsync())!, KeyMoveStates.Done);
        var logical = kit.LibraryPrefix + "done-unsent";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var unsent = InterceptingProxy.Wrap(kit.RawDst, (method, _) => method.Name == nameof(IDatabase.StringSetAsync)
            ? Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "No connection is active/available to service this operation."))
            : InterceptingProxy.Proceed);

        var result = await Writer(kit, dst: unsent).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        // The source delete landed, so the write is not a clean refusal even though its last command was never sent.
        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reverse_write_whose_source_identity_moves_before_its_bump_is_unknown(bool scripts)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-moved";
        var l = Records(kit, RecordSide.Src, logical).Effect;
        await kit.RawDst.StringSetAsync(N(kit, logical), "v0");
        var cut = AtCall(kit.RawSrc, ReverseBumpCall, before: () => kit.RawSrc.HashSetAsync(l.Control, StateFields.Id, "newer"));

        var result = await Writer(kit, src: cut).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(l.Data)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_source_token_lost_before_its_check_is_unknown_and_reports_the_source(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "lost-source-token";
        var l = Records(kit, RecordSide.Src, logical).Effect;
        await kit.RawSrc.StringSetAsync(l.Data, "v0");
        var cut = AtCall(kit.RawSrc, WriterSourceCheckCall, before: () => kit.RawSrc.KeyDeleteAsync(l.Tokens));
        var reported = new List<RecordSide>();

        var result = await Writer(kit, src: cut, report: (_, _, side) => reported.Add(side)).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        reported.Should().Equal(RecordSide.Src);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_no_origin_writer_during_a_marker_cleanup_keeps_its_value_and_the_cleanup_leaves_its_marker(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "writer-during-cleanup";
        var n = Records(kit, RecordSide.Dst, logical).Effect;
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(n.Data, "written");
        await kit.RawDst.StringSetAsync(n.Marker, "m1");
        var results = new List<InstanceWriteResult>();

        // Source calls of the cleanup: 1 snapshot, 2 CLEAN1. The whole no-origin write runs right after CLEAN1.
        var src = AtCall(kit.RawSrc, 2, after: async () =>
            results.Add(await Writer(kit).WriteAsync(kit.Group, logical, NoOriginCache, state, "v2", MoveScripts.NoExpiry, Ct)));

        var cleanup = await Witness(kit, src: src).CleanMarkerAsync(kit.Group, logical, state, "m1", null, Ct);

        using var scope = new AssertionScope();
        results.Should().Equal(InstanceWriteResult.Applied);
        cleanup.Should().Be(InstancePromotionOutcome.MarkerReplaced);
        (await kit.RawDst.StringGetAsync(n.Data)).Should().Be((RedisValue)"v2");
        (await kit.RawDst.KeyExistsAsync(n.Marker)).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v2");
    }
}
