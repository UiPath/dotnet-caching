using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task An_unreachable_side_leaves_a_settle_unfinished_and_a_read_empty(bool scripts, bool source)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        await kit.RawDst.StringSetAsync(logical, "value");
        var down = source ? WithDatabases(kit, Unreachable(kit.RawSrc), kit.RawDst) : WithDatabases(kit, kit.RawSrc, Unreachable(kit.RawDst));

        (await down.ReadAsync(kit.Group, logical, state, Ct)).IsNull.Should().BeTrue();
        (await down.SettleKeyAsync(kit.Group, logical, state.Id, () => true, Ct)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_peer_that_stops_answering_the_settle_write_leaves_the_key_unsettled(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        await kit.RawSrc.SetAddAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens, "src-effect");
        var failing = WithDatabases(kit, kit.RawSrc, FailWrites(kit.RawDst, new RedisTimeoutException(CommandFlags.None, "the peer did not answer", CommandStatus.Sent)));

        (await failing.SettleKeyAsync(kit.Group, logical, state.Id, () => true, Ct)).Should().BeFalse();
        (await kit.RawDst.SetLengthAsync(Records(kit, RecordSide.Dst, logical).PeerWitnesses)).Should().Be(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_cancellation_after_the_local_effect_is_unknown_and_leaves_the_key_indexed(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        using var cancelled = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var peer = BeforeWrites(kit.RawDst, cancelled.Cancel);
        var witness = WithDatabases(kit, kit.RawSrc, peer);

        var result = await witness.EffectAsync(
            kit.Group, logical, RecordSide.Src, new CheckedMoveExpectation(state.Id, RedisValue.Null, RedisValue.Null, RedisValue.Null), "value", MoveScripts.NoExpiry, "operation", cancelled.Token);

        result.Outcome.Should().Be(CheckedMoveOutcome.Unknown);
        (await kit.RawSrc.SetLengthAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens)).Should().Be(1);
        (await kit.RawSrc.SetMembersAsync(kit.Placement.Names(RecordSide.Src).WitnessIndex(kit.Group, 0))).Should().Equal((RedisValue)logical);
    }

    private static IDatabase Unreachable(IDatabase database) =>
        FailWhere(database, _ => true, new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "the server is unreachable"), writesOnly: false);

    private static IDatabase FailWrites(IDatabase database, Exception failure) =>
        FailWhere(database, text => text.Contains("local limit", StringComparison.Ordinal), failure, writesOnly: true);

    private static IDatabase FailWhere(IDatabase database, Func<string, bool> script, Exception failure, bool writesOnly) =>
        InterceptingProxy.Wrap(database, (method, args) => method.Name switch
        {
            nameof(IDatabase.ScriptEvaluateAsync) when args[0] is string text && script(text) => Task.FromException<RedisResult>(failure),
            nameof(IDatabase.CreateTransaction) => FailTransaction(database.CreateTransaction(), failure, writesOnly),
            _ => InterceptingProxy.Proceed,
        });

    private static ITransaction FailTransaction(ITransaction transaction, Exception failure, bool writesOnly)
    {
        var writes = false;
        return InterceptingProxy.Wrap(transaction, (method, _) =>
        {
            writes |= method.Name == nameof(ITransaction.SetAddAsync);
            return method.Name == nameof(ITransaction.ExecuteAsync) && (writes || !writesOnly) ? Task.FromException<bool>(failure) : InterceptingProxy.Proceed;
        });
    }

    private static IDatabase BeforeWrites(IDatabase database, Action before) =>
        InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string text && text.Contains("local limit", StringComparison.Ordinal))
            {
                before();
            }

            return method.Name == nameof(IDatabase.CreateTransaction) ? BeforeExecute(database.CreateTransaction(), before) : InterceptingProxy.Proceed;
        });

    private static ITransaction BeforeExecute(ITransaction transaction, Action before) =>
        InterceptingProxy.Wrap(transaction, (method, _) =>
        {
            if (method.Name == nameof(ITransaction.ExecuteAsync))
            {
                before();
            }

            return InterceptingProxy.Proceed;
        });
}
