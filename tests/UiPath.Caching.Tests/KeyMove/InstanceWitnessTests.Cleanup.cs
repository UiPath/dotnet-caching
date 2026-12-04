using System.Collections.Concurrent;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Completing_a_pass_deletes_the_evidence_and_index_entries_and_keeps_the_data(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var keys = new[] { kit.LibraryPrefix + "completed-a", kit.LibraryPrefix + "completed-b" };
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(witness, kit, state.Id, keys[0], RecordSide.Dst, RedisValue.Null, "a")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await EffectAsync(witness, kit, state.Id, keys[1], RecordSide.Src, RedisValue.Null, "b")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        await SeedReceiptsAsync(kit, keys);

        (await witness.CompleteAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();

        foreach (var key in keys)
        {
            (await kit.RawSrc.KeyExistsAsync(EvidenceKeys(kit, RecordSide.Src, key))).Should().Be(0);
            (await kit.RawDst.KeyExistsAsync(EvidenceKeys(kit, RecordSide.Dst, key))).Should().Be(0);
        }

        (await kit.RawDst.StringGetAsync(keys[0])).Should().Be((RedisValue)"a");
        (await kit.RawSrc.StringGetAsync(keys[1])).Should().Be((RedisValue)"b");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_stopped_completion_resumes_with_the_keys_it_left(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var keys = new[] { kit.LibraryPrefix + "resumed-a", kit.LibraryPrefix + "resumed-b" };
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        foreach (var key in keys)
        {
            (await EffectAsync(witness, kit, state.Id, key, RecordSide.Dst, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }

        var failure = new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the destination stopped answering");
        var stopped = WithDatabases(kit, kit.RawSrc, FailRetire(kit.RawDst, failure));

        (await stopped.CompleteAsync(kit.Group, state.Id, () => true, Ct)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(EvidenceKeys(kit, RecordSide.Dst, keys[0]))).Should().BeGreaterThan(0);

        (await witness.CompleteAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();
        foreach (var key in keys)
        {
            (await kit.RawSrc.KeyExistsAsync(EvidenceKeys(kit, RecordSide.Src, key))).Should().Be(0);
            (await kit.RawDst.KeyExistsAsync(EvidenceKeys(kit, RecordSide.Dst, key))).Should().Be(0);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_key_that_does_not_settle_keeps_its_evidence(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "unsettled";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        await kit.RawDst.KeyDeleteAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens);

        (await witness.CompleteAsync(kit.Group, state.Id, () => true, Ct)).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(EvidenceKeys(kit, RecordSide.Src, logical))).Should().BeGreaterThan(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Retiring_evidence_is_refused_under_another_identity(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "other-identity";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var records = Records(kit, RecordSide.Dst, logical);
        var commands = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        var index = new WitnessIndex(kit.Placement.Names(RecordSide.Dst).WitnessIndex(kit.Group, 0), logical);

        (await commands.RetireWitnessAsync(records.Effect.Control, index, "another-id", [records.Effect.Tokens])).Should().BeFalse();
        (await kit.RawDst.SetLengthAsync(records.Effect.Tokens)).Should().Be(1);
        (await commands.RetireWitnessAsync(records.Effect.Control, index, state.Id, [records.Effect.Tokens])).Should().BeTrue();
        (await kit.RawDst.KeyExistsAsync(records.Effect.Tokens)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(index.Key)).Should().BeFalse();
    }

    [Fact]
    public async Task A_full_visited_set_revisits_keys_instead_of_growing()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var keys = Enumerable.Range(0, 5).Select(i => kit.LibraryPrefix + "bounded" + i).ToArray();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        foreach (var key in keys)
        {
            (await EffectAsync(witness, kit, state.Id, key, RecordSide.Dst, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }

        var samples = new ConcurrentBag<string>();
        var bounded = WithDatabases(kit, Observe(kit.RawSrc), kit.RawDst, dedupeLimit: 2);

        (await bounded.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();

        // Every key sits in both indexes: the two remembered keys are visited once, the other three once per index.
        samples.Should().HaveCount(2 * (keys.Length + 3));
        keys.Should().OnlyContain(key => samples.Contains(key));

        IDatabase Observe(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && ((string)args[0]!).Contains("local value = false", StringComparison.Ordinal))
            {
                samples.Add(((RedisKey[])args[1]!)[1].ToString());
            }

            return InterceptingProxy.Proceed;
        });
    }

    private static RedisKey[] EvidenceKeys(TwoServerKit kit, RecordSide side, string logical)
    {
        var names = kit.Placement.Names(side);
        var records = Records(kit, side, logical);
        return [records.Effect.Tokens, records.PeerWitnesses, names.WitnessKeyReceipt(logical, peer: false), names.WitnessKeyReceipt(logical, peer: true), names.WitnessIndex(kit.Group, 0)];
    }

    private static async Task SeedReceiptsAsync(TwoServerKit kit, string[] keys)
    {
        foreach (var key in keys)
        {
            await kit.RawSrc.StringSetAsync(kit.Placement.Names(RecordSide.Src).WitnessKeyReceipt(key, peer: true), "receipt");
            await kit.RawDst.StringSetAsync(kit.Placement.Names(RecordSide.Dst).WitnessKeyReceipt(key, peer: false), "receipt");
        }
    }

    private static IDatabase FailRetire(IDatabase database, Exception failure) =>
        InterceptingProxy.Wrap(database, (method, args) => method.Name switch
        {
            nameof(IDatabase.ScriptEvaluateAsync) when args[0] is string text && text.Contains("-- retire witness", StringComparison.Ordinal) => Task.FromException<RedisResult>(failure),
            nameof(IDatabase.CreateTransaction) => FailDeleting(database.CreateTransaction(), failure),
            _ => InterceptingProxy.Proceed,
        });

    private static ITransaction FailDeleting(ITransaction transaction, Exception failure)
    {
        var deleting = false;
        return InterceptingProxy.Wrap(transaction, (method, _) =>
        {
            deleting |= method.Name == nameof(ITransaction.KeyDeleteAsync);
            return method.Name == nameof(ITransaction.ExecuteAsync) && deleting ? Task.FromException<bool>(failure) : InterceptingProxy.Proceed;
        });
    }
}
