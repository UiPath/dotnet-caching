using System.Collections.Concurrent;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    private const string SummarySample = "summary";
    private const string FullSample = "full";

    [Fact]
    public async Task A_read_of_equal_evidence_compares_summaries_without_fetching_the_sets()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "cheap";
        var writer = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(writer, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "s")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await EffectAsync(writer, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "d")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var samples = new ConcurrentQueue<string>();

        (await CountingReader(kit, scripts: true, samples).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"d");
        samples.Should().Equal(SummarySample, SummarySample);
    }

    [Fact]
    public async Task A_read_whose_summaries_disagree_fetches_the_sets_from_both_copies()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "disagree";
        var writer = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(writer, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "s")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var source = Records(kit, RecordSide.Src, logical);
        await kit.RawSrc.KeyDeleteAsync([source.Effect.Tokens, source.TokenDigest]);
        var samples = new ConcurrentQueue<string>();

        (await CountingReader(kit, scripts: true, samples).ReadAsync(kit.Group, logical, state, Ct)).IsNull.Should().BeTrue();
        samples.Take(2).Should().AllBe(SummarySample);
        samples.Skip(2).Should().NotBeEmpty().And.AllBe(FullSample);
    }

    [Fact]
    public async Task A_read_without_scripts_has_no_digest_to_trust_and_fetches_the_sets()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "watch";
        var writer = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(writer, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "s")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await EffectAsync(writer, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "d")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var samples = new ConcurrentQueue<string>();

        (await CountingReader(kit, scripts: false, samples).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"d");
        samples.Take(2).Should().AllBe(SummarySample);
        samples.Skip(2).Should().Equal(FullSample, FullSample);
    }

    private static InstanceWitness CountingReader(TwoServerKit kit, bool scripts, ConcurrentQueue<string> samples) =>
        WithDatabases(kit, CountSamples(kit.RawSrc, scripts, samples), CountSamples(kit.RawDst, scripts, samples));

    private static IDatabase CountSamples(IDatabase database, bool scripts, ConcurrentQueue<string> samples) =>
        InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (scripts && method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string script &&
                script.Contains("local value = false", StringComparison.Ordinal) && args[2] is RedisValue[] values)
            {
                samples.Enqueue(values[2] == "1" ? FullSample : SummarySample);
                return InterceptingProxy.Proceed;
            }

            return !scripts && method.Name == nameof(IDatabase.CreateTransaction) ? CountTransaction(database.CreateTransaction(), samples) : InterceptingProxy.Proceed;
        });

    private static ITransaction CountTransaction(ITransaction transaction, ConcurrentQueue<string> samples)
    {
        string? kind = null;
        return InterceptingProxy.Wrap(transaction, (method, _) =>
        {
            // A sample is one transaction that reads the sets whole or their sizes, never a repair or a write.
            kind = method.Name switch
            {
                nameof(IDatabase.SetLengthAsync) => SummarySample,
                nameof(IDatabase.SetMembersAsync) => kind ?? FullSample,
                _ => kind,
            };
            if (method.Name == nameof(ITransaction.ExecuteAsync) && kind is not null)
            {
                samples.Enqueue(kind);
            }

            return InterceptingProxy.Proceed;
        });
    }
}
