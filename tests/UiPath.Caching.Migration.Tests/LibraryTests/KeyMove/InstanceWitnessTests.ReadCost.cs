using System.Collections.Concurrent;
using System.Globalization;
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

    [Fact]
    public async Task A_read_of_equal_evidence_is_one_script_call_on_each_server()
    {
        const int Reads = 3;
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "calls";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "s")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "d")).Outcome.Should().Be(CheckedMoveOutcome.Applied);

        // The first read loads the script.
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"d");
        var (src, dst) = (await ScriptCallsAsync(kit.RawSrc), await ScriptCallsAsync(kit.RawDst));

        for (var read = 0; read < Reads; read++)
        {
            (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"d");
        }

        ((await ScriptCallsAsync(kit.RawSrc)) - src).Should().Be(Reads);
        ((await ScriptCallsAsync(kit.RawDst)) - dst).Should().Be(Reads);
    }

    // The tests of this collection run one at a time, so the counts of a server are the running test's own.
    private static async Task<long> ScriptCallsAsync(IDatabase database)
    {
        const string Entry = "cmdstat_evalsha:calls=";
        var stats = (string)(await database.ExecuteAsync("INFO", "commandstats"))!;
        var line = stats.Split('\n').FirstOrDefault(line => line.StartsWith(Entry, StringComparison.Ordinal));
        return line is null ? 0 : long.Parse(line[Entry.Length..].Split(',')[0], CultureInfo.InvariantCulture);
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
