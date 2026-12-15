using System.Runtime.CompilerServices;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Fact]
    public async Task A_state_that_is_not_durable_reads_nothing()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "not-durable";
        await kit.RawSrc.StringSetAsync(logical, "source");
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);

        (await witness.ReadAsync(kit.Group, logical, state with { Durable = false }, Ct)).IsNull.Should().BeTrue();
    }

    [Theory]
    [InlineData("missing-key")]
    [InlineData("other-identity")]
    [InlineData("unknown-side")]
    [InlineData("malformed-previous")]
    [InlineData("previous-state")]
    [InlineData("same-previous-id")]
    [InlineData("skipped-epoch")]
    public async Task A_repair_record_that_does_not_describe_the_transition_finishes_nothing(string defect)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var next = state with
        {
            Ep = state.Ep + 1,
            Id = "repair-id",
            Prev = StateRecord.FormatPrev(state.State, state.Direction, state.NPop, state.Ep, state.Id),
            Values = new Dictionary<string, string>
            {
                [InstanceWitness.RepairIdentity] = "repair-id",
                [InstanceWitness.RepairKey] = kit.LibraryPrefix + "unfinished",
                [InstanceWitness.RepairSide] = "dst",
            },
        };
        next = defect switch
        {
            "missing-key" => next with { Values = next.Values!.Where(f => f.Key != InstanceWitness.RepairKey).ToDictionary() },
            "other-identity" => next with { Values = With(next, InstanceWitness.RepairIdentity, "someone-else") },
            "unknown-side" => next with { Values = With(next, InstanceWitness.RepairSide, "both") },
            "malformed-previous" => next with { Prev = "not:enough" },
            "previous-state" => next with { Prev = StateRecord.FormatPrev("other", state.Direction, state.NPop, state.Ep, state.Id) },
            "same-previous-id" => next with { Prev = StateRecord.FormatPrev(state.State, state.Direction, state.NPop, state.Ep, "repair-id") },
            _ => next with { Ep = state.Ep + 2 },
        };

        (await witness.FinishKeyRepairAsync(kit.Group, next, () => throw new InvalidOperationException("The lease is never asked."), Ct)).Should().BeFalse();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task Settle_reads_the_index_whole_when_the_server_refuses_to_scan_it(int pagesBeforeRefusal)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var keys = Enumerable.Range(0, 3).Select(i => kit.LibraryPrefix + "refused" + i).ToArray();
        var lost = new List<RedisKey>();
        foreach (var key in keys)
        {
            (await EffectAsync(witness, kit, state.Id, key, RecordSide.Dst, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
            lost.Add(Records(kit, RecordSide.Src, key).PeerWitnesses);
        }

        var srcNames = kit.Placement.Names(RecordSide.Src);
        lost.AddRange(keys.Select(key => srcNames.WitnessIndex(kit.Group, srcNames.SlotOfContractKey(key))).Distinct());
        await kit.RawSrc.KeyDeleteAsync([.. lost]);
        var refusing = InterceptingProxy.Wrap(kit.RawDst, (method, args) =>
            method.Name == nameof(IDatabase.SetScanAsync) && args[0] is RedisKey index
                ? RefuseAfter(kit.RawDst.SetScanAsync(index, pageSize: 128, flags: CommandFlags.DemandMaster), pagesBeforeRefusal)
                : InterceptingProxy.Proceed);

        (await WithDatabases(kit, kit.RawSrc, refusing).SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();
        foreach (var key in keys)
        {
            (await kit.RawSrc.SetLengthAsync(Records(kit, RecordSide.Src, key).PeerWitnesses)).Should().Be(1);
        }
    }

    private static Dictionary<string, string> With(StateRecord state, string name, string value)
    {
        var values = new Dictionary<string, string>(state.Values!) { [name] = value };
        return values;
    }

    private static async IAsyncEnumerable<RedisValue> RefuseAfter(IAsyncEnumerable<RedisValue> entries, int taken, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var seen = 0;
        await foreach (var entry in entries.WithCancellation(cancellationToken))
        {
            if (seen++ >= taken)
            {
                break;
            }

            yield return entry;
        }

        throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown command 'SSCAN'");
    }
}
