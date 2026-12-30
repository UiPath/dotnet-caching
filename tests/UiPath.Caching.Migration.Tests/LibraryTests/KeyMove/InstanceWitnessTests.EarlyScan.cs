using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The way back from copied scans every witnessed key before the pending state, so the writes of the group do not wait for a scan that grows with the keys.
public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_checkpoint_on_the_generations_of_the_early_scan_reads_no_key_again(bool marked)
    {
        await using var kit = await CopiedAsync(marked);
        var copied = (await kit.ReadStateAsync())!;
        var writer = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var (before, after) = (kit.LibraryPrefix + "before", kit.LibraryPrefix + "after");
        await WriteBothAsync(writer, kit, copied.Id, before);
        var scan = (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct))?.CleanPair;
        await WriteBothAsync(writer, kit, copied.Id, after);
        var samples = 0;
        kit.BeforeScript = (_, script) => samples += script == MoveScripts.SampleWitnessScript ? 1 : 0;

        var result = await BackAsync(kit, copied, scan);

        scan.Should().NotBeNull();
        result.Outcome.Should().Be(TransitionOutcome.Completed);
        samples.Should().Be(0, "the scan before the pending state stands for the one of the checkpoint");
        kit.BeforeScript = null;
        var back = (await kit.ReadStateAsync())!;
        (await writer.ReadAsync(kit.Group, before, back, Ct)).Should().Be((RedisValue)"before");
        (await writer.ReadAsync(kit.Group, after, back, Ct)).Should().Be((RedisValue)"after", "a write after the scan needs no second one");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_kept_scan_runs_again_after_a_failover_so_the_checkpoint_reads_no_key(bool marked, bool failedOver)
    {
        await using var kit = await CopiedAsync(marked);
        var copied = (await kit.ReadStateAsync())!;
        await WriteBothAsync(kit.Placement.Witnesses(kit.Generations, kit.Time), kit, copied.Id, kit.LibraryPrefix + "kept");
        var kept = await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct);
        if (failedOver)
        {
            kit.ChangeServer(RecordSide.Src);
        }

        var samples = 0;
        kit.BeforeScript = (_, script) => samples += script == MoveScripts.SampleWitnessScript ? 1 : 0;

        var scan = (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct, kept))?.CleanPair;

        samples.Should().Be(failedOver ? 2 : 0, "one key on both sides");
        scan.Should().NotBeNull();
        samples = 0;
        (await BackAsync(kit, copied, scan)).Outcome.Should().Be(TransitionOutcome.Completed);
        samples.Should().Be(0);
    }

    [Fact]
    public async Task A_kept_scan_that_found_a_lost_write_reads_no_key_until_a_server_fails_over()
    {
        await using var kit = await CopiedAsync(marked: false);
        var copied = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "lost";
        await WriteBothAsync(kit.Placement.Witnesses(kit.Generations, kit.Time), kit, copied.Id, logical);
        await kit.RawSrc.KeyDeleteAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens);
        var samples = 0;
        kit.BeforeScript = (_, script) => samples += script == MoveScripts.SampleWitnessScript ? 1 : 0;

        var found = await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct);

        found!.Value.Clean.Should().BeFalse();
        found.Value.CleanPair.Should().BeNull();
        samples = 0;
        (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct, found)).Should().Be(found);
        samples.Should().Be(0);
        kit.ChangeServer(RecordSide.Src);
        (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct, found)).Should().NotBe(found);
        samples.Should().BeGreaterThan(0);
    }

    [Fact]
    public async Task A_kept_scan_stands_while_a_server_does_not_answer()
    {
        await using var kit = await CopiedAsync(marked: false);
        var copied = (await kit.ReadStateAsync())!;
        var kept = await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct);
        kit.Generations.Unknown(RecordSide.Src, true);

        (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct, kept)).Should().Be(kept, "the checkpoint compares it with the generations of its own time");
        (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task A_failover_after_the_early_scan_makes_the_checkpoint_scan_the_keys_itself(bool marked, bool onSource)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await CopiedAsync(marked);
        var copied = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "lost";
        await WriteBothAsync(kit.Placement.Witnesses(kit.Generations, kit.Time), kit, copied.Id, logical);
        var scan = (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct))?.CleanPair;
        await Raw(kit, side).KeyDeleteAsync(Records(kit, side, logical).Effect.Tokens);
        kit.ChangeServer(side);

        var result = await BackAsync(kit, copied, scan);

        scan.Should().NotBeNull();
        result.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => !s.Durable && s.State == KeyMoveStates.Preparing);
    }

    [Theory]
    [InlineData(false, true, true)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, false, false)]
    [InlineData(true, true, true)]
    [InlineData(true, false, true)]
    public async Task A_flush_of_one_server_after_the_early_scan_keeps_the_new_state_from_its_commit(bool marked, bool onSource, bool checkpointed)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await CopiedAsync(marked);
        var copied = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "flushed";
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        await WriteBothAsync(witness, kit, copied.Id, logical);
        if (!checkpointed)
        {
            foreach (var at in new[] { RecordSide.Src, RecordSide.Dst })
            {
                var checkpoint = witness.Keys(kit.Group, logical, at).Checkpoints;
                await Raw(kit, at).KeyDeleteAsync([checkpoint.Tokens, checkpoint.PeerWitnesses]);
            }
        }

        var scan = (await kit.Sequence.ReadExitPrefenceAsync(kit.Group, copied, Ct))?.CleanPair;
        await kit.FlushAsync(side);

        var result = await BackAsync(kit, copied, scan);

        scan.Should().NotBeNull();
        result.Outcome.Should().NotBe(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())?.Durable.Should().BeFalse();
    }

    private static IDatabase Raw(TwoServerKit kit, RecordSide side) => side == RecordSide.Src ? kit.RawSrc : kit.RawDst;

    private static async Task WriteBothAsync(InstanceWitness witness, TwoServerKit kit, string id, string logical)
    {
        RedisValue value = logical[kit.LibraryPrefix.Length..];
        (await EffectAsync(witness, kit, id, logical, RecordSide.Src, RedisValue.Null, value)).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await EffectAsync(witness, kit, id, logical, RecordSide.Dst, RedisValue.Null, value)).Outcome.Should().Be(CheckedMoveOutcome.Applied);
    }

    private static Task<TransitionResult> BackAsync(TwoServerKit kit, StateRecord copied, GenerationPair? scan) =>
        kit.RunAsync(copied, TwoServerKit.Target(copied, KeyMoveStates.Preparing, "rev") with { NPop = 1 }, new SequenceOptions { WitnessScan = scan });

    private async Task<TwoServerKit> CopiedAsync(bool marked)
    {
        var kit = await TwoServerKit.CreateAsync(fixture, new(WitnessHooks: true, Marked: marked));
        try
        {
            var copying = await EnterCopyingAsync(kit);
            (await kit.RunAsync(copying, TwoServerKit.Target(copying, KeyMoveStates.Copied) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            return kit;
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }
}
