using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The scans of every witnessed key that a stage change waits for.
public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true, 200)]
    [InlineData(false, 32)]
    public async Task A_scan_reads_hundreds_of_keys_at_once_only_while_the_writes_are_closed(bool checkpoint, int atOnce)
    {
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = Enumerable.Range(0, 200).Select(i => (RedisValue)$"{kit.LibraryPrefix}key{i}").ToArray();
        await kit.RawSrc.SetAddAsync(kit.Placement.Names(RecordSide.Src).WitnessIndex(kit.Group, 0), logical);
        var samples = new HeldSamples(atOnce, Ct);
        var witness = WithDatabases(kit, samples.On(kit.RawSrc), samples.On(kit.RawDst));

        var clean = checkpoint
            ? await witness.CheckpointShardsAsync(kit.Group, state.Id, [0], null, Ct)
            : await witness.ExitPrefenceAsync(kit.Group, state.Id, Ct) is not null;

        clean.Should().BeTrue();
        samples.MostKeys.Should().Be(atOnce);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_between_the_two_samples_of_the_scan_before_an_exit_is_no_rolled_key(bool onSource)
    {
        var first = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "busy";
        await kit.RawSrc.SetAddAsync(kit.Placement.Names(RecordSide.Src).WitnessIndex(kit.Group, 0), logical);
        var witness = WithWriteBetweenSamples(kit, state.Id, logical, first);

        (await witness.ExitPrefenceAsync(kit.Group, state.Id, Ct)).Should().NotBeNull("the token that the first sample lacked is there when the side is read again");
    }
}
