using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The scans of every witnessed key that a stage change waits for.
public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_scan_that_only_reads_samples_hundreds_of_keys_at_once(bool checkpoint)
    {
        const int keys = 200;
        await using var kit = await OpenCheckpointedAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = Enumerable.Range(0, keys).Select(i => (RedisValue)$"{kit.LibraryPrefix}key{i}").ToArray();
        await kit.RawSrc.SetAddAsync(kit.Placement.Names(RecordSide.Src).WitnessIndex(kit.Group, 0), logical);
        var asked = 0;
        var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var witness = WithDatabases(kit, Holding(kit.RawSrc), Holding(kit.RawDst));

        var clean = checkpoint
            ? await witness.CheckpointShardsAsync(kit.Group, state.Id, [0], null, Ct)
            : await witness.ExitPrefenceAsync(kit.Group, state.Id, Ct) is not null;

        clean.Should().BeTrue();

        // A sample gets its reply only once every key was asked for on both sides.
        IDatabase Holding(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] names, RedisValue[] values, ..] &&
            script.Contains("local value = false", StringComparison.Ordinal)
                ? SampleAsync(database, script, names, values)
                : InterceptingProxy.Proceed);

        async Task<RedisResult> SampleAsync(IDatabase database, string script, RedisKey[] names, RedisValue[] values)
        {
            if (Interlocked.Increment(ref asked) == 2 * keys)
            {
                all.SetResult();
            }

            await all.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
            return await database.ScriptEvaluateAsync(script, names, values, CommandFlags.DemandMaster);
        }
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
