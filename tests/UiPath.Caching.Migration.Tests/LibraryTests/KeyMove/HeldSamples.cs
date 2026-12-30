using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>Holds the witness samples of a scan until so many keys are read on both sides at once, and counts the most samples that ran together.</summary>
internal sealed class HeldSamples(int keysAtOnce, CancellationToken cancellationToken)
{
    private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _asked;
    private int _running;
    private int _most;

    /// <summary>The most keys that were read at once, each on both sides.</summary>
    public int MostKeys => Volatile.Read(ref _most) / 2;

    public IDatabase On(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
        method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] names, RedisValue[] values, ..] && script == MoveScripts.SampleWitnessScript
            ? SampleAsync(database, script, names, values)
            : InterceptingProxy.Proceed);

    private async Task<RedisResult> SampleAsync(IDatabase database, string script, RedisKey[] names, RedisValue[] values)
    {
        var now = Interlocked.Increment(ref _running);
        for (var seen = Volatile.Read(ref _most); now > seen; seen = Volatile.Read(ref _most))
        {
            Interlocked.CompareExchange(ref _most, now, seen);
        }

        if (Interlocked.Increment(ref _asked) == 2 * keysAtOnce)
        {
            _reached.SetResult();
        }

        try
        {
            await _reached.Task.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken);
            return await database.ScriptEvaluateAsync(script, names, values, CommandFlags.DemandMaster);
        }
        finally
        {
            Interlocked.Decrement(ref _running);
        }
    }
}
