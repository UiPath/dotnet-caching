using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A page promotes its keys together, and every key of the page is counted whatever the others did.
public sealed partial class InstanceMoverTests
{
    private const int ChunkKeys = 4;
    private const int ChunkScanCount = 1_000;
    private const string HoldOperator = "operator";
    private const string InjectedFailure = "injected failure of one key of the page";

    // The destination data key the last existence check of this thread asked about: the held read of a promotion follows it on the same thread.
    [ThreadStatic]
    private static RedisKey LastExistence;

    [Fact]
    public async Task A_held_key_does_not_hide_the_keys_of_its_page_that_moved()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var order = await SeedChunkAsync(kit);
        var held = Data(kit, RecordSide.Dst, order[0]);
        var dst = InterceptingProxy.Wrap(kit.RawDst, (method, args) => HoldKey(kit, method, args, held));
        var moved = 0;
        var run = Run(kit, dst: dst, scanCount: ChunkScanCount, keyConcurrency: ChunkKeys, moved: _ => Interlocked.Increment(ref moved));

        var step = await RunUntilWaitingAsync(run);

        step.Reason.Should().Be(InstanceMover.HeldWait);
        moved.Should().Be(ChunkKeys - 1, "every key of the page but the held one was promoted, and each one is counted");
        run.Mover.Certificate.Should().BeNull();
        foreach (var key in order.Skip(1))
        {
            (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, key))).Should().BeTrue();
        }
    }

    [Fact]
    public async Task A_failed_key_does_not_hide_the_keys_of_its_page_that_moved()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var order = await SeedChunkAsync(kit);
        var failing = Data(kit, RecordSide.Dst, order[0]);
        var dst = InterceptingProxy.Wrap(kit.RawDst, (method, args) => FailKey(method, args, failing));
        var moved = 0;
        var run = Run(kit, dst: dst, scanCount: ChunkScanCount, keyConcurrency: ChunkKeys, moved: _ => Interlocked.Increment(ref moved));

        var act = () => RunUntilWaitingAsync(run);

        (await act.Should().ThrowAsync<InvalidOperationException>()).WithMessage(InjectedFailure);
        moved.Should().Be(ChunkKeys - 1, "the keys that were promoted are counted before the failure goes on");
        run.Mover.Certificate.Should().BeNull();
    }

    // Seeds the keys of one page on the source and returns their logical names in the order SCAN returns them.
    private static async Task<List<string>> SeedChunkAsync(TwoServerKit kit)
    {
        var logicals = Enumerable.Range(0, ChunkKeys).Select(i => kit.LibraryPrefix + "chunk-" + i).ToArray();
        foreach (var logical in logicals)
        {
            await Raw(kit, RecordSide.Src).StringSetAsync(Data(kit, RecordSide.Src, logical), "v-" + logical);
        }

        // The physical name may carry the prefix of the database wrapper, so a scanned key is matched by the end of its name.
        var byData = logicals.ToDictionary(logical => (string)Data(kit, RecordSide.Src, logical)!, logical => logical);
        var server = kit.SrcMux.GetServer(kit.SrcMux.GetEndPoints()[0]);
        var order = new List<string>();
        foreach (var key in server.Keys(kit.RawSrc.Database, "*", pageSize: ChunkScanCount).Select(key => (string)key!))
        {
            var match = byData.Keys.FirstOrDefault(data => key.EndsWith(data, StringComparison.Ordinal));
            if (match is not null)
            {
                order.Add(byData[match]);
            }
        }

        order.Should().HaveCount(ChunkKeys);
        return order;
    }

    private static async Task<InstanceMoverStep> RunUntilWaitingAsync(MoverRun run)
    {
        for (var i = 0; i < MaxSteps; i++)
        {
            var step = await run.Mover.RunOnceAsync(Ct);
            if (step.Kind == InstanceMoverStepKind.Waiting)
            {
                return step;
            }
        }

        throw new InvalidOperationException($"No waiting step after {MaxSteps} steps.");
    }

    // The existence check of a promotion and its held read are started one after the other on one thread, so the held read of the key just checked answers held.
    private static object? HoldKey(TwoServerKit kit, System.Reflection.MethodInfo method, object?[] args, RedisKey held)
    {
        if (method.Name == nameof(IDatabase.KeyExistsAsync) && args is [RedisKey key, ..])
        {
            LastExistence = key;
        }
        else if (method.Name == nameof(IDatabase.HashGetAsync) && args is [RedisKey state, RedisValue[], ..] && state == kit.StateKey)
        {
            var current = LastExistence;
            LastExistence = default;
            if (current == held)
            {
                return Task.FromResult<RedisValue[]>([HoldOperator, RedisValue.Null]);
            }
        }

        return InterceptingProxy.Proceed;
    }

    private static object? FailKey(System.Reflection.MethodInfo method, object?[] args, RedisKey failing)
    {
        if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string, RedisKey[] keys, ..] && keys.Contains(failing))
        {
            return Task.FromException<RedisResult>(new InvalidOperationException(InjectedFailure));
        }

        return InterceptingProxy.Proceed;
    }
}
