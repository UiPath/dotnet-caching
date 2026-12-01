using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

// Alone in its collection: it shrinks the pool every test shares.
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class ThreadPoolPressureCollection
{
    public const string Name = "ThreadPoolPressure";
}

[Collection(ThreadPoolPressureCollection.Name)]
public sealed class SyncPressureTests : BlockingCallTestBase
{
    // A small pool of a fixed size and a fixed number of blocking callers above it, whatever the machine's core count.
    // The callers block threads of their own, so every one is waiting at once however fast the pool adds threads.
    private const int Pool = 4;
    private const int Callers = Pool + 8;

    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Sync_callers_that_outnumber_a_small_pool_are_all_released_at_the_budget()
    {
        using var pool = SmallPool.Keep(Pool);
        var node = NewNode(sourceTimeout: Budget);

        // Continuations run inline, so the late answer has run every load to its end when SetResult returns.
        var answer = new TaskCompletionSource();
        node.LibraryBackend.AfterRead = () => answer.Task;
        ICache<Item> cache = node.Cache;
        var timers = Clock.TimerCount;
        var runs = 0;
        Item? Make()
        {
            Interlocked.Increment(ref runs);
            return new Item("made");
        }

        var calls = Enumerable.Range(0, Callers).Select(i => OnOwnThread(() => cache.GetOrAdd($"k{i}", Make, Ct))).ToArray();
        await UntilAsync(() => Clock.TimerCount == timers + Callers);

        // The fake clock runs each budget timer on this thread, so this shows the load path needs no pool thread to end a call.
        // The waiting thread's own check, for a timer that cannot run, is covered in SyncBudgetWaitTests.
        Clock.Advance(Budget);

        await UntilAsync(() => calls.All(c => c.IsCompleted));
        calls.Should().OnlyContain(c => c.Exception != null && c.Exception.InnerException is CacheUnavailableException);
        Clock.TimerCount.Should().Be(timers, "no budget timer outlives its call");

        // Redis answers after every caller was released: the cancelled loads generate and write nothing.
        answer.SetResult();
        node.LibraryBackend.Reads.Should().Be(Callers);
        runs.Should().Be(0);
        node.LibraryBackend.Writes.Should().Be(0);
    }

    [Fact]
    public async Task Sync_callers_of_one_key_that_outnumber_a_small_pool_share_one_load()
    {
        using var pool = SmallPool.Keep(Pool);
        var node = NewNode(sourceTimeout: Budget, localCap: TimeSpan.Zero);
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.LibraryBackend.AfterRead = () => answer.Task;
        ICache<Item> cache = node.Cache;
        var timers = Clock.TimerCount;
        var runs = 0;
        Item? Make()
        {
            Interlocked.Increment(ref runs);
            return new Item("made");
        }

        var calls = Enumerable.Range(0, Callers).Select(_ => OnOwnThread(() => cache.GetOrAdd("k", Make, Ct))).ToArray();
        await UntilAsync(() => Clock.TimerCount == timers + Callers);

        // The one read answers; its continuation runs on the small pool, which no caller holds, and wakes every caller.
        answer.SetResult();

        await UntilAsync(() => calls.All(c => c.IsCompleted));
        calls.Should().OnlyContain(c => c.Status == TaskStatus.RanToCompletion && c.Result == new Item("made"));
        runs.Should().Be(1);
        node.LibraryBackend.Reads.Should().Be(1);
        node.LibraryBackend.Writes.Should().Be(1);
        Clock.TimerCount.Should().Be(timers);
    }


    /// <summary>Has the pool keep only a few threads ready for the test; the old size comes back on dispose.</summary>
    private sealed class SmallPool : IDisposable
    {
        private readonly int _workers;
        private readonly int _io;

        private SmallPool(int workers, int io)
        {
            _workers = workers;
            _io = io;
        }

        public static SmallPool Keep(int workers)
        {
            ThreadPool.GetMinThreads(out var oldWorkers, out var oldIo);
            ThreadPool.SetMinThreads(workers, oldIo).Should().BeTrue();
            return new SmallPool(oldWorkers, oldIo);
        }

        public void Dispose() => ThreadPool.SetMinThreads(_workers, _io);
    }
}
