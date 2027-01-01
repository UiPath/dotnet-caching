namespace UiPath.Caching.Migration.Tests;

[Collection(AllocationCollection.Name)]
public sealed class RoutedWorkloadAllocationTests : RouterTestBase
{
    private static readonly Item Value = new("value");
    private static readonly Task<Item?> Generated = Task.FromResult<Item?>(Value);
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    [Theory]
    [InlineData(true, 64)]
    [InlineData(false, 64)]
    public async Task HotRead(bool library, int budget)
    {
        ICache<Item> cache = NewCache(library).Cache;
        await cache.SetAsync("hit", Value, Lifetime, Ct);

        var bytes = await AllocatedPerCallAsync(() => cache.GetAsync("hit", Ct), Value);
        bytes.Should().BeLessThanOrEqualTo(budget);
    }

    [Theory]
    [InlineData(true, 2000)]
    [InlineData(false, 2000)]
    public async Task MissAndFill(bool library, int budget)
    {
        ICache<Item> cache = NewCache(library).Cache;

        var bytes = await AllocatedPerCallAsync(FillAsync, Value);
        bytes.Should().BeLessThanOrEqualTo(budget);

        async ValueTask<Item?> FillAsync()
        {
            await cache.RemoveAsync("fill", Ct);
            return await cache.GetOrAddAsync("fill", static _ => Generated, Lifetime, Ct);
        }
    }

    [Theory]
    [InlineData(true, 1600)]
    [InlineData(false, 1600)]
    public async Task WriteAndInvalidate(bool library, int budget)
    {
        ICache<Item> cache = NewCache(library).Cache;

        var bytes = await AllocatedPerCallAsync(WriteAsync, true);
        bytes.Should().BeLessThanOrEqualTo(budget);

        async ValueTask<bool> WriteAsync() =>
            await cache.SetAsync("write", Value, Lifetime, Ct) && await cache.RemoveAsync("write", Ct);
    }

    [Theory]
    [InlineData(true, 288)]
    [InlineData(false, 950)]
    [InlineData(true, 288, false)]
    public async Task BatchHit(bool library, int budget, bool topics = true)
    {
        Bus.Off = !topics;
        var node = NewCache(library);
        node.LibraryBackend.UsesPlainBatch = node.LibraryBackend.StoresBatchLoads = true;
        ICache<Item> cache = node.Cache;
        KeyValuePair<CacheKey, int>[] entries = [new("a", 1), new("b", 2), new("c", 3), new("d", 4)];
        foreach (var entry in entries)
        {
            await cache.SetAsync(entry.Key, Value, Lifetime, Ct);
        }

        var bytes = await AllocatedPerCallAsync(ReadAsync, Value);
        bytes.Should().BeLessThanOrEqualTo(budget);

        async ValueTask<Item?> ReadAsync()
        {
            var result = await cache.GetOrAddAsync(entries, Generator, Ct);
            return result[^1].Value;
        }

        static Task<KeyValuePair<int, Item?>[]> Generator(int[] keys, CancellationToken token) => throw new InvalidOperationException("The batch was seeded.");
    }

    // The budgets are what a batch cost before it held a state for each of its keys.
    [Theory]
    [InlineData(true, 4, 328)]
    [InlineData(true, 100, 6472)]
    [InlineData(false, 4, 360)]
    [InlineData(false, 100, 7272)]
    public async Task RoutedBatchHit(bool local, int keys, int budget)
    {
        var (node, entries) = await SeededAsync(keys, local);
        ICache<Item> cache = node.Cache;

        var bytes = await AllocatedPerCallAsync(ReadAsync, Value);
        bytes.Should().BeLessThanOrEqualTo(budget);

        async ValueTask<Item?> ReadAsync() => (await cache.GetOrAddAsync(entries, Unasked, Ct))[^1].Value;
    }

    // Reads that wait for the server: more keys than the cache keeps states for, and still under the cost from before.
    [Fact]
    public async Task RoutedBatchHitOfReadsUnderWay()
    {
        const int calls = 100;
        var (node, entries) = await SeededAsync(keys: 300, local: false);
        ICache<Item> cache = node.Cache;
        long bytes = 0;
        for (var index = 0; index < 3 * calls; index++)
        {
            var answers = new TaskCompletionSource();
            node.LibraryBackend.AfterRead = () => answers.Task;
            var before = GC.GetTotalAllocatedBytes(precise: true);
            var operation = cache.GetOrAddAsync(entries, Unasked, Ct);
            answers.SetResult();
            await operation;
            bytes += index < 2 * calls ? 0 : GC.GetTotalAllocatedBytes(precise: true) - before;
        }

        (bytes / calls).Should().BeLessThanOrEqualTo(320_000);
    }

    // The doubles complete inline. Warm up before measuring so collection growth and JIT allocation stay outside the sample.
    private static async Task<long> AllocatedPerCallAsync<T>(Func<ValueTask<T>> call, T expected)
    {
        for (var index = 0; index < 768; index++)
        {
            await call();
        }

        return await AllocationSamples.LeastAsync(() => SampleAsync(call, expected));
    }

    private static async Task<long> SampleAsync<T>(Func<ValueTask<T>> call, T expected)
    {
        const int calls = 128;
        var last = await call();
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var index = 0; index < calls; index++)
        {
            var operation = call();
            if (!operation.IsCompletedSuccessfully)
            {
                throw new InvalidOperationException("Allocation test operations must complete inline.");
            }

            last = await operation;
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        last.Should().Be(expected);
        return (allocated + calls - 1) / calls;
    }

    private static Task<KeyValuePair<int, Item?>[]> Unasked(int[] states, CancellationToken token) => throw new InvalidOperationException("The batch was seeded.");

    // A cache whose batches take the route without the library's own batch, with every key stored.
    private async Task<(TestNode Node, KeyValuePair<CacheKey, int>[] Entries)> SeededAsync(int keys, bool local)
    {
        var node = NewNode(localCap: local ? TimeSpan.FromMinutes(1) : TimeSpan.Zero);
        node.LibraryBackend.Changes = null;
        KeyValuePair<CacheKey, int>[] entries = [.. Enumerable.Range(0, keys).Select(static i => new KeyValuePair<CacheKey, int>("k" + i, i))];
        foreach (var entry in entries)
        {
            await node.Cache.SetAsync(entry.Key.Name, Value, default, Ct);
        }

        return (node, entries);
    }

    private TestNode NewCache(bool library)
    {
        var node = NewNode(_ => library, localCap: TimeSpan.Zero);
        node.SourceBackend.Changes = null;
        node.LibraryBackend.Changes = null;
        return node;
    }
}
