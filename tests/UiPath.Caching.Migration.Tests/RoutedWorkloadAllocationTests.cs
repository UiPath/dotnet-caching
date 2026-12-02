using UiPath.Caching.Migration.Tests.Support;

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
    public async Task BatchHit(bool library, int budget)
    {
        var node = NewCache(library);
        node.LibraryBackend.UsesPlainBatch = true;
        ICache<Item> cache = node.Cache;
        KeyValuePair<CacheKey, int>[] entries = [new("a", 1), new("b", 2), new("c", 3), new("d", 4)];
        foreach (var entry in entries)
        {
            await cache.SetAsync(entry.Key, Value, Lifetime, Ct);
        }

        // FakeBatch delegates resolution to the generator. The source fallback reads the seeded values itself.
        var hits = Task.FromResult(entries.Select(entry => new KeyValuePair<int, Item?>(entry.Value, Value)).ToArray());
        Func<int[], CancellationToken, Task<KeyValuePair<int, Item?>[]>> generator = library
            ? (_, _) => hits
            : static (_, _) => throw new InvalidOperationException("The source batch was seeded.");
        var bytes = await AllocatedPerCallAsync(ReadAsync, Value);
        bytes.Should().BeLessThanOrEqualTo(budget);

        async ValueTask<Item?> ReadAsync()
        {
            var result = await cache.GetOrAddAsync(entries, generator, Ct);
            return result[^1].Value;
        }
    }

    // The doubles complete inline. Warm up before measuring so collection growth and JIT allocation stay outside the sample.
    private static async Task<long> AllocatedPerCallAsync<T>(Func<ValueTask<T>> call, T expected)
    {
        const int calls = 128;
        var last = await call();
        for (var index = 0; index < 768; index++)
        {
            await call();
        }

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

    private TestNode NewCache(bool library)
    {
        var node = NewNode(_ => library, localCap: TimeSpan.Zero);
        node.SourceBackend.Changes = null;
        node.LibraryBackend.Changes = null;
        return node;
    }
}
