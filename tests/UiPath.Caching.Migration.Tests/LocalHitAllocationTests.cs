using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

// Alone in its collection: a meter listener another test holds makes every local hit allocate, and a hit's own cost is what this measures.
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class AllocationCollection
{
    public const string Name = "Allocation";
}

[Collection(AllocationCollection.Name)]
public sealed class LocalHitAllocationTests : RouterTestBase
{
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);

    // One delegate for the whole class, so the allocation test measures the cache and not the delegate.
    private static readonly Func<int, CancellationToken, Task<Item?>> NullGenerator = static (_, _) => Task.FromResult<Item?>(null);

    private static readonly Func<Item?> SyncGenerator = static () => null;

    [Fact]
    public async Task A_get_or_add_that_hits_the_local_tier_allocates_no_closure_for_its_generator_or_its_state()
    {
        var node = NewNode(localCap: TimeSpan.FromMinutes(1));
        ICache<Item> cache = node.Cache;
        var seeded = new Item("1");
        await cache.SetAsync("k", seeded, Life, Ct);
        await cache.GetAsync("k", Ct);
        for (var i = 0; i < 2000; i++)
        {
            await cache.GetOrAddAsync("k", 7, NullGenerator, Ct);
        }

        var hit = cache.GetOrAddAsync("k", 7, NullGenerator, Ct);
        hit.IsCompletedSuccessfully.Should().BeTrue();
        (await hit).Should().Be(seeded);

        var perCall = long.MaxValue;
        for (var run = 0; run < 7; run++)
        {
            perCall = Math.Min(perCall, BytesPerLocalHit(cache));
        }

        perCall.Should().BeLessThan(64, "a closure and a delegate would add about 90 bytes");
    }

    [Fact]
    public async Task A_blocking_get_and_get_or_add_that_hit_the_local_tier_allocate_no_more_than_the_blocking_forwarders_before_the_budget()
    {
        var node = NewNode(localCap: TimeSpan.FromMinutes(1));
        ICache<Item> cache = node.Cache;
        await cache.SetAsync("k", new Item("1"), Life, Ct);
        await cache.GetAsync("k", Ct);

        // The forwarders' bodies before the router answered blocking reads itself.
        var get = Bytes(() => cache.Get("k", Ct));
        var mainGet = Bytes(() => cache.GetAsync("k", Ct).AsTask().GetAwaiter().GetResult());
        var getOrAdd = Bytes(() => cache.GetOrAdd("k", SyncGenerator, Ct));
        var mainGetOrAdd = Bytes(() => cache.GetOrAddAsync("k", SyncGenerator, static (g, _) => Task.FromResult(g()), Ct).AsTask().GetAwaiter().GetResult());

        TestContext.Current.TestOutputHelper?.WriteLine($"bytes per blocking hit: get {get} (before {mainGet}), get or add {getOrAdd} (before {mainGetOrAdd})");
        get.Should().BeLessThanOrEqualTo(mainGet);
        getOrAdd.Should().BeLessThanOrEqualTo(mainGetOrAdd);
    }

    private static long Bytes(Func<Item?> hit)
    {
        const int Calls = 1000;
        for (var i = 0; i < 2 * Calls; i++)
        {
            hit();
        }

        var best = long.MaxValue;
        for (var run = 0; run < 7; run++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < Calls; i++)
            {
                if (hit() is null)
                {
                    throw new InvalidOperationException("A hit of the local tier answers the value.");
                }
            }

            best = Math.Min(best, (GC.GetAllocatedBytesForCurrentThread() - before) / Calls);
        }

        return best;
    }

    private static long BytesPerLocalHit(ICache<Item> cache)
    {
        const int Calls = 1000;
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < Calls; i++)
        {
            var hit = cache.GetOrAddAsync("k", 7, NullGenerator, Ct);
            if (!hit.IsCompletedSuccessfully)
            {
                throw new InvalidOperationException("A hit of the local tier completes at once.");
            }
        }

        return (GC.GetAllocatedBytesForCurrentThread() - before) / Calls;
    }
}
