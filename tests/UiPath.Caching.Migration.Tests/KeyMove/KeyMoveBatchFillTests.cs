namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A get-or-add for many keys of a cache whose keys move: each made value is held to the first read of its own key.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveBatchFillTests(RedisFixture fixture) : RouterTestBase
{
    public static TheoryData<string, string> Moving => new()
    {
        { "S1", "fwd" },
        { "S2", "fwd" },
        { "S3", "fwd" },
        { "S4", "fwd" },
        { "S5", "fwd" },
        { "S1", "rev" },
        { "S3", "rev" },
        { "S4", "rev" },
    };

    // One read and one store for each missing key, as for a key alone, and one read for each hit.
    [Theory]
    [MemberData(nameof(Moving))]
    public Task A_batch_sends_for_each_key_what_a_call_for_that_key_sends(string state, string direction) => SendsAsManyAsync(state, direction, noOrigin: false);

    [Theory]
    [MemberData(nameof(Moving))]
    public Task A_batch_of_a_cache_with_no_origin_sends_what_the_calls_for_its_keys_send(string state, string direction) => SendsAsManyAsync(state, direction, noOrigin: true);

    [Theory]
    [MemberData(nameof(Moving))]
    public async Task A_removal_by_a_peer_while_a_batch_loads_wins_over_its_value(string state, string direction)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        var cache = await MovingAsync(kit, state, direction);
        var peer = NewNode(library: kit.Client);

        await LoadAsync(cache, ["one", "two"], async () => (await peer.Cache.RemoveAsync("one", Ct)).Should().Be(WriteOutcome.Committed));

        (await cache.GetAsync("one", Ct)).Should().BeNull();
        (await cache.GetAsync("two", Ct)).Should().Be(new Item("v"));
    }

    // The read ran where a write could still store an in-place value, so the store asks for one that came after it, although the copy runs by then.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_value_made_across_the_start_of_the_copy_loses_to_an_in_place_value_written_meanwhile(bool batch)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        var cache = await MovingAsync(kit, "S2", "fwd");

        var served = batch
            ? (await LoadAsync(cache, ["one"], WriteAndStartAsync)).Single().Value
            : await cache.GetOrAddAsync(
                "one",
                async _ =>
                {
                    await WriteAndStartAsync();
                    return new Item("v");
                },
                Ct);

        served.Should().Be(new Item("newer"));
        (await kit.ExistsAsync(kit.N("one"))).Should().BeFalse();
        (await kit.GetAsync(kit.L("one"))).Should().Be("newer");

        async Task WriteAndStartAsync()
        {
            await kit.Db.StringSetAsync(kit.L("one"), "newer");
            await kit.SetStateAsync("S3");
        }
    }

    private static async Task<KeyValuePair<string, Item?>[]> LoadAsync(ICache<Item> cache, string[] keys, Func<Task>? during = null) =>
        await cache.GetOrAddAsync<string>(
            [.. keys.Select(static key => KeyValuePair.Create(new CacheKey(key), key))],
            async (states, _) =>
            {
                await (during?.Invoke() ?? Task.CompletedTask);
                return [.. states.Select(static state => KeyValuePair.Create(state, (Item?)new Item("v")))];
            },
            Ct);

    private async Task SendsAsManyAsync(string state, string direction, bool noOrigin)
    {
        var sent = 0;
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: noOrigin, interceptDb: database => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent)));
        var cache = await MovingAsync(kit, state, direction);
        await OneAsync("warm");

        var miss = await SentAsync(() => OneAsync("one"));
        var hit = await SentAsync(() => OneAsync("one"));
        var batchMisses = await SentAsync(() => ManyAsync("two", "three"));
        var batchHits = await SentAsync(() => ManyAsync("two", "three"));

        TestContext.Current.TestOutputHelper!.WriteLine($"{state} {direction}{(noOrigin ? " no origin" : string.Empty)}: a miss {miss}, a hit {hit}, a batch of two misses {batchMisses}, of two hits {batchHits}");
        batchMisses.Should().Be(2 * miss);
        batchHits.Should().Be(2 * hit);

        async Task<int> SentAsync(Func<Task> call)
        {
            var before = Volatile.Read(ref sent);
            await call();
            return Volatile.Read(ref sent) - before;
        }

        async Task OneAsync(string key) => await cache.GetOrAddAsync(key, static _ => Task.FromResult<Item?>(new Item("v")), Ct);

        async Task ManyAsync(params string[] keys) => await LoadAsync(cache, keys);
    }

    private async Task<ICache<Item>> MovingAsync(KeyMoveKit kit, string state, string direction)
    {
        await kit.PrepareAsync("warm", "one", "two", "three");
        await kit.SetStateAsync(state, direction: direction);
        return NewNode(localCap: TimeSpan.Zero, library: kit.Client).Cache;
    }
}
