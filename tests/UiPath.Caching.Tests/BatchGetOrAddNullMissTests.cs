using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

public class BatchGetOrAddNullMissTests(ITestContextAccessor testContextAccessor)
{
    private static readonly CacheKey[] Key2Only = ["user:2"];
    private static readonly string?[] TwoNulls = [null, null];
    private static readonly string?[] NullAndValue = [null, "gen:2"];

    [Fact]
    public async Task Null_for_every_miss_is_returned_and_sends_no_write()
    {
        var fake = new DictionaryCache();

        var result = await RunAsync(fake, storeNulls: false, id => null, 1, 2);

        result.Select(r => r.Value).Should().Equal(TwoNulls);
        fake.SetCalls.Should().Be(0);
    }

    [Fact]
    public async Task Only_the_non_null_misses_are_stored()
    {
        var fake = new DictionaryCache();

        var result = await RunAsync(fake, storeNulls: false, id => id == 1 ? null : "gen:" + id, 1, 2);

        result.Select(r => r.Value).Should().Equal(NullAndValue);
        fake.SetKeySets.Single().Should().Equal(Key2Only);
    }

    [Fact]
    public async Task Nulls_are_stored_when_the_cache_stores_nulls()
    {
        var fake = new DictionaryCache();

        var result = await RunAsync(fake, storeNulls: true, id => null, 1, 2);

        result.Select(r => r.Value).Should().Equal(TwoNulls);
        fake.SetKeySets.Single().Should().BeEquivalentTo(new[] { (CacheKey)"user:1", (CacheKey)"user:2" });
    }

    private ValueTask<KeyValuePair<long, string?>[]> RunAsync(DictionaryCache cache, bool storeNulls, Func<long, string?> produce, params long[] ids) =>
        BatchGetOrAdd.RunAsync<string, long, Func<long, string?>>(
            cache,
            ids.Select(id => new KeyValuePair<CacheKey, long>((CacheKey)$"user:{id}", id)).ToArray(),
            produce,
            (answer, states, _) => Task.FromResult(states.Select(s => new KeyValuePair<long, string?>(s, answer(s))).ToArray()),
            (pairs, ct) => cache.SetAsync(pairs, null, ct),
            storeNulls,
            null,
            testContextAccessor.Current.CancellationToken);
}
