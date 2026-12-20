using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests;

// The older client's conditional writes, as the test adapter implements them: the guard value is encoded in the older client's own format and compared with the stored bytes in one script.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class InPlaceHashSourceConditionalTests(RedisFixture fixture) : IAsyncLifetime
{
    private readonly string _cacheName = "cond" + Guid.NewGuid().ToString("N");
    private ConnectionMultiplexer? _redis;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 to run the Redis tests.");
        _redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
    }

    public async ValueTask DisposeAsync()
    {
        if (_redis is not null)
        {
            await _redis.DisposeAsync();
        }
    }

    [Fact]
    public async Task A_merge_whose_guard_holds_is_applied_and_one_whose_guard_differs_or_is_missing_writes_nothing()
    {
        var source = new InPlaceHashSource(_redis!, _cacheName);
        await source.SetAsync("k", Fields(("T", 1), ("F", 1), ("D", 7)), HashCacheSetOption.KeyReplace, CacheExpiry.At(DateTimeOffset.MaxValue), Ct);
        await _redis!.GetDatabase().KeyExpireAsync(source.RedisKey("k"), TimeSpan.FromMinutes(10));

        (await source.SetFieldsIfFieldEqualsAsync("k", "T", [1], Fields(("F", 0)), CacheExpiry.At(DateTimeOffset.MaxValue), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var stale = await source.SetFieldsIfFieldEqualsAsync("k", "T", [2], Fields(("F", 9)), CacheExpiry.At(DateTimeOffset.MaxValue), Ct);
        var missing = await source.SetFieldsIfFieldEqualsAsync("none", "T", [1], Fields(("F", 9)), CacheExpiry.At(DateTimeOffset.MaxValue), Ct);

        stale.ConditionNotMet.Should().BeTrue();
        missing.ConditionNotMet.Should().BeTrue();
        var read = await source.GetAsync("k", null, Ct);
        read.Value!["F"].Should().Equal(0);
        read.Value["D"].Should().Equal(7);
        (await _redis!.GetDatabase().KeyTimeToLiveAsync(source.RedisKey("k"))).Should().BeGreaterThan(TimeSpan.FromMinutes(5), "a merge with no deadline keeps the lifetime");
        (await source.GetAsync("none", null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Fact]
    public async Task A_removal_whose_guard_holds_deletes_the_hash()
    {
        var source = new InPlaceHashSource(_redis!, _cacheName);
        await source.SetAsync("k", Fields(("T", 1)), HashCacheSetOption.KeyReplace, CacheExpiry.At(DateTimeOffset.MaxValue), Ct);

        (await source.RemoveIfFieldEqualsAsync("k", "T", [2], Ct)).ConditionNotMet.Should().BeTrue();
        (await source.GetAsync("k", null, Ct)).Kind.Should().Be(ReadOutcome.Found);
        (await source.RemoveIfFieldEqualsAsync("k", "T", [1], Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await source.GetAsync("k", null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    private static Dictionary<string, List<long>?> Fields(params (string Field, long Value)[] fields) =>
        fields.ToDictionary(f => f.Field, f => (List<long>?)[f.Value], StringComparer.Ordinal);
}
