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

        (await source.SetFieldsIfFieldEqualsAsync("k", "T", [1], Fields(("F", 0)), CacheExpiry.Default, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var stale = await source.SetFieldsIfFieldEqualsAsync("k", "T", [2], Fields(("F", 9)), CacheExpiry.Default, Ct);
        var missing = await source.SetFieldsIfFieldEqualsAsync("none", "T", [1], Fields(("F", 9)), CacheExpiry.Default, Ct);

        stale.ConditionNotMet.Should().BeTrue();
        missing.ConditionNotMet.Should().BeTrue();
        var read = await source.GetAsync("k", null, Ct);
        read.Value!["F"].Should().Equal(0);
        read.Value["D"].Should().Equal(7);
        (await _redis!.GetDatabase().KeyTimeToLiveAsync(source.RedisKey("k"))).Should().BeGreaterThan(TimeSpan.FromMinutes(5), "a merge with no deadline keeps the lifetime");
        (await source.GetAsync("none", null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Fact]
    public async Task Of_two_creates_at_the_same_time_one_wins_and_the_expiry_is_set_with_the_fields()
    {
        var source = new InPlaceHashSource(_redis!, _cacheName);
        var deadline = CacheExpiry.At(new DateTimeOffset(2100, 1, 1, 0, 0, 0, TimeSpan.Zero));

        var results = await Task.WhenAll(
            source.TryAddAsync("k", Fields(("A", 1)), deadline, Ct).AsTask(),
            source.TryAddAsync("k", Fields(("B", 2)), deadline, Ct).AsTask());

        results.Select(r => r.Outcome).Should().BeEquivalentTo([AddOutcome.Added, AddOutcome.Exists]);
        (await source.GetAsync("k", null, Ct)).Value.Should().ContainSingle();
        (await _redis!.GetDatabase().KeyTimeToLiveAsync(source.RedisKey("k"))).Should().BeGreaterThan(TimeSpan.FromMinutes(5));
        (await source.TryAddAsync("forever", Fields(("A", 1)), CacheExpiry.At(DateTimeOffset.MaxValue), Ct)).Outcome.Should().Be(AddOutcome.Added);
        (await _redis!.GetDatabase().KeyTimeToLiveAsync(source.RedisKey("forever"))).Should().BeNull();
    }

    [Fact]
    public async Task A_create_stores_a_hash_with_thousands_of_fields()
    {
        var source = new InPlaceHashSource(_redis!, _cacheName);
        var fields = Fields([.. Enumerable.Range(0, 10_000).Select(i => ($"f{i}", i))]);

        (await source.TryAddAsync("k", fields, CacheExpiry.At(DateTimeOffset.MaxValue), Ct)).Outcome.Should().Be(AddOutcome.Added);

        (await _redis!.GetDatabase().HashLengthAsync(source.RedisKey("k"))).Should().Be(10_000);
    }

    [Fact]
    public async Task A_merge_with_no_fields_changes_only_the_lifetime_after_the_guard()
    {
        var source = new InPlaceHashSource(_redis!, _cacheName);
        await source.SetAsync("k", Fields(("T", 1), ("D", 7)), HashCacheSetOption.KeyReplace, CacheExpiry.At(DateTimeOffset.MaxValue), Ct);

        (await source.SetFieldsIfFieldEqualsAsync("k", "T", [1], Fields(), CacheExpiry.At(new DateTimeOffset(2100, 1, 1, 0, 0, 0, TimeSpan.Zero)), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await _redis!.GetDatabase().KeyTimeToLiveAsync(source.RedisKey("k"))).Should().BeGreaterThan(TimeSpan.FromMinutes(5), "an empty merge still moves the expiry");
        var stale = await source.SetFieldsIfFieldEqualsAsync("k", "T", [2], Fields(), CacheExpiry.Default, Ct);

        stale.ConditionNotMet.Should().BeTrue("the guard is checked for an empty merge too");
        (await source.GetAsync("k", null, Ct)).Value!["D"].Should().Equal(7);
    }

    [Fact]
    public async Task A_merge_with_a_deadline_of_max_value_takes_the_expiry_off()
    {
        var source = new InPlaceHashSource(_redis!, _cacheName);
        await source.SetAsync("k", Fields(("T", 1)), HashCacheSetOption.KeyReplace, CacheExpiry.At(DateTimeOffset.MaxValue), Ct);
        await _redis!.GetDatabase().KeyExpireAsync(source.RedisKey("k"), TimeSpan.FromMinutes(10));

        (await source.SetFieldsIfFieldEqualsAsync("k", "T", [1], Fields(("F", 0)), CacheExpiry.At(DateTimeOffset.MaxValue), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await _redis!.GetDatabase().KeyTimeToLiveAsync(source.RedisKey("k"))).Should().BeNull();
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
