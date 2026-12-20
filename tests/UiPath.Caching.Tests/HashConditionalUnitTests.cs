#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using StackExchange.Redis;

namespace UiPath.Caching.Tests;

/// <summary>The conditional hash writes of the implementations that need no Redis: the null cache, the typed wrapper, the layered cache over a store, and its memory-only tier.</summary>
public class HashConditionalUnitTests
{
    private static readonly CachePolicy Policy = new() { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30) };

    private static readonly HashCacheEntryOptions Options = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_null_hash_cache_never_applies_a_conditional_write()
    {
        IHashCache cache = NullHashCache.Instance;

        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeFalse();
        (await cache.RemoveIfFieldEqualsAsync<string>("k", "T", "1", Policy, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task The_typed_wrapper_forwards_the_guard_the_fields_the_options_and_its_policy_under_its_key()
    {
        var inner = Substitute.For<IHashCache, ISpanKeyHashCache>();
        var span = (ISpanKeyHashCache)inner;
        span.SetFieldsIfFieldEqualsAsync(Arg.Any<CacheKey>(), "T", "1", Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(true);
        span.RemoveIfFieldEqualsAsync<string>(Arg.Any<CacheKey>(), "T", "1", Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(false);
        IHashCache<string> typed = new HashCache<string>(inner, new DefaultCacheKeyStrategy(), policy: Policy);
        var fields = Fields(("F", "0"));

        (await typed.SetFieldsIfFieldEqualsAsync("k", "T", "1", fields, Ct)).Should().BeTrue();
        (await typed.RemoveIfFieldEqualsAsync("k", "T", "1", Ct)).Should().BeFalse();

        await span.Received(1).SetFieldsIfFieldEqualsAsync(Arg.Any<CacheKey>(), "T", "1", fields, Arg.Any<HashCacheEntryOptions>(), Policy, Ct);
        await span.Received(1).RemoveIfFieldEqualsAsync<string>(Arg.Any<CacheKey>(), "T", "1", Policy, Ct);
    }

    [Fact]
    public async Task A_layered_cache_over_a_store_answers_true_only_when_the_store_committed()
    {
        var store = Substitute.For<IHashCache, IMigrationHashCache>();
        var migration = (IMigrationHashCache)store;
        using var cache = MultilayerHashCacheMigrationTests.Build(store);
        migration.WriteIfAsync<string>(Arg.Any<CacheKey>(), "T", "1", Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(StoreOutcome.Committed, StoreOutcome.Failed, StoreOutcome.Unknown, StoreOutcome.NotSent);
        migration.DeleteIfAsync<string>(Arg.Any<CacheKey>(), "T", "1", Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(StoreOutcome.Committed, StoreOutcome.Failed);

        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeTrue();
        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeFalse("the guard did not hold");
        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeFalse("the outcome is unknown");
        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeFalse("nothing was sent");
        (await cache.RemoveIfFieldEqualsAsync<string>("k", "T", "1", Policy, Ct)).Should().BeTrue();
        (await cache.RemoveIfFieldEqualsAsync<string>("k", "T", "1", Policy, Ct)).Should().BeFalse();

        await migration.Received(4).WriteIfAsync<string>(Arg.Any<CacheKey>(), "T", "1", Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task A_memory_only_hash_applies_the_merge_when_the_guard_holds_and_keeps_the_other_fields()
    {
        using var cache = MultilayerHashCacheMigrationTests.Build(NullHashCache.Instance);
        await cache.SetAsync<string>("k", Fields(("T", "1"), ("F", "1"), ("D", "d")), Policy, Ct);

        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeTrue();

        (await cache.GetAsync<string>("k", Policy, Ct)).Should().BeEquivalentTo(Fields(("T", "1"), ("F", "0"), ("D", "d")));
    }

    [Fact]
    public async Task A_memory_only_hash_writes_nothing_when_the_guard_differs_or_the_guard_field_is_missing()
    {
        using var cache = MultilayerHashCacheMigrationTests.Build(NullHashCache.Instance);
        var original = Fields(("T", "1"), ("F", "1"));
        await cache.SetAsync<string>("k", original, Policy, Ct);

        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "2", Fields(("F", "0")), Options, Policy, Ct)).Should().BeFalse();
        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "nope", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeFalse();
        (await cache.RemoveIfFieldEqualsAsync<string>("k", "T", "2", Policy, Ct)).Should().BeFalse();
        (await cache.RemoveIfFieldEqualsAsync<string>("k", "nope", "1", Policy, Ct)).Should().BeFalse();

        (await cache.GetAsync<string>("k", Policy, Ct)).Should().BeEquivalentTo(original);
    }

    [Fact]
    public async Task A_memory_only_hash_that_is_missing_answers_false_and_is_not_created()
    {
        using var cache = MultilayerHashCacheMigrationTests.Build(NullHashCache.Instance);

        (await cache.SetFieldsIfFieldEqualsAsync<string>("none", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeFalse();
        (await cache.RemoveIfFieldEqualsAsync<string>("none", "T", "1", Policy, Ct)).Should().BeFalse();

        (await cache.ContainsAsync<string>("none", Ct)).Should().BeFalse();
        (await cache.GetAsync<string>("none", Policy, Ct)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_memory_only_hash_is_removed_when_the_guard_holds()
    {
        using var cache = MultilayerHashCacheMigrationTests.Build(NullHashCache.Instance);
        await cache.SetAsync<string>("k", Fields(("T", "1"), ("F", "1")), Policy, Ct);

        (await cache.RemoveIfFieldEqualsAsync<string>("k", "T", "1", Policy, Ct)).Should().BeTrue();

        (await cache.ContainsAsync<string>("k", Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_layered_cache_sends_the_conditional_writes_under_the_key_its_ordinary_writes_use()
    {
        var store = Substitute.For<IHashCache, IMigrationHashCache>();
        var migration = (IMigrationHashCache)store;
        var keys = new List<string>();
        migration.WriteIfAsync<string>(Arg.Do<CacheKey>(k => keys.Add(k.Name)), "T", "1", Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(StoreOutcome.Committed);
        migration.DeleteIfAsync<string>(Arg.Do<CacheKey>(k => keys.Add(k.Name)), "T", "1", Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(StoreOutcome.Committed);
        using var cache = MultilayerHashCacheMigrationTests.Build(store, new PrefixCacheKeyStrategy("org-unit"));

        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeTrue();
        (await cache.RemoveIfFieldEqualsAsync<string>("k", "T", "1", Policy, Ct)).Should().BeTrue();

        keys.Should().HaveCount(2).And.OnlyContain(k => k != "k" && k.Contains("org-unit", StringComparison.Ordinal) && k.EndsWith('k'));
    }

    [Fact]
    public async Task A_remove_racing_a_conditional_merge_of_a_memory_only_hash_is_never_undone()
    {
        using var cache = MultilayerHashCacheMigrationTests.Build(NullHashCache.Instance);

        for (var i = 0; i < 300; i++)
        {
            await cache.SetAsync<string>("k", Fields(("T", "1"), ("F", "1")), Policy, Ct);
            var merge = Task.Run(async () => await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct), Ct);
            var remove = Task.Run(async () => await cache.RemoveAsync<string>("k", Ct), Ct);
            await Task.WhenAll(merge, remove);

            (await cache.ContainsAsync<string>("k", Ct)).Should().BeFalse($"the remove ran, in either order (round {i})");
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    public async Task A_memory_only_conditional_merge_rejects_a_nonpositive_lifetime_before_the_guard(int seconds)
    {
        using var cache = MultilayerHashCacheMigrationTests.Build(NullHashCache.Instance);
        await cache.SetAsync<string>("k", Fields(("T", "1")), Policy, Ct);
        var options = new HashCacheEntryOptions(TimeToLive: TimeSpan.FromSeconds(seconds));

        var act = async () => await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), options, Policy, Ct);

        await act.Should().ThrowAsync<ArgumentOutOfRangeException>();
        (await cache.ContainsAsync<string>("k", Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task A_memory_only_conditional_merge_with_no_expiry_keeps_the_deadline_of_the_hash()
    {
        using var cache = MultilayerHashCacheMigrationTests.Build(NullHashCache.Instance);
        await cache.SetAsync<string>("k", Fields(("T", "1")), TimeSpan.FromHours(1), Policy, Ct);
        var before = await cache.ExpireTimeAsync<string>("k", Ct);

        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().BeTrue();

        before.Should().NotBeNull();
        (await cache.ExpireTimeAsync<string>("k", Ct)).Should().Be(before);
    }

    [Fact]
    public async Task A_script_that_never_ran_is_a_send_that_did_not_happen_and_any_other_failure_leaves_the_outcome_unknown()
    {
        var refused = new SendTrace();
        refused.MarkSent();
        var act = async () => await refused.AcknowledgeScriptAsync(Task.FromException<RedisResult>(new RedisCommandException("scripting is off")), 1);
        await act.Should().ThrowAsync<RedisCommandException>();
        refused.Outcome().Should().Be(StoreOutcome.NotSent);

        var lost = new SendTrace();
        lost.MarkSent();
        var timeout = async () => await lost.AcknowledgeScriptAsync(Task.FromException<RedisResult>(new TimeoutException("no answer")), 1);
        await timeout.Should().ThrowAsync<TimeoutException>();
        lost.Outcome().Should().Be(StoreOutcome.Unknown);
    }
    private static Dictionary<string, string?> Fields(params (string Field, string Value)[] fields) =>
        fields.ToDictionary(f => f.Field, f => (string?)f.Value, StringComparer.Ordinal);
}
