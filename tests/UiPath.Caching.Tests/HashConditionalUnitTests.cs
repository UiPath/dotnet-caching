#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using StackExchange.Redis;

namespace UiPath.Caching.Tests;

/// <summary>The conditional hash writes of the implementations that need no Redis: the null cache, the typed wrapper, and the refusal of the layered cache, with a store under it or with a memory tier only.</summary>
public class HashConditionalUnitTests
{
    private static readonly CachePolicy Policy = new() { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30) };

    private static readonly HashCacheEntryOptions Options = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_null_hash_cache_never_applies_a_conditional_write()
    {
        IHashCache cache = NullHashCache.Instance;

        (await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);
        (await cache.RemoveIfFieldEqualsAsync<string>("k", "T", "1", Policy, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);
    }

    [Fact]
    public async Task The_typed_wrapper_forwards_the_guard_the_fields_the_options_and_its_policy_under_its_key_and_returns_the_result()
    {
        var inner = Substitute.For<IHashCache, ISpanKeyHashCache>();
        var span = (ISpanKeyHashCache)inner;
        span.SetFieldsIfFieldEqualsAsync(Arg.Any<CacheKey>(), "T", "1", Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(ConditionalWriteResult.Applied);
        span.RemoveIfFieldEqualsAsync<string>(Arg.Any<CacheKey>(), "T", "1", Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(ConditionalWriteResult.Unavailable);
        IHashCache<string> typed = new HashCache<string>(inner, new DefaultCacheKeyStrategy(), policy: Policy);
        var fields = Fields(("F", "0"));

        (await typed.SetFieldsIfFieldEqualsAsync("k", "T", "1", fields, Ct)).Should().Be(ConditionalWriteResult.Applied);
        (await typed.RemoveIfFieldEqualsAsync("k", "T", "1", Ct)).Should().Be(ConditionalWriteResult.Unavailable);

        await span.Received(1).SetFieldsIfFieldEqualsAsync(Arg.Any<CacheKey>(), "T", "1", fields, Arg.Any<HashCacheEntryOptions>(), Policy, Ct);
        await span.Received(1).RemoveIfFieldEqualsAsync<string>(Arg.Any<CacheKey>(), "T", "1", Policy, Ct);
    }

    [Fact]
    public async Task A_hash_cache_with_a_local_tier_over_a_store_refuses_the_conditional_writes()
    {
        var store = Substitute.For<IHashCache, IMigrationHashCache>();
        using var cache = MultilayerHashCacheMigrationTests.Build(store);

        var merge = async () => await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct);
        var removal = async () => await cache.RemoveIfFieldEqualsAsync<string>("k", "T", "1", Policy, Ct);

        (await merge.Should().ThrowAsync<NotSupportedException>()).WithMessage("*local memory tier*Redis hash cache*");
        await removal.Should().ThrowAsync<NotSupportedException>();
        await ((IMigrationHashCache)store).DidNotReceive().WriteIfAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string>(), Arg.Any<string?>(), Arg.Any<IDictionary<string, string?>>(), Arg.Any<HashCacheEntryOptions>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task A_memory_only_hash_cache_refuses_the_conditional_writes_and_leaves_the_hash_as_it_is()
    {
        using var cache = MultilayerHashCacheMigrationTests.Build(NullHashCache.Instance);
        var original = Fields(("T", "1"), ("F", "1"));
        await cache.SetAsync<string>("k", original, Policy, Ct);

        var merge = async () => await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), Options, Policy, Ct);
        var removal = async () => await cache.RemoveIfFieldEqualsAsync<string>("k", "T", "1", Policy, Ct);

        await merge.Should().ThrowAsync<NotSupportedException>();
        await removal.Should().ThrowAsync<NotSupportedException>();
        (await cache.GetAsync<string>("k", Policy, Ct)).Should().BeEquivalentTo(original);
    }

    [Fact]
    public async Task A_hash_cache_that_refuses_the_conditional_writes_still_rejects_a_nonpositive_lifetime_first()
    {
        using var cache = MultilayerHashCacheMigrationTests.Build(NullHashCache.Instance);
        var options = new HashCacheEntryOptions(TimeToLive: TimeSpan.Zero);

        var multilayer = async () => await cache.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), options, Policy, Ct);
        var wrapper = async () => await ((IHashCache)NullHashCache.Instance).SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields(("F", "0")), options, Policy, Ct);

        await multilayer.Should().ThrowAsync<ArgumentOutOfRangeException>();
        await wrapper.Should().ThrowAsync<ArgumentOutOfRangeException>();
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
