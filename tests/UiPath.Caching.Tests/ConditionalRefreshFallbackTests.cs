using UiPath.Caching.Tests.Fakes;
using TypedFallbackState = (UiPath.Caching.GeneratorResult<string> State, System.Func<UiPath.Caching.GeneratorResult<string>, UiPath.Caching.GeneratorContext<string>, System.Threading.CancellationToken, System.Threading.Tasks.Task<UiPath.Caching.GeneratorResult<string>>> Generator);

namespace UiPath.Caching.Tests;

public sealed class ConditionalRefreshFallbackTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_cache_without_the_capability_runs_the_generator_with_no_previous_value(bool useNullCache)
    {
        using ICache cache = useNullCache ? NullCache.Instance : new RecordingCache();

        var value = await cache.GetOrAddAsync<string>(
            "k",
            (context, token) =>
            {
                context.HasPreviousValue.Should().BeFalse();
                token.Should().Be(Ct);
                return Task.FromResult(context.Modified("v"));
            },
            policy: new CachePolicy(),
            token: Ct);

        value.Should().Be("v");
    }

    [Fact]
    public async Task The_fallback_passes_the_generator_expiration_and_SkipFailSafe_on()
    {
        using var recording = new RecordingCache();
        ICache cache = recording;
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var expiration = clock.GetUtcNow().AddMinutes(1);

        await cache.GetOrAddAsync<string, string>(
            "k",
            "v",
            (value, context, _) => Task.FromResult(context.Modified(value, expiration: expiration) with { SkipFailSafe = true }),
            policy: new CachePolicy(),
            token: Ct);

        var generated = recording.Generated.Should().BeOfType<GeneratedValue<string>>().Subject;
        generated.Value.Should().Be("v");
        generated.Expiration.Should().Be(expiration);
        generated.SkipFailSafe.Should().BeTrue();
    }

    [Fact]
    public async Task The_fallback_rejects_a_NotModified_from_another_context()
    {
        using var recording = new RecordingCache();
        ICache cache = recording;
        var saved = GeneratorContext<string>.WithPrevious("old").NotModified();

        var act = async () => await cache.GetOrAddAsync<string, GeneratorResult<string>>(
            "k",
            saved,
            static (result, _, _) => Task.FromResult(result),
            policy: new CachePolicy(),
            token: Ct);

        await act.Should().ThrowAsync<InvalidOperationException>();
        recording.Generated.Should().BeNull();
    }

    [Fact]
    public async Task The_typed_fallback_rejects_a_NotModified_from_another_context()
    {
        var cache = Substitute.For<ICache<string>>();
        using var store = new DictionaryCache();
        CacheKey key = "k";
        var saved = GeneratorContext<string>.WithPrevious("old").NotModified();
#pragma warning disable CA2012 // Returns configures the substitute's call. The placeholder ValueTask is never consumed.
        cache.GetOrAddWithExpirationAsync(
                key,
                Arg.Any<TypedFallbackState>(),
                Arg.Any<Func<TypedFallbackState, CancellationToken, Task<GeneratedValue<string>>>>(),
                Ct)
            .Returns(call => GenerateAndStoreAsync(call.Arg<TypedFallbackState>(), call.Arg<Func<TypedFallbackState, CancellationToken, Task<GeneratedValue<string>>>>()));
#pragma warning restore CA2012

        async ValueTask<string?> GenerateAndStoreAsync(TypedFallbackState state, Func<TypedFallbackState, CancellationToken, Task<GeneratedValue<string>>> generator)
        {
            var generated = await generator(state, Ct);
            store.Seed(key, generated.Value);
            return generated.Value;
        }

        var act = async () => await cache.GetOrAddAsync(key, saved, static (result, _, _) => Task.FromResult(result), Ct);

        await act.Should().ThrowAsync<InvalidOperationException>();
        store.Contains(key).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_typed_cache_passes_its_policy_and_its_key_strategy(bool configured)
    {
        using var recording = new RecordingCache();
        using var cacheFactory = Substitute.For<ICacheFactory>();
        cacheFactory.CreateCache().Returns(recording);
        var policyFactory = Substitute.For<ICachePolicyFactory>();
        var policy = configured ? new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(3) } : null;
        policyFactory.Resolve("named").Returns(policy);
        ICache<string> cache = new Cache<string>(cacheFactory, new PrefixCacheKeyStrategy("custom", ':'), policyFactory, "named");

        await cache.GetOrAddAsync("k", "v", static (value, context, _) => Task.FromResult(context.Modified(value)), Ct);

        recording.Key.Name.Should().Be("custom:k");
        recording.Policy.Should().BeSameAs(policy);
    }

    private sealed class RecordingCache : DictionaryCache, ICache
    {
        public CacheKey Key { get; private set; }
        public CachePolicy? Policy { get; private set; }
        public object? Generated { get; private set; }

        async ValueTask<T?> ICache.GetOrAddWithExpirationAsync<T, TState>(
            CacheKey cacheKey,
            TState state,
            Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator,
            CachePolicy? policy,
            CancellationToken token) where T : default
        {
            Key = cacheKey;
            Policy = policy;
            var generated = await generator(state, token);
            Generated = generated;
            return generated.Value;
        }
    }
}
