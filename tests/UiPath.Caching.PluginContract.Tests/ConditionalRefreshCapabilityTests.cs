using System.Reflection;

namespace UiPath.Caching.PluginContract.Tests;

public sealed class ConditionalRefreshCapabilityTests
{
    private delegate ValueTask<string?> Refresh(Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator, CancellationToken token);

    private delegate ValueTask<string?> RefreshWithState(GeneratorResult<string> state, Func<GeneratorResult<string>, GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator, CancellationToken token);

    [Fact]
    public async Task An_external_cache_accepts_its_own_confirmation_and_rejects_a_foreign_one()
    {
        using var cache = DispatchProxy.Create<ICache, ConditionalRefreshCache>();
        CacheKey key = "k";
        var policy = new CachePolicy();

        await AcceptsItsOwnConfirmationAndRejectsAForeignOne(
            (generator, token) => cache.GetOrAddAsync<string>(key, generator, policy, token),
            (state, generator, token) => cache.GetOrAddAsync<string, GeneratorResult<string>>(key, state, generator, policy, token));
    }

    [Fact]
    public async Task An_external_typed_cache_accepts_its_own_confirmation_and_rejects_a_foreign_one()
    {
        var cache = DispatchProxy.Create<ICache<string>, TypedConditionalRefreshCache>();
        CacheKey key = "k";

        await AcceptsItsOwnConfirmationAndRejectsAForeignOne(
            (generator, token) => cache.GetOrAddAsync(key, generator, token),
            (state, generator, token) => cache.GetOrAddAsync(key, state, generator, token));
    }

    private static async Task AcceptsItsOwnConfirmationAndRejectsAForeignOne(Refresh refresh, RefreshWithState refreshWithState)
    {
        var token = TestContext.Current.CancellationToken;
        var lastModified = DateTimeOffset.UnixEpoch;

        (await refresh((context, _) => Task.FromResult(context.Modified("stored", "etag", lastModified)), token)).Should().Be("stored");

        (await refresh(
            (context, ct) =>
            {
                context.HasPreviousValue.Should().BeTrue();
                context.PreviousValue.Should().Be("stored");
                context.ETag.Should().Be("etag");
                context.LastModified.Should().Be(lastModified);
                ct.Should().Be(token);
                return Task.FromResult(context.NotModified());
            },
            token)).Should().Be("stored");

        var foreign = GeneratorContext<string>.WithPrevious("stored", "etag", lastModified).NotModified();
        var refreshForeign = async () => await refreshWithState(foreign, static (result, _, _) => Task.FromResult(result), token);

        await refreshForeign.Should().ThrowAsync<InvalidOperationException>()
            .WithMessage("The NotModified result must come from the generator context given to this generator.");
    }

    // The implementer duties: a fresh context per call, the default one on a miss, the result validated against it.
    private static async ValueTask<T?> GetOrAddAsync<T, TState>(
        Dictionary<CacheKey, object> entries,
        CacheKey cacheKey,
        TState state,
        Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator,
        CancellationToken token)
    {
        var context = entries.TryGetValue(cacheKey, out var entry) && entry is GeneratorResult<T> previous
            ? GeneratorContext<T>.WithPrevious(previous.Value, previous.ETag, previous.LastModified)
            : default;
        var result = (await generator(state, context, token)).ValidateContext(context);
        if (!result.IsNotModified)
        {
            entries[cacheKey] = result;
        }

        return result.Value;
    }

    public class ConditionalRefreshCache : DispatchProxy, IConditionalRefreshCache
    {
        private readonly Dictionary<CacheKey, object> _entries = [];

        ValueTask<T?> IConditionalRefreshCache.GetOrAddAsync<T, TState>(
            CacheKey cacheKey,
            TState state,
            Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator,
            CachePolicy? policy,
            CancellationToken token) where T : default =>
            GetOrAddAsync(_entries, cacheKey, state, generator, token);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.Name == nameof(IDisposable.Dispose) ? null : throw new NotSupportedException(targetMethod?.Name);
    }

    public class TypedConditionalRefreshCache : DispatchProxy, IConditionalRefreshCache<string>
    {
        private readonly Dictionary<CacheKey, object> _entries = [];

        ValueTask<string?> IConditionalRefreshCache<string>.GetOrAddAsync<TState>(
            CacheKey cacheKey,
            TState state,
            Func<TState, GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator,
            CancellationToken token) =>
            GetOrAddAsync(_entries, cacheKey, state, generator, token);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            throw new NotSupportedException(targetMethod?.Name);
    }
}
