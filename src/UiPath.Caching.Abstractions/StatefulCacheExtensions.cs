namespace UiPath.Caching;

/// <summary>The policy-less state overloads of <see cref="ICache"/>.</summary>
/// <remarks>For a hot path; the closure overloads are the default shape (see <c>docs/how-to/choosing-a-get-or-add-overload.md</c>).</remarks>
public static class StatefulCacheExtensions
{
    extension(ICache cache)
    {
        /// <inheritdoc cref="ICache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{T}}, CachePolicy, CancellationToken)"/>
        public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, CancellationToken token = default) =>
            cache.GetOrAddAsync(cacheKey, state, generator, (CachePolicy?)null, token);

        /// <inheritdoc cref="ICache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{T}}, CachePolicy, CancellationToken)"/>
        public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan expiration, CancellationToken token = default) =>
            cache.GetOrAddAsync(cacheKey, state, generator, expiration, null, token);

        /// <inheritdoc cref="ICache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{T}}, CachePolicy, CancellationToken)"/>
        public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CancellationToken token = default) =>
            cache.GetOrAddAsync(cacheKey, state, generator, expiration, null, token);
    }

    // Apart from the callers, so only the path that needs the closure builds it.
    internal static Func<CancellationToken, Task<IDictionary<string, T?>>> BindHash<T, TState>(TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator) =>
        token => generator(state, token);

    internal static Func<CancellationToken, Task<GeneratedValue<T>>> BindGenerated<T, TState>(TState state, Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator) =>
        token => generator(state, token);

    internal static Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> BindBatch<T, TState, TArg>(TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator)
        where TState : notnull =>
        (states, token) => generator(argument, states, token);
}
