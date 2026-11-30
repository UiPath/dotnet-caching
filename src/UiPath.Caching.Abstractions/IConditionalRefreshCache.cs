namespace UiPath.Caching;

/// <summary>An <see cref="ICache"/> that supports conditional refresh.</summary>
public interface IConditionalRefreshCache
{
    /// <summary>Gets a cached value or runs a conditional refresh generator.</summary>
    /// <remarks>Implement it explicitly, so <c>delegate { }</c> calls on the class keep their overloads.
    /// For each generator call, create a fresh context with <c>GeneratorContext&lt;T&gt;.WithPrevious</c> from the stored value and validators,
    /// or pass <c>default(GeneratorContext&lt;T&gt;)</c> when nothing is stored.
    /// Call <c>ValidateContext</c> on the result with that context, outside any fail-safe catch.
    /// Keep the previous value and validators on <c>NotModified</c>, and store the new value and its validators on <c>Modified</c>.</remarks>
    ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator, CachePolicy? policy, CancellationToken token);
}
