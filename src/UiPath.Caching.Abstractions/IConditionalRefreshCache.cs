namespace UiPath.Caching;

/// <summary>An <see cref="ICache"/> that supports conditional refresh.</summary>
public interface IConditionalRefreshCache
{
    /// <summary>Gets a cached value or runs a conditional refresh generator.</summary>
    /// <remarks>Implement it explicitly, so <c>delegate { }</c> calls on the class keep their overloads.
    /// For each generator call, create a fresh context with <c>GeneratorContext&lt;T&gt;.WithPrevious</c> (or <c>default</c> when nothing is stored) and call <c>ValidateContext</c> on the result outside any fail-safe catch.
    /// Keep the previous value and validators on <c>NotModified</c>; store the new ones on <c>Modified</c>.</remarks>
    ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator, CachePolicy? policy, CancellationToken token);
}
