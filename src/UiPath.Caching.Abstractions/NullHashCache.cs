using System.Collections.Immutable;

namespace UiPath.Caching;

[ExcludeFromCodeCoverage]
[System.Diagnostics.CodeAnalysis.SuppressMessage("Performance", "CA1822:Mark members as static", Justification = "Public instance members mirroring IHashCache, so calls on a NullHashCache-typed variable bind.")]
public sealed class NullHashCache : IHashCache, ISpanKeyHashCache
{
    public static readonly NullHashCache Instance = new();

    public string Name => "Null";

    public ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default) =>
        NullResults.Contains<T>();

    [OverloadResolutionPriority(-1)]
    public ValueTask<bool> ContainsAsync<T>(Span<char> cacheKey, CancellationToken token = default) =>
        ContainsAsync<T>(CacheKey.Null, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<bool> ContainsAsync<T>(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        cacheKey.Return();
        return ContainsAsync<T>(CacheKey.Null, token);
    }

    public ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(CacheKey cacheKey, CancellationToken token = default) =>
        NullResults.ExpireTime<T>();

    [OverloadResolutionPriority(-1)]
    public ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(Span<char> cacheKey, CancellationToken token = default) =>
        ExpireTimeAsync<T>(CacheKey.Null, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        cacheKey.Return();
        return ExpireTimeAsync<T>(CacheKey.Null, token);
    }

    public ValueTask<IDictionary<string, T?>> GetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ValueTask.FromResult((IDictionary<string, T?>)ImmutableDictionary<string, T?>.Empty);
    }

    public ValueTask<IDictionary<string, T?>> GetAsync<T>(CacheKey cacheKey, string[] fields, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ValueTask.FromResult((IDictionary<string, T?>)ImmutableDictionary<string, T?>.Empty);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetAsync<T>(Span<char> cacheKey, string[] fields, CachePolicy? policy, CancellationToken token = default) =>
        GetAsync<T>(CacheKey.Null, fields, policy, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetAsync<T>(ref CacheKeyHandler cacheKey, string[] fields, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return GetAsync<T>(CacheKey.Null, fields, policy, token);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token = default) =>
        GetAsync<T>(CacheKey.Null, policy, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetAsync<T>(ref CacheKeyHandler cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return GetAsync<T>(CacheKey.Null, policy, token);
    }

    public ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ValueTask.FromResult(NullCacheEntry<IDictionary<string, T?>>.Instance);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token = default) =>
        GetCacheEntryAsync<T>(CacheKey.Null, policy, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(ref CacheKeyHandler cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return GetCacheEntryAsync<T>(CacheKey.Null, policy, token);
    }

    /// <summary>Nothing is stored, so every hash is absent.</summary>
    public ValueTask<SnapshotRead<IDictionary<string, T?>>> TryGetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return token.IsCancellationRequested
            ? ValueTask.FromCanceled<SnapshotRead<IDictionary<string, T?>>>(token)
            : ValueTask.FromResult(new SnapshotRead<IDictionary<string, T?>>(SnapshotOutcome.Absent, null));
    }

    public ValueTask<IDictionary<string, string?>?> GetMetadataAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ValueTask.FromResult<IDictionary<string, string?>?>(default);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, string?>?> GetMetadataAsync<T>(Span<char> cacheKey, CancellationToken token = default) =>
        GetMetadataAsync<T>(CacheKey.Null, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, string?>?> GetMetadataAsync<T>(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        cacheKey.Return();
        return GetMetadataAsync<T>(CacheKey.Null, token);
    }

    public ValueTask<T?> GetItemAsync<T>(CacheKey cacheKey, string field, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ValueTask.FromResult(default(T?));
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<T?> GetItemAsync<T>(Span<char> cacheKey, string field, CachePolicy? policy, CancellationToken token = default) =>
        GetItemAsync<T>(CacheKey.Null, field, policy, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<T?> GetItemAsync<T>(ref CacheKeyHandler cacheKey, string field, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return GetItemAsync<T>(CacheKey.Null, field, policy, token);
    }

    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(generator, token);

    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(generator, token);

    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(generator, token);

    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(generator, token);

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(generator, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(ref CacheKeyHandler cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnGeneratorAsync(generator, token);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(generator, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(ref CacheKeyHandler cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnGeneratorAsync(generator, token);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(generator, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(ref CacheKeyHandler cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnGeneratorAsync(generator, token);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(generator, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(ref CacheKeyHandler cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnGeneratorAsync(generator, token);
    }

    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(state, generator, token);

    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(state, generator, token);

    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(state, generator, token);

    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(state, generator, token);

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(state, generator, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(ref CacheKeyHandler cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnGeneratorAsync(state, generator, token);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(state, generator, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(ref CacheKeyHandler cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnGeneratorAsync(state, generator, token);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(state, generator, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(ref CacheKeyHandler cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnGeneratorAsync(state, generator, token);
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token = default) =>
        ReturnGeneratorAsync(state, generator, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(ref CacheKeyHandler cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnGeneratorAsync(state, generator, token);
    }

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    public ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default) => ReturnTrueAsync<T>();

    [OverloadResolutionPriority(2)]
    public ValueTask<bool> RemoveAsync<T>(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        cacheKey.Return();
        return ((IHashCache)this).RemoveAsync<T>(CacheKey.Null, token);
    }

    public ValueTask<bool> RemoveFieldsAsync<T>(CacheKey cacheKey, string[] fields, CancellationToken token = default) => ReturnTrueAsync<T>();

    /// <summary>Nothing is stored, so no guard ever holds.</summary>
    public ValueTask<ConditionalWriteResult> SetFieldsIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> fields, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default) => NotMetAsync<T>(options);

    /// <summary>Nothing is stored, so no guard ever holds.</summary>
    public ValueTask<ConditionalWriteResult> RemoveIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, CachePolicy? policy, CancellationToken token = default) => NotMetAsync<T>(default);

    public ValueTask<IReadOnlyList<CacheKey>> RemoveManyAsync<T>(IEnumerable<CacheKey> cacheKeys, CancellationToken token = default) => NoneFailedAsync<T>();

    public ValueTask<IReadOnlyList<CacheKey>> SetManyAsync<T>(IEnumerable<KeyValuePair<CacheKey, IDictionary<string, T?>>> keyValues, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default) => NoneFailedAsync<T>();

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    [OverloadResolutionPriority(-1)]
    public ValueTask<bool> SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    [OverloadResolutionPriority(2)]
    public ValueTask<bool> SetAsync<T>(ref CacheKeyHandler cacheKey, IDictionary<string, T?> values, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnTrueAsync<T>();
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<bool> SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    [OverloadResolutionPriority(2)]
    public ValueTask<bool> SetAsync<T>(ref CacheKeyHandler cacheKey, IDictionary<string, T?> values, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnTrueAsync<T>();
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<bool> SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    [OverloadResolutionPriority(2)]
    public ValueTask<bool> SetAsync<T>(ref CacheKeyHandler cacheKey, IDictionary<string, T?> values, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnTrueAsync<T>();
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<bool> SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default) => ReturnTrueAsync<T>();

    [OverloadResolutionPriority(2)]
    public ValueTask<bool> SetAsync<T>(ref CacheKeyHandler cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default)
    {
        cacheKey.Return();
        return ReturnTrueAsync<T>();
    }

    public ValueTask<bool> SetMetadataAsync<T>(CacheKey cacheKey, IDictionary<string, string?> metadata, CancellationToken token = default) => ReturnTrueAsync<T>();

    public ValueTask<TimeSpan?> TimeToLiveAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ValueTask.FromResult(default(TimeSpan?));
    }

    [OverloadResolutionPriority(-1)]
    public ValueTask<TimeSpan?> TimeToLiveAsync<T>(Span<char> cacheKey, CancellationToken token = default) =>
        TimeToLiveAsync<T>(CacheKey.Null, token);

    [OverloadResolutionPriority(2)]
    public ValueTask<TimeSpan?> TimeToLiveAsync<T>(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        cacheKey.Return();
        return TimeToLiveAsync<T>(CacheKey.Null, token);
    }

    public void Dispose()
    {
        // nothing to dispose
    }

    // Nothing is stored, so nothing fails.
    private static ValueTask<IReadOnlyList<CacheKey>> NoneFailedAsync<T>()
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ValueTask.FromResult<IReadOnlyList<CacheKey>>([]);
    }

    private static ValueTask<ConditionalWriteResult> NotMetAsync<T>(HashCacheEntryOptions options)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ConditionalWriteArguments.ThrowIfNotPositive(options);
        return ValueTask.FromResult(ConditionalWriteResult.ConditionNotMet);
    }

    private static ValueTask<bool> ReturnTrueAsync<T>()
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return ValueTask.FromResult(true);
    }

    private static async ValueTask<IDictionary<string, T?>> ReturnGeneratorAsync<T>(Func<CancellationToken, Task<IDictionary<string, T?>>> generator, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return await generator(token).ConfigureAwait(false);
    }

    private static ValueTask<IDictionary<string, T?>> ReturnGeneratorAsync<T, TState>(TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return RunAsync(state, generator, token);

        static async ValueTask<IDictionary<string, T?>> RunAsync(TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, CancellationToken token)
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            return await generator(state, token).ConfigureAwait(false);
        }
    }

    private sealed record NullCacheEntry<T> : ICacheEntry<T>
    {
        [System.Diagnostics.CodeAnalysis.SuppressMessage("SonarLint.Rule", "S3218:Inner class members should not shadow outer class names")]
        public static readonly ICacheEntry<T> Instance = new NullCacheEntry<T>();

        public T? Value => default;

        public DateTimeOffset Expiration => DateTimeOffset.MinValue;

        public IDictionary<string, string?>? Metadata => default;

        object? ICacheEntry.Value => default;

        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) =>
            NullCacheEntry<T>.Instance;
    }
}
