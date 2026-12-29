using System.Collections.Immutable;

namespace UiPath.Caching;

internal sealed partial class MultilayerHashCache
{
    [OverloadResolutionPriority(1)]
    public ValueTask<T?> GetItemAsync<T>(CacheKey cacheKey, string field, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ICacheEntry<IDictionary<string, T?>>? local = null;
        var probe = token.IsCancellationRequested ? LocalProbe.Unavailable : ProbeLocal<T>(cacheKey, out local);
        if (probe == LocalProbe.Hit && TryGetItem(local!, field, out var item))
        {
            return new ValueTask<T?>(item);
        }

        return GetItemMissAsync<T>(cacheKey, field, policy, localMissed: probe == LocalProbe.Miss, token);
    }

    public ValueTask<T?> GetItemAsync<T>(Span<char> cacheKey, string field, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        // The hash key path observes cancellation first, before the key and the strategy.
        token.ThrowIfCancellationRequested();
        if (TryGetLocal<T>(cacheKey, out var local) && TryGetItem(local, field, out var item))
        {
            return new ValueTask<T?>(item);
        }

        return GetItemAsync<T>(new CacheKey(cacheKey), field, policy, token);
    }

    [OverloadResolutionPriority(1)]
    public async ValueTask<IDictionary<string, T?>> GetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ICacheEntry<IDictionary<string, T?>>? local = null;
        var probe = token.IsCancellationRequested ? LocalProbe.Unavailable : ProbeLocal<T>(cacheKey, out local);
        if (probe == LocalProbe.Hit)
        {
            return local!.Value ?? Empty<T>();
        }

        policy ??= _defaultPolicy;
        var cacheEntry = await GetCacheEntryAsync<T>(_entryBuilder.BuildEntryOptions<T>(cacheKey, token), policy, localMissed: probe == LocalProbe.Miss).ConfigureAwait(false);
        return cacheEntry.Value ?? Empty<T>();
    }

    public ValueTask<IDictionary<string, T?>> GetAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        token.ThrowIfCancellationRequested();
        if (TryGetLocal<T>(cacheKey, out var local))
        {
            return new ValueTask<IDictionary<string, T?>>(local.Value ?? Empty<T>());
        }

        return GetAsync<T>(new CacheKey(cacheKey), policy, token);
    }

    public async ValueTask<IDictionary<string, T?>> GetAsync<T>(CacheKey cacheKey, string[] fields, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        policy ??= _defaultPolicy;
        var cacheEntry = await GetCacheEntryAsync<T>(_entryBuilder.BuildEntryOptions<T>(cacheKey, fields, default, token: token), policy);
        return cacheEntry?.Value ?? Empty<T>();
    }

    public ValueTask<IDictionary<string, T?>> GetAsync<T>(Span<char> cacheKey, string[] fields, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        token.ThrowIfCancellationRequested();
        if (TryGetLocal<T>(cacheKey, out var local))
        {
            return new ValueTask<IDictionary<string, T?>>(local.Value is null ? Empty<T>() : SelectFields(local.Value, fields));
        }

        return GetAsync<T>(new CacheKey(cacheKey), fields, policy, token);
    }

    [OverloadResolutionPriority(1)]
    public ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ICacheEntry<IDictionary<string, T?>>? local = null;
        var probe = token.IsCancellationRequested ? LocalProbe.Unavailable : ProbeLocal<T>(cacheKey, out local);
        if (probe == LocalProbe.Hit)
        {
            return new ValueTask<ICacheEntry<IDictionary<string, T?>>>(local!);
        }

        policy ??= _defaultPolicy;
        return GetCacheEntryAsync<T>(_entryBuilder.BuildEntryOptions<T>(cacheKey, token), policy, localMissed: probe == LocalProbe.Miss);
    }

    public ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        token.ThrowIfCancellationRequested();
        if (TryGetLocal<T>(cacheKey, out var local))
        {
            return new ValueTask<ICacheEntry<IDictionary<string, T?>>>(local);
        }

        return GetCacheEntryAsync<T>(new CacheKey(cacheKey), policy, token);
    }

    public ValueTask<SnapshotRead<IDictionary<string, T?>>> TryGetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) =>
        token.IsCancellationRequested ? HashSnapshots.Cancelled<T>(token) : HashSnapshots.OfAsync(GetCacheEntryAsync<T>(cacheKey, policy, token));

    private static bool TryGetOrdinalField<T>(IDictionary<string, T?>? values, string field, out T? value)
    {
        ArgumentNullException.ThrowIfNull(field);
        if (values is null)
        {
            value = default;
            return false;
        }

        if (values is Dictionary<string, T?> dict && ReferenceEquals(dict.Comparer, EqualityComparer<string>.Default))
        {
            return dict.TryGetValue(field, out value);
        }

        if (values is ImmutableDictionary<string, T?> immutable && ReferenceEquals(immutable.KeyComparer, EqualityComparer<string>.Default))
        {
            return immutable.TryGetValue(field, out value);
        }

        foreach (var (name, candidate) in values)
        {
            if (string.Equals(name, field, StringComparison.Ordinal))
            {
                value = candidate;
                return true;
            }
        }

        value = default;
        return false;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> GetItemMissAsync<T>(CacheKey cacheKey, string field, CachePolicy? policy, bool localMissed, CancellationToken token)
    {
        policy ??= _defaultPolicy;
        var cacheEntry = await GetCacheEntryAsync<T>(_entryBuilder.BuildEntryOptions<T>(cacheKey, token), policy, localMissed).ConfigureAwait(false);
        return TryGetOrdinalField(cacheEntry.Value, field, out var value) ? value : default;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(InternalHashCacheEntryOptions options, CachePolicy policy, bool localMissed = false)
    {
        if (!localMissed && _memoryCache.TryGetValue<ICacheEntry<IDictionary<string, T?>>>(options.CacheKey.Name, out var cacheEntry) && !Foreign(cacheEntry))
        {
            LogFoundLocal(Logged(options, typeof(T)));
            if (_connectionState.IsConnected)
            {
                MarkRead(cacheEntry);
                return Filter(cacheEntry!, options);
            }
            else if (_useLocalOnlyWhenDisconnected)
            {
                LogUsingLocalCopyDisconnected(Logged(options, typeof(T)));
                MarkRead(cacheEntry);
                return Filter(cacheEntry!, options);
            }
            else
            {
                RemoveLocal(options.CacheKey.Name);
                LogReturningDefaultDisconnected(Logged(options, typeof(T)));
                return new UnansweredEntry<IDictionary<string, T?>>(_cacheEntryFactory.Create<IDictionary<string, T?>>(Empty<T>(), default, default));
            }
        }

        var fetched = await Layered<T>().FetchInnerAsync(options, policy).ConfigureAwait(false);
        if (!fetched.Found)
        {
            return fetched;
        }

        options.Expiration = fetched.Expiration;
        options.Metadata = fetched.Metadata;
        return Filter(fetched, options);
    }

    private ICacheEntry<IDictionary<string, T?>> Filter<T>(ICacheEntry<IDictionary<string, T?>> cacheEntry, InternalHashCacheEntryOptions options)
    {
        if (options.Fields == null || cacheEntry.Value == null)
        {
            return cacheEntry;
        }
        return CreateEntry(SelectFields(cacheEntry.Value, options.Fields), options);
    }

    private ICacheEntry<IDictionary<string, T?>> CreateEntry<T>(IDictionary<string, T?> values, InternalHashCacheEntryOptions options) =>
        _cacheEntryFactory.Create<IDictionary<string, T?>>(values.ToImmutableDictionary(), options.Expiration, options.Metadata?.ToImmutableDictionary());
}
