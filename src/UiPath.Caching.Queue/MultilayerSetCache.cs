namespace UiPath.Caching;

internal sealed class MultilayerSetCache : ISetCache
{
    private readonly ISetCache _inner;
    private readonly bool _sharedInner;
    private readonly IMemoryCache _memoryCache;
    private readonly MemorySetCache _memorySetCache;
    private readonly TimeSpan? _localMaxExpiration;
    private readonly IConnectionState _connectionState;
    private readonly bool _useLocalOnlyWhenDisconnected;
    private readonly TimeSpan? _localMaxExpirationDisconnected;
    private readonly TimeSpan? _defaultExpiration;
    private readonly TimeProvider _clock;

    public MultilayerSetCache(
        string name,
        ISetCache inner,
        IMemoryCacheFactory memoryCacheFactory,
        ISerializerProxy<byte[]> serializer,
        IMultilayerSetCacheOptions options,
        TimeProvider clock)
    {
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(memoryCacheFactory);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(options);
        Name = name;
        _inner = inner;
        _sharedInner = inner is not NullSetCache;
        _clock = clock;
        _memoryCache = memoryCacheFactory.Get(options);
        _memorySetCache = new MemorySetCache(_memoryCache, serializer, options, _clock);
        _localMaxExpiration = options.LocalMaxExpiration;
        _connectionState = options.ConnectionMonitorEnabled ? GetConnectionMonitor(inner, options.ConnectionMonitorPeriod, _clock) : NullConnectionStateMonitor.Instance;
        _useLocalOnlyWhenDisconnected = options.UseLocalOnlyWhenDisconnected && options.ConnectionMonitorEnabled;
        _localMaxExpirationDisconnected = options.LocalMaxExpirationDisconnected;
        _defaultExpiration = options.DefaultExpiration;
    }

    public string Name { get; }

    /// <summary>The shared cache beneath the memory tier, for a router that must know which Redis a set reaches.</summary>
    internal ISetCache Inner => _inner;

    public async ValueTask<bool> AddAsync<T>(CacheKey cacheKey, T item, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return await InternalAddAsync(cacheKey, item, policy, token).ConfigureAwait(false);
    }

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CachePolicy? policy, CancellationToken token = default) =>
        AddCoreAsync<T>(cacheKey, items, expiration: null, policy, token);

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        AddCoreAsync<T>(cacheKey, items, _clock.ToDateTimeOffset(CacheExpiration.ThrowIfNotPositive(expiration)), policy, token);

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        AddCoreAsync<T>(cacheKey, items, CacheExpiration.ThrowIfNotFuture(expiration, _clock.GetUtcNow()), policy, token);

    public async ValueTask<T?> PopAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var key = Key(cacheKey, token);
        if (GetInnerCacheDisconnected())
        {
            var popped = await _memorySetCache.PopAsync<T>(key, 1, token).ConfigureAwait(false);
            return popped.Count > 0 ? popped.First() : default;
        }
        var value = await DropLocalOnCancelAsync(key, _inner.PopAsync<T>(cacheKey, policy, token), token).ConfigureAwait(false);
        if (value is not null)
        {
            await _memorySetCache.RemoveAsync(key, [value], CancellationToken.None).ConfigureAwait(false);
        }
        return value;
    }

    public async ValueTask<IReadOnlyCollection<T?>> PopAsync<T>(CacheKey cacheKey, long count, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var key = Key(cacheKey, token);
        if (GetInnerCacheDisconnected())
        {
            return await _memorySetCache.PopAsync<T>(key, count, token).ConfigureAwait(false);
        }
        var values = await DropLocalOnCancelAsync(key, _inner.PopAsync<T>(cacheKey, count, policy, token), token).ConfigureAwait(false);
        if (values.Count > 0)
        {
            await _memorySetCache.RemoveAsync(key, values.Where(v => v is not null).Select(v => v!), CancellationToken.None).ConfigureAwait(false);
        }
        return values;
    }

    public async ValueTask<IReadOnlyCollection<T?>> MembersAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var key = Key(cacheKey, token);
        if (_memorySetCache.TryGetMembers<T>(key, out var members))
        {
            return LocalAnswers(key) ? members : [];
        }
        var fetched = await _inner.MembersAsync<T>(cacheKey, policy, token).ConfigureAwait(false);
        if (fetched.Count > 0)
        {
            await _memorySetCache.ReplaceAsync(key, fetched.Where(m => m is not null).Select(m => m!), LocalExpiration(), CancellationToken.None).ConfigureAwait(false);
        }
        return fetched;
    }

    public async ValueTask<bool> ContainsItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var key = Key(cacheKey, token);
        if (_memorySetCache.TryContainsItem(key, item, out var contains))
        {
            return LocalAnswers(key) && contains;
        }
        return await _inner.ContainsItemAsync(cacheKey, item, token).ConfigureAwait(false);
    }

    public async ValueTask<long> CountAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var key = Key(cacheKey, token);
        if (_memorySetCache.TryGetCount(key, out var count))
        {
            return LocalAnswers(key) ? count : 0;
        }
        return await _inner.CountAsync<T>(cacheKey, token).ConfigureAwait(false);
    }

    public async ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var key = Key(cacheKey, token);
        if (_memorySetCache.ContainsKey(key))
        {
            return LocalAnswers(key);
        }
        return await _inner.ContainsAsync<T>(cacheKey, token).ConfigureAwait(false);
    }

    public async ValueTask<bool> RemoveItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var key = Key(cacheKey, token);
        if (GetInnerCacheDisconnected())
        {
            return await _memorySetCache.RemoveAsync(key, [item], token).ConfigureAwait(false) > 0;
        }
        await _memorySetCache.RemoveAsync(key, [item], token).ConfigureAwait(false);
        return await _inner.RemoveItemAsync(cacheKey, item, token).ConfigureAwait(false);
    }

    public async ValueTask<long> RemoveItemsAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var key = Key(cacheKey, token);
        var materialized = Materialize(items);
        if (GetInnerCacheDisconnected())
        {
            return await _memorySetCache.RemoveAsync(key, materialized, token).ConfigureAwait(false);
        }
        await _memorySetCache.RemoveAsync(key, materialized, token).ConfigureAwait(false);
        return await _inner.RemoveItemsAsync(cacheKey, materialized, token).ConfigureAwait(false);
    }

    public async ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var key = Key(cacheKey, token);
        if (GetInnerCacheDisconnected())
        {
            // The local set is all there is with no Redis behind it. While Redis is away, it may still hold a set that is not here.
            return await _memorySetCache.RemoveKeyAsync(key, token).ConfigureAwait(false) || !_sharedInner;
        }
        _memorySetCache.Remove(key);
        return await _inner.RemoveAsync<T>(cacheKey, token).ConfigureAwait(false);
    }

    public void Dispose()
    {
        _memoryCache.Dispose();
        if (_connectionState is IDisposable connectionState)
        {
            connectionState.Dispose();
        }
    }

    private static IConnectionState GetConnectionMonitor(ISetCache inner, TimeSpan? period, TimeProvider clock) =>
        inner is IConnectionState state
            ? new ConnectionStateMonitor(NullTelemetryProvider.Instance, period ?? TimeSpan.FromSeconds(5), clock, state)
            : NullConnectionStateMonitor.Instance;

    private static IEnumerable<T> Materialize<T>(IEnumerable<T> items)
    {
        ArgumentNullException.ThrowIfNull(items);
        return items as IReadOnlyCollection<T> ?? items.ToArray();
    }

    private static string Key(CacheKey cacheKey, CancellationToken token)
    {
        if (cacheKey.IsNull)
        {
            throw new ArgumentNullException(nameof(cacheKey));
        }
        token.ThrowIfCancellationRequested();
        return cacheKey.Name;
    }

    private async ValueTask<long> AddCoreAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset? expiration, CachePolicy? policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return await InternalAddAsync(cacheKey, Materialize(items), expiration, policy, token).ConfigureAwait(false);
    }

    // A cancelled write may still have reached the inner cache, so the local snapshot can no longer be trusted.
    private async ValueTask<TResult> DropLocalOnCancelAsync<TResult>(string key, ValueTask<TResult> write, CancellationToken token)
    {
        try
        {
            return await write.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            _memorySetCache.Remove(key);
            throw;
        }
    }

    private bool GetInnerCacheDisconnected() => !_sharedInner || (_useLocalOnlyWhenDisconnected && !_connectionState.IsConnected);

    /// <summary>Whether the local copy of <paramref name="key"/> answers a read: while connected, or in local-only mode. Otherwise the copy is removed.</summary>
    private bool LocalAnswers(string key)
    {
        if (_connectionState.IsConnected || _useLocalOnlyWhenDisconnected)
        {
            return true;
        }
        _memorySetCache.Remove(key);
        return false;
    }

    private DateTimeOffset? LocalWriteExpiration(DateTimeOffset? requested, CachePolicy? policy)
    {
        // Memory-only this is the whole answer, so the floor applies here; with a Redis inner it only caps L1.
        requested ??= FromTtl(policy?.DistributedExpiration
            ?? _defaultExpiration
            ?? (!_sharedInner ? CachePolicy.DefaultDistributedExpiration : null));
        return !_sharedInner ? requested : DisconnectedExpiration(requested);
    }

    private async ValueTask<bool> InternalAddAsync<T>(CacheKey cacheKey, T item, CachePolicy? policy, CancellationToken token)
    {
        var key = Key(cacheKey, token);
        if (GetInnerCacheDisconnected())
        {
            return await _memorySetCache.AddAsync(key, [item], LocalWriteExpiration(null, policy), token).ConfigureAwait(false) > 0;
        }
        var added = ConfiguredWriteExpiration(policy) is { } deadline
            ? await DropLocalOnCancelAsync(key, _inner.AddAsync(cacheKey, [item], deadline, policy, token), token).ConfigureAwait(false) > 0
            : await DropLocalOnCancelAsync(key, _inner.AddAsync(cacheKey, item, policy, token), token).ConfigureAwait(false);
        await _memorySetCache.AddAsync(key, [item], CancellationToken.None).ConfigureAwait(false);
        return added;
    }

    private async ValueTask<long> InternalAddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset? expiration, CachePolicy? policy, CancellationToken token)
    {
        var key = Key(cacheKey, token);
        if (GetInnerCacheDisconnected())
        {
            return await _memorySetCache.AddAsync(key, items, LocalWriteExpiration(expiration, policy), token).ConfigureAwait(false);
        }
        var added = (expiration ?? ConfiguredWriteExpiration(policy)) is { } deadline
            ? await DropLocalOnCancelAsync(key, _inner.AddAsync(cacheKey, items, deadline, policy, token), token).ConfigureAwait(false)
            : await DropLocalOnCancelAsync(key, _inner.AddAsync(cacheKey, items, policy, token), token).ConfigureAwait(false);
        await _memorySetCache.AddAsync(key, items, CancellationToken.None).ConfigureAwait(false);
        return added;
    }

    /// <summary>This provider's <see cref="IMultilayerSetCacheOptions.DefaultExpiration"/> as the L2 write deadline when neither the caller nor the policy named one. Memory-only, the inner is a no-op and the local tier resolves it.</summary>
    private DateTimeOffset? ConfiguredWriteExpiration(CachePolicy? policy) =>
        _sharedInner && policy?.DistributedExpiration is null && _defaultExpiration is { } configured
            ? _clock.ToDateTimeOffset(configured)
            : null;

    private DateTimeOffset? DisconnectedExpiration(DateTimeOffset? requested)
    {
        if (!_localMaxExpirationDisconnected.HasValue)
        {
            return requested;
        }
        var cap = _clock.ToDateTimeOffset(_localMaxExpirationDisconnected.Value);
        return requested.HasValue && requested.Value < cap ? requested.Value : cap;
    }

    private DateTimeOffset? FromTtl(TimeSpan? ttl) =>
        ttl.HasValue ? _clock.ToDateTimeOffset(ttl.Value) : null;

    private DateTimeOffset? LocalExpiration() =>
        _localMaxExpiration.HasValue ? _clock.ToDateTimeOffset(_localMaxExpiration.Value) : null;
}
