namespace UiPath.Caching.Tests.Fakes;

/// <summary>Minimal in-memory <see cref="ICache"/> whose batch <c>GetOrAddAsync</c> overloads forward to <see cref="BatchGetOrAdd"/>, as an implementation outside the library would.</summary>
internal class DictionaryCache : ICache
{
    private readonly Dictionary<CacheKey, object?> _store = [];

    public string Name => "dictionary";

    public bool CacheNullValues { get; set; } = true;

    public int GetCacheEntriesCalls { get; private set; }

    public int SetCalls { get; private set; }

    public int ReadCalls { get; private set; }

    public IEnumerable<CacheKey> Keys => _store.Keys;

    public int TryAddCalls { get; private set; }

    public List<CacheKey> GetOrAddKeys { get; } = [];

    public List<CacheKey[]> SetKeySets { get; } = [];

    public void Seed<T>(CacheKey key, T? value) => _store[key] = value;

    public bool Contains(CacheKey key) => _store.ContainsKey(key);

    public T? Read<T>(CacheKey key) => _store.TryGetValue(key, out var v) ? (T?)v : default;

    public ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> GetCacheEntriesAsync<T>(
        CacheKey[] cacheKeys, CachePolicy? policy, CancellationToken token = default)
    {
        GetCacheEntriesCalls++;
        var results = cacheKeys
            .Select(k => new KeyValuePair<CacheKey, ICacheEntry<T?>>(
                k,
                _store.TryGetValue(k, out var v)
                    ? new TestCacheEntry<T?> { Value = (T?)v, Expiration = DateTimeOffset.MaxValue, Found = true }
                    : new TestCacheEntry<T?> { Value = default, Expiration = DateTimeOffset.MinValue }))
            .ToArray();
        return ValueTask.FromResult(results);
    }

    public ValueTask<ICacheEntry<T?>> GetCacheEntryAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        ReadCalls++;
        return ValueTask.FromResult<ICacheEntry<T?>>(_store.TryGetValue(cacheKey, out var v)
            ? new TestCacheEntry<T?> { Value = (T?)v, Expiration = DateTimeOffset.MaxValue, Found = true }
            : new TestCacheEntry<T?> { Value = default, Expiration = DateTimeOffset.MinValue });
    }

    public ValueTask<T?> GetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) =>
        ValueTask.FromResult(Read<T>(cacheKey));

    public ValueTask<KeyValuePair<CacheKey, T?>[]> GetAsync<T>(CacheKey[] cacheKeys, CachePolicy? policy, CancellationToken token = default) =>
        ValueTask.FromResult(cacheKeys.Select(k => new KeyValuePair<CacheKey, T?>(k, Read<T>(k))).ToArray());

    public ValueTask<T?> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token = default) =>
        throw new NotSupportedException();

    public ValueTask<T?> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        throw new NotSupportedException();

    public ValueTask<T?> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        throw new NotSupportedException();

    public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token = default)
    {
        GetOrAddKeys.Add(cacheKey);
        return new ValueTask<T?>(generator(state, token));
    }

    public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        throw new NotSupportedException();

    public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        throw new NotSupportedException();

    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull
        => BatchGetOrAdd.RunAsync(this, entries, generator, (pairs, t) => SetAsync(pairs, policy, t), policy, token);

    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull
        => BatchGetOrAdd.RunAsync(this, entries, generator, (pairs, t) => SetAsync(pairs, expiration, policy, t), policy, token);

    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull
        => BatchGetOrAdd.RunAsync(this, entries, generator, (pairs, t) => SetAsync(pairs, expiration, policy, t), policy, token);

    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull
        => BatchGetOrAdd.RunAsync(this, entries, argument, generator, (pairs, t) => SetAsync(pairs, policy, t), true, policy, token);

    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull
        => BatchGetOrAdd.RunAsync(this, entries, argument, generator, (pairs, t) => SetAsync(pairs, expiration, policy, t), true, policy, token);

    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull
        => BatchGetOrAdd.RunAsync(this, entries, argument, generator, (pairs, t) => SetAsync(pairs, expiration, policy, t), true, policy, token);

    public ValueTask<T?> GetOrAddWithExpirationAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy? policy, CancellationToken token = default) =>
        GetOrAddWithExpirationAsync(cacheKey, generator, static (g, ct) => g(ct), policy, token);

    public async ValueTask<T?> GetOrAddWithExpirationAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy? policy, CancellationToken token = default)
    {
        if (_store.TryGetValue(cacheKey, out var cached))
        {
            return (T?)cached;
        }

        var generated = await generator(state, token);
        _store[cacheKey] = generated.Value;
        return generated.Value;
    }

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, CachePolicy? policy, CancellationToken token = default) =>
        SetAsync([new KeyValuePair<CacheKey, T?>(cacheKey, value)], policy, token);

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        SetAsync([new KeyValuePair<CacheKey, T?>(cacheKey, value)], policy, token);

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        SetAsync([new KeyValuePair<CacheKey, T?>(cacheKey, value)], policy, token);

    public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        SetAsync(keyValues, policy, token);

    public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        SetAsync(keyValues, policy, token);

    public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, CachePolicy? policy, CancellationToken token = default)
    {
        SetCalls++;
        SetKeySets.Add(keyValues.Select(kv => kv.Key).ToArray());
        foreach (var kv in keyValues)
        {
            if (kv.Value is null && !CacheNullValues)
            {
                _store.Remove(kv.Key);
                continue;
            }
            _store[kv.Key] = kv.Value;
        }
        return ValueTask.FromResult(true);
    }

    public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, CachePolicy? policy, CancellationToken token = default)
    {
        TryAddCalls++;
        if (value is null && !CacheNullValues)
        {
            return ValueTask.FromResult(false);
        }
        return ValueTask.FromResult(_store.TryAdd(cacheKey, value));
    }

    public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        TryAddAsync(cacheKey, value, policy, token);

    public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        TryAddAsync(cacheKey, value, policy, token);

    public ValueTask<FillResult<T>> TryFillAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        ValueTask.FromResult(_store.TryGetValue(cacheKey, out var held)
            ? new FillResult<T>(FillOutcome.Existed, (T?)held)
            : new FillResult<T>(_store.TryAdd(cacheKey, value) ? FillOutcome.Added : FillOutcome.Failed, default));

    public ValueTask<FillResult<T>> TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        TryFillAsync(cacheKey, value, TimeSpan.MaxValue, policy, token);

    public ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        if (!_store.TryGetValue(cacheKey, out var held))
        {
            _store[cacheKey] = value;
            return ValueTask.FromResult(new ChangeResult<T>(ChangeOutcome.Filled, value));
        }

        if (comparer.Equals((T)held!, value!))
        {
            return ValueTask.FromResult(new ChangeResult<T>(ChangeOutcome.Unchanged, (T?)held));
        }

        _store[cacheKey] = value;
        return ValueTask.FromResult(new ChangeResult<T>(ChangeOutcome.Replaced, value));
    }

    public ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        SetIfChangedAsync(cacheKey, value, comparer, TimeSpan.MaxValue, policy, token);


    public ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default) =>
        ValueTask.FromResult(_store.Remove(cacheKey));

    public ValueTask<bool> RemoveAsync<T>(CacheKey[] cacheKey, CancellationToken token = default)
    {
        foreach (var k in cacheKey) { _store.Remove(k); }
        return ValueTask.FromResult(true);
    }

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult(true);

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult(true);

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) => ValueTask.FromResult(true);

    public ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default) => ValueTask.FromResult(_store.ContainsKey(cacheKey));

    public ValueTask<TimeSpan?> TimeToLiveAsync<T>(CacheKey cacheKey, CancellationToken token = default) => ValueTask.FromResult<TimeSpan?>(null);

    public ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(CacheKey cacheKey, CancellationToken token = default) => ValueTask.FromResult<DateTimeOffset?>(null);

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    protected virtual void Dispose(bool disposing)
    {
    }
}
