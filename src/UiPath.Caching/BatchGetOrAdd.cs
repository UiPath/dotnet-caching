namespace UiPath.Caching;

/// <summary>The batch <c>GetOrAddAsync</c> of <see cref="ICache"/>, for an implementation to forward its three overloads to.</summary>
public static class BatchGetOrAdd
{
    /// <summary>Validates every argument synchronously, before the cache is touched, then runs the batch.</summary>
    public static ValueTask<KeyValuePair<TState, T?>[]> RunAsync<T, TState>(
        ICache cache,
        KeyValuePair<CacheKey, TState>[] entries,
        Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        Func<KeyValuePair<CacheKey, T?>[], CancellationToken, ValueTask<bool>> setAsync,
        CachePolicy? policy,
        CancellationToken token)
        where TState : notnull
    {
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(entries);
        ArgumentNullException.ThrowIfNull(generator);
        ArgumentNullException.ThrowIfNull(setAsync);
        NotCacheableException.ThrowIfNotCacheable<T>();
        return RunCoreAsync(cache, entries, generator, DirectBatch<T, TState>.Invoke, setAsync, true, policy, token);
    }

    /// <summary>As <see cref="RunAsync{T, TState}"/>, handing the generator <paramref name="argument"/> instead of a closure.</summary>
    internal static ValueTask<KeyValuePair<TState, T?>[]> RunAsync<T, TState, TArg>(
        ICache cache,
        KeyValuePair<CacheKey, TState>[] entries,
        TArg argument,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        Func<KeyValuePair<CacheKey, T?>[], CancellationToken, ValueTask<bool>> setAsync,
        bool storeNulls,
        CachePolicy? policy,
        CancellationToken token)
        where TState : notnull
    {
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(entries);
        ArgumentNullException.ThrowIfNull(generator);
        ArgumentNullException.ThrowIfNull(setAsync);
        NotCacheableException.ThrowIfNotCacheable<T>();
        return RunCoreAsync(cache, entries, argument, generator, setAsync, storeNulls, policy, token);
    }

    private static async ValueTask<KeyValuePair<TState, T?>[]> RunCoreAsync<T, TState, TArg>(
        ICache cache,
        KeyValuePair<CacheKey, TState>[] entries,
        TArg argument,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        Func<KeyValuePair<CacheKey, T?>[], CancellationToken, ValueTask<bool>> setAsync,
        bool storeNulls,
        CachePolicy? policy,
        CancellationToken token)
        where TState : notnull
    {
        var (states, keys, representative, probeKeys) = DistinctEntries(entries);
        if (states.Count == 0)
        {
            return [];
        }

        var probe = await cache.GetCacheEntriesAsync<T>(probeKeys.ToArray(), policy, token).ConfigureAwait(false);
        var valueByKey = IndexFoundValues<T>(probe);

        var missKeys = probeKeys.Where(k => !valueByKey.ContainsKey(k)).ToArray();
        if (missKeys.Length > 0)
        {
            await GenerateAndStoreMissesAsync(missKeys, representative, valueByKey, argument, generator, setAsync, storeNulls, token).ConfigureAwait(false);
        }

        var results = new KeyValuePair<TState, T?>[states.Count];
        for (var i = 0; i < states.Count; i++)
        {
            valueByKey.TryGetValue(keys[i], out var value);
            results[i] = new KeyValuePair<TState, T?>(states[i], value);
        }
        return results;
    }

    /// <summary>De-duplicates states for the result and keys for the cache, in first-occurrence order.</summary>
    private static (List<TState> States, List<CacheKey> Keys, Dictionary<CacheKey, TState> Representative, List<CacheKey> ProbeKeys) DistinctEntries<TState>(
        KeyValuePair<CacheKey, TState>[] entries)
        where TState : notnull
    {
        var states = new List<TState>(entries.Length);
        var keys = new List<CacheKey>(entries.Length);
        var seenStates = new HashSet<TState>(entries.Length);
        var representative = new Dictionary<CacheKey, TState>(entries.Length);
        var probeKeys = new List<CacheKey>(entries.Length);
        foreach (var entry in entries)
        {
            if (!seenStates.Add(entry.Value))
            {
                continue;
            }
            states.Add(entry.Value);
            keys.Add(entry.Key);
            if (representative.TryAdd(entry.Key, entry.Value))
            {
                probeKeys.Add(entry.Key);
            }
        }
        return (states, keys, representative, probeKeys);
    }

    /// <summary>Indexes the probe's hits by key, since <see cref="ICache"/> promises no ordering.</summary>
    private static Dictionary<CacheKey, T?> IndexFoundValues<T>(KeyValuePair<CacheKey, ICacheEntry<T?>>[] probe)
    {
        var valueByKey = new Dictionary<CacheKey, T?>(probe.Length);
        foreach (var pair in probe)
        {
            if (pair.Value is { Found: true } entry)
            {
                valueByKey[pair.Key] = entry.Value;
            }
        }
        return valueByKey;
    }

    /// <summary>Generates the missing keys' values, writes them back, and adds them to <paramref name="valueByKey"/>.</summary>
    private static async ValueTask GenerateAndStoreMissesAsync<T, TState, TArg>(
        CacheKey[] missKeys,
        Dictionary<CacheKey, TState> representative,
        Dictionary<CacheKey, T?> valueByKey,
        TArg argument,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        Func<KeyValuePair<CacheKey, T?>[], CancellationToken, ValueTask<bool>> setAsync,
        bool storeNulls,
        CancellationToken token)
        where TState : notnull
    {
        var requestStates = Array.ConvertAll(missKeys, k => representative[k]);
        var keyOfRequest = new Dictionary<TState, CacheKey>(missKeys.Length);
        for (var i = 0; i < missKeys.Length; i++)
        {
            keyOfRequest[requestStates[i]] = missKeys[i];
        }

        var produced = await generator(argument, requestStates, token).ConfigureAwait(false);

        var claimed = new HashSet<TState>(missKeys.Length);
        var toStore = new List<KeyValuePair<CacheKey, T?>>(missKeys.Length);
        foreach (var pair in produced ?? [])
        {
            if (!keyOfRequest.TryGetValue(pair.Key, out var key) || !claimed.Add(pair.Key))
            {
                continue;
            }
            valueByKey[key] = pair.Value;
            if (storeNulls || !CacheValueHelpers.IsDefault(pair.Value))
            {
                toStore.Add(new KeyValuePair<CacheKey, T?>(key, pair.Value));
            }
        }

        if (toStore.Count > 0)
        {
            await setAsync(toStore.ToArray(), token).ConfigureAwait(false);
        }
    }
}
