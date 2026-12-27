using System.Runtime.ExceptionServices;

namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    [OverloadResolutionPriority(1)]
    public ValueTask<T?> GetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ICacheEntry<T>? local = null;
        var probe = token.IsCancellationRequested ? LocalProbe.Unavailable : ProbeLocal<T>(cacheKey, token, out local);
        if (probe == LocalProbe.Hit)
        {
            return new ValueTask<T?>(local!.Value);
        }

        policy ??= _defaultPolicy;
        if (probe == LocalProbe.Miss && !_sharedInner)
        {
            return new ValueTask<T?>(policy.FailSafeAllowStaleReads == true && ReadKept<T>(cacheKey, policy) is { } kept ? kept.Value : default);
        }

        var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, _clock.ToDateTimeOffset(_multiLayerCacheOptions.DefaultExpiration), token);
        var checkLocal = probe != LocalProbe.Miss;
        return _sharedInner && ServesStaleReads(policy)
            ? GetInnerOrStaleAsync<T>(options, policy, checkLocal)
            : GetInnerAsync<T>(options, policy, checkLocal);
    }

    public ValueTask<T?> GetAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        if (TryGetLocal<T>(cacheKey, token, out var local))
        {
            return new ValueTask<T?>(local.Value);
        }

        return GetAsync<T>(new CacheKey(cacheKey), policy, token);
    }

    public ValueTask<KeyValuePair<CacheKey, T?>[]> GetAsync<T>(CacheKey[] cacheKeys, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        policy ??= _defaultPolicy;
        var options = Array.ConvertAll(cacheKeys, k => _entryBuilder.BuildEntryOptions<T>(k, default, token));
        return GetInnerAsync<T>(options, policy, token);
    }

    async ValueTask<TItem[]> IPositionalReadTier.GetByPositionAsync<T, TShape, TItem>(CacheKey[] keys, CachePolicy? policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var options = Array.ConvertAll(keys, k => _entryBuilder.BuildEntryOptions<T>(k, default, token));
        var entries = await GetCacheEntriesInnerAsync<T>(options, policy ?? _defaultPolicy, token).ConfigureAwait(false);
        var values = new TItem[entries.Length];
        for (var i = 0; i < entries.Length; i++)
        {
            values[i] = TShape.Of(entries[i].Key, entries[i].Value.Value);
        }

        return values;
    }

    [OverloadResolutionPriority(1)]
    public ValueTask<ICacheEntry<T?>> GetCacheEntryAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ICacheEntry<T?>? local = null;
        var probe = token.IsCancellationRequested ? LocalProbe.Unavailable : ProbeLocal<T?>(cacheKey, token, out local);
        if (probe == LocalProbe.Hit)
        {
            return new ValueTask<ICacheEntry<T?>>(EntryValidators.PublicEntry(local!));
        }

        if (probe == LocalProbe.Miss && !_sharedInner)
        {
            var effective = policy ?? _defaultPolicy;
            return new ValueTask<ICacheEntry<T?>>(effective.FailSafeAllowStaleReads == true && ReadKept<T>(cacheKey, effective) is { } kept ? kept : NullCache.NullCacheEntry<T?>.Instance);
        }

        return GetCacheEntryMissAsync<T>(cacheKey, policy, token, checkLocal: probe != LocalProbe.Miss);
    }

    public ValueTask<ICacheEntry<T?>> GetCacheEntryAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        if (!token.IsCancellationRequested && TryGetLocal<T?>(cacheKey, token, out var local))
        {
            return new ValueTask<ICacheEntry<T?>>(EntryValidators.PublicEntry(local));
        }

        return GetCacheEntryAsync<T>(new CacheKey(cacheKey), policy, token);
    }

    public async ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> GetCacheEntriesAsync<T>(CacheKey[] cacheKeys, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        policy ??= _defaultPolicy;
        var options = Array.ConvertAll(cacheKeys, k => _entryBuilder.BuildEntryOptions<T>(k, default, token));
        var entries = await GetCacheEntriesInnerAsync<T>(options, policy, token).ConfigureAwait(false);
        for (var index = 0; index < entries.Length; index++)
        {
            var entry = entries[index];
            entries[index] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(entry.Key, EntryValidators.PublicEntry(entry.Value));
        }

        return entries;
    }

    [OverloadResolutionPriority(1)]
    public async ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        if (!token.IsCancellationRequested && TryGetLocal<T>(cacheKey, token, out _))
        {
            return true;
        }

        var cacheEntryOptions = _entryBuilder.BuildEntryOptions<T>(cacheKey, default, token);
        try
        {
            return (_memoryCache.TryGetValue(cacheEntryOptions.CacheKey.Name, out var held) && Live(held)) || await _innerCache.ContainsAsync<T>(cacheEntryOptions.CacheKey, cacheEntryOptions.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cacheEntryOptions.Token.IsCancellationRequested))
        {
            LogInnerCacheContainsError(ex, Logged(cacheKey, typeof(T)));
            return false;
        }
    }

    public ValueTask<bool> ContainsAsync<T>(Span<char> cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return !token.IsCancellationRequested && TryGetLocal<T>(cacheKey, token, out _)
            ? new ValueTask<bool>(true)
            : ContainsAsync<T>(new CacheKey(cacheKey), token);
    }

    public async ValueTask<TimeSpan?> TimeToLiveAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var cacheEntryOptions = _entryBuilder.BuildEntryOptions<T>(cacheKey, default, token);
        return _memoryCache.TryGetValue<ICacheEntry>(cacheEntryOptions.CacheKey.Name, out var value) && Live(value)
            ? LocalTimeToLive(value)
            : await _innerCache.TimeToLiveAsync<T>(cacheEntryOptions.CacheKey, token);
    }

    public ValueTask<TimeSpan?> TimeToLiveAsync<T>(Span<char> cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return !token.IsCancellationRequested && TryGetLocal<T>(cacheKey, token, out var local)
            ? new ValueTask<TimeSpan?>(LocalTimeToLive(local))
            : TimeToLiveAsync<T>(new CacheKey(cacheKey), token);
    }

    public async ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var cacheEntryOptions = _entryBuilder.BuildEntryOptions<T>(cacheKey, default, token);

        return _memoryCache.TryGetValue<ICacheEntry>(cacheEntryOptions.CacheKey.Name, out var value) && Live(value)
            ? LocalExpireTime(value)
            : await _innerCache.ExpireTimeAsync<T>(cacheEntryOptions.CacheKey, token);
    }

    public ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(Span<char> cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return !token.IsCancellationRequested && TryGetLocal<T>(cacheKey, token, out var local)
            ? new ValueTask<DateTimeOffset?>(LocalExpireTime(local))
            : ExpireTimeAsync<T>(new CacheKey(cacheKey), token);
    }

    private static async ValueTask<T?> ValueOfAsync<T>(ValueTask<object?> entry) =>
        ((ICacheEntry<T?>)(await entry.ConfigureAwait(false))!).Value;

    /// <summary>Reports a failure through the task, as an async method does, for the methods that are not async.</summary>
    private static async ValueTask<T?> FailedAsync<T>(Exception failure)
    {
        await Task.CompletedTask.ConfigureAwait(false);
        ExceptionDispatchInfo.Throw(failure);
        return default;
    }

    private static KeyValuePair<CacheKey, T?>[] Trim<T>(KeyValuePair<CacheKey, T?>[] results, int count) =>
        count == results.Length ? results : results[..count];

    /// <summary>The life left of a local entry; for an observed one, no longer than its freshness bound on the monotonic clock.</summary>
    private TimeSpan? LocalTimeToLive(ICacheEntry? entry)
    {
        if (entry is null)
        {
            return null;
        }

        var left = entry.Expiration.Subtract(_clock.GetUtcNow());
        if (entry is ObservedEntry observed)
        {
            var bound = _clock.GetElapsedTime(_clock.GetTimestamp(), observed.Observed.FreshUntil);
            return bound < left ? bound : left;
        }

        return left;
    }

    /// <summary>The expiration of a local entry; for an observed one, now plus <see cref="LocalTimeToLive"/>.</summary>
    private DateTimeOffset? LocalExpireTime(ICacheEntry? entry) =>
        entry is ObservedEntry ? _clock.GetUtcNow() + LocalTimeToLive(entry) : entry?.Expiration;

    private async ValueTask<KeyValuePair<CacheKey, T?>[]> GetInnerAsync<T>(CacheEntryOptions[] options, CachePolicy policy, CancellationToken token = default)
    {
        KeyValuePair<CacheKey, T?>[]? results = null;
        var count = 0;
        List<CacheEntryOptions>? cacheEntriesToFetch = null;
        foreach (var option in options)
        {
            if (!TryReadLocal<T>(option, out var local))
            {
                (cacheEntriesToFetch ??= []).Add(option);
                continue;
            }

            if (local is not null)
            {
                results ??= new KeyValuePair<CacheKey, T?>[options.Length];
                results[count++] = new(option.CacheKey, local.Value);
            }
        }

        if (cacheEntriesToFetch is null)
        {
            return results is null ? [] : Trim(results, count);
        }

        var keys = cacheEntriesToFetch.Select(c => c.CacheKey).ToArray();
        var marks = MarkInnerReads(keys, cacheEntriesToFetch[0].TopicKey);
        var fetched = await _innerCache.GetCacheEntriesAsync<T>(keys, policy, token).ConfigureAwait(false);

        results ??= new KeyValuePair<CacheKey, T?>[keys.Length];
        for (int i = 0; i < keys.Length; i++)
        {
            var entry = fetched[i].Value;
            var key = fetched[i].Key;
            results[count++] = new(key, entry.Value);

            if (!entry.Found)
            {
                continue;
            }

            LogFoundInnerCacheCopy(LoggedComposed(key, typeof(T)));
            KeepInnerRead(cacheEntriesToFetch[i], marks?[i] ?? 0, entry, policy);
        }

        return Trim(results, count);
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> GetInnerAsync<T>(CacheEntryOptions options, CachePolicy policy, bool checkLocal = true)
    {
        if (checkLocal && _memoryCache.TryGetValue<ICacheEntry<T>>(options.CacheKey.Name, out var entry) && Live(entry))
        {
            LogFoundLocal(Logged(options, typeof(T)));
            if(_connectionState.IsConnected)
            {
                MarkRead(entry);
                return entry!.Value;
            }
            else if (_useLocalOnlyWhenDisconnected)
            {
                LogUsingPrimaryOnlyWhenDisconnected(Logged(options, typeof(T)));
                MarkRead(entry);
                return entry!.Value;
            }
            else
            {
                LogReturningDefaultDisconnected(Logged(options, typeof(T)));
                RemoveLocal(options.CacheKey.Name);
                return default;
            }
        }

        var fetched = await Layered<T>().FetchInnerAsync(options, policy).ConfigureAwait(false);
        if (fetched.Found)
        {
            return fetched.Value;
        }

        return !_sharedInner && policy.FailSafeAllowStaleReads == true && ReadKept<T>(options.CallerKey, policy) is { } kept ? kept.Value : default;
    }

    /// <summary>Whether the local layer settled the option: false to fetch it, true with a null entry when it was dropped.</summary>
    private bool TryReadLocal<T>(CacheEntryOptions option, out ICacheEntry<T>? local)
    {
        local = null;
        if (!_memoryCache.TryGetValue<ICacheEntry<T>>(option.CacheKey.Name, out var entry) || !Live(entry))
        {
            return false;
        }

        LogFoundLocal(Logged(option, typeof(T)));
        if (!_connectionState.IsConnected)
        {
            if (!_useLocalOnlyWhenDisconnected)
            {
                LogReturningDefaultDisconnected(Logged(option, typeof(T)));
                RemoveLocal(option.CacheKey.Name);
                return true;
            }

            LogUsingPrimaryOnlyWhenDisconnected(Logged(option, typeof(T)));
        }

        MarkRead(entry);
        local = entry;
        return true;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<ICacheEntry<T?>> GetCacheEntryMissAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token, bool checkLocal = true)
    {
        policy ??= _defaultPolicy;
        var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, _clock.ToDateTimeOffset(_multiLayerCacheOptions.DefaultExpiration), token);
        if (_sharedInner && ServesStaleReads(policy))
        {
            return await GetCacheEntryInnerOrStaleAsync<T>(options, policy, checkLocal).ConfigureAwait(false);
        }

        var entry = await GetCacheEntryInnerAsync<T>(options, policy, checkLocal).ConfigureAwait(false);
        if (!entry.Found && !_sharedInner && policy.FailSafeAllowStaleReads == true && ReadKept<T>(cacheKey, policy) is { } kept)
        {
            return kept;
        }

        return PublicMiss(entry);
    }

    private bool TryReadLocalBatchEntry<T>(CacheEntryOptions option, out ICacheEntry<T?>? entry)
    {
        if (!_memoryCache.TryGetValue(option.CacheKey.Name, out entry) || !Live(entry))
        {
            return false;
        }

        LogFoundLocal(Logged(option, typeof(T)));
        if (_connectionState.IsConnected || _useLocalOnlyWhenDisconnected)
        {
            if (!_connectionState.IsConnected)
            {
                LogUsingPrimaryOnlyWhenDisconnected(Logged(option, typeof(T)));
            }

            MarkRead(entry);
        }
        else
        {
            LogReturningDefaultDisconnected(Logged(option, typeof(T)));
            RemoveLocal(option.CacheKey.Name);
            entry = _cacheEntryFactory.Create<T?>(default, DateTimeOffset.MinValue);
        }

        return true;
    }

    private async ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> GetCacheEntriesInnerAsync<T>(CacheEntryOptions[] options, CachePolicy policy, CancellationToken token = default)
    {
        var results = new KeyValuePair<CacheKey, ICacheEntry<T?>>[options.Length];
        List<int> missIndices = [];
        List<CacheEntryOptions> cacheEntriesToFetch = [];
        for (int i = 0; i < options.Length; i++)
        {
            var option = options[i];
            if (TryReadLocalBatchEntry<T>(option, out var entry))
            {
                results[i] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(option.CacheKey, entry!);
                continue;
            }

            missIndices.Add(i);
            cacheEntriesToFetch.Add(option);
        }

        if (cacheEntriesToFetch.Count == 0)
        {
            return results;
        }

        var keys = cacheEntriesToFetch.Select(c => c.CacheKey).ToArray();
        var marks = MarkInnerReads(keys, cacheEntriesToFetch[0].TopicKey);
        var fetched = await _innerCache.GetCacheEntriesAsync<T>(keys, policy, token).ConfigureAwait(false);

        for (int j = 0; j < keys.Length; j++)
        {
            var resultIndex = missIndices[j];
            var entry = fetched[j].Value;
            var key = fetched[j].Key;
            results[resultIndex] = new KeyValuePair<CacheKey, ICacheEntry<T?>>(key, entry);

            if (!entry.Found)
            {
                continue;
            }

            LogFoundInnerCacheCopy(LoggedComposed(key, typeof(T)));
            KeepInnerRead(cacheEntriesToFetch[j], marks?[j] ?? 0, entry, policy);
        }

        return results;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<ICacheEntry<T?>> GetCacheEntryInnerAsync<T>(CacheEntryOptions options, CachePolicy policy, bool checkLocal = true)
    {
        if (checkLocal && _memoryCache.TryGetValue<ICacheEntry<T?>>(options.CacheKey.Name, out var entry) && Live(entry))
        {
            LogFoundLocal(Logged(options, typeof(T)));
            if (_connectionState.IsConnected || _useLocalOnlyWhenDisconnected)
            {
                if (!_connectionState.IsConnected)
                {
                    LogUsingPrimaryOnlyWhenDisconnected(Logged(options, typeof(T)));
                }

                MarkRead(entry);
                return entry!;
            }

            LogReturningDefaultDisconnected(Logged(options, typeof(T)));
            RemoveLocal(options.CacheKey.Name);
            return _cacheEntryFactory.Create<T?>(default, DateTimeOffset.MinValue);
        }

        return await Layered<T>().FetchInnerAsync(options, policy).ConfigureAwait(false);
    }

    /// <summary>One topic for all: the keys hold one value type.</summary>
    private long[]? MarkInnerReads(CacheKey[] keys, TopicKey topic)
    {
        // Watched first: the first watch turns counting on, and its marks must be counted.
        var first = MarkInnerRead(keys[0].Name, topic);
        if (!_background.Counting)
        {
            return null;
        }

        var marks = new long[keys.Length];
        marks[0] = first;
        for (var i = 1; i < keys.Length; i++)
        {
            marks[i] = MarkInnerRead(keys[i].Name, topic);
        }

        return marks;
    }
}
