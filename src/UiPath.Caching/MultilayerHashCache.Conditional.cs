using System.Collections.Immutable;

namespace UiPath.Caching;

// The compare-and-write forms of a hash. With a shared inner tier the inner tier decides and the local copy goes on every node; with none, the local hash is the cache and is compared under the key's merge lock.
internal sealed partial class MultilayerHashCache
{
    public async ValueTask<bool> SetFieldsIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> fields, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        HashFields.ValidateFieldForRead(guardField);
        HashFields.ValidateForWrite(fields);
        token.ThrowIfCancellationRequested();
        policy ??= _defaultPolicy;
        if (OnlyTier)
        {
            return await LocalSetIfAsync(cacheKey, guardField, guardValue, fields, options, policy, token).ConfigureAwait(false);
        }

        return await WriteIfAsync(cacheKey, guardField, guardValue, fields, options, policy, token).ConfigureAwait(false) == StoreOutcome.Committed;
    }

    public async ValueTask<bool> RemoveIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        HashFields.ValidateFieldForRead(guardField);
        token.ThrowIfCancellationRequested();
        if (OnlyTier)
        {
            return await LocalRemoveIfAsync(cacheKey, guardField, guardValue, token).ConfigureAwait(false);
        }

        return await DeleteIfAsync(cacheKey, guardField, guardValue, policy ?? _defaultPolicy, token).ConfigureAwait(false) == StoreOutcome.Committed;
    }

    // The merge lock is held while a conditional write checks its guard and writes, so a removal never runs between the two.
    private protected override Lock? LocalRemoveLock(string name) => MergeLock(name);

    private static bool Holds<T>(IDictionary<string, T?> held, string guardField, T? guardValue) =>
        held.TryGetValue(guardField, out var stored) && EqualityComparer<T?>.Default.Equals(stored, guardValue);

    // The guard, the merge and the write run as one turn of the key's background writes, the turn an ordinary remove or replace takes, so none of them runs between the check and the write.
    private async ValueTask<bool> LocalSetIfAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> fields, HashCacheEntryOptions options, CachePolicy policy, CancellationToken token)
    {
        if (options.TimeToLive is { } life)
        {
            CacheExpiration.ThrowIfNotPositive(life);
        }

        var entry = _entryBuilder.BuildEntryOptions<T>(cacheKey, default, token: token);
        var name = entry.CacheKey.Name;
        var applied = await _background.WriteAsync(
            name,
            this,
            null,
            _ => ValueTask.FromResult(LocalSetIf(cacheKey, name, guardField, guardValue, fields, options, policy, token)),
            token).ConfigureAwait(false);
        if (!applied)
        {
            return false;
        }

        await AnnounceLocalAsync<T>(entry).ConfigureAwait(false);
        return true;
    }

    private bool LocalSetIf<T>(CacheKey cacheKey, string name, string guardField, T? guardValue, IDictionary<string, T?> fields, HashCacheEntryOptions options, CachePolicy policy, CancellationToken token)
    {
        lock (MergeLock(name))
        {
            if (!_memoryCache.TryGetValue(name, out ICacheEntry<IDictionary<string, T?>>? held) || held is null || !held.Found || held.Value is null || !Holds(held.Value, guardField, guardValue))
            {
                return false;
            }

            var explicitExpiry = options.ExpireTime is not null || options.TimeToLive is not null;
            var expiration = explicitExpiry ? GetExpiration(options, policy) : held.Expiration;
            var now = _clock.GetUtcNow();
            if (expiration <= now)
            {
                RemoveLocal(name);
                return true;
            }

            // A merge with no expiry keeps the lifetime the entry has: the local cap is the smaller of the fresh one and what is left of the entry's own deadline.
            var cap = DisconnectedLifetime(policy);
            if (!explicitExpiry && expiration != DateTimeOffset.MaxValue)
            {
                var left = expiration - now;
                cap = cap is { } fresh && fresh < left ? fresh : left;
            }

            var merged = held.Value.ToImmutableDictionary().SetItems(fields);
            var written = _entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, HashCacheSetOption.KeyReplace, token);
            written.Metadata = held.Metadata;
            return MemorySet(written, CreateEntry(merged, written), cap);
        }
    }

    private async ValueTask<bool> LocalRemoveIfAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, CancellationToken token)
    {
        var entry = _entryBuilder.BuildEntryOptions<T>(cacheKey, default, token: token);
        var name = entry.CacheKey.Name;
        var applied = await _background.WriteAsync(
            name,
            this,
            null,
            _ => ValueTask.FromResult(LocalRemoveIf(name, guardField, guardValue)),
            token).ConfigureAwait(false);
        if (!applied)
        {
            return false;
        }

        await AnnounceLocalAsync<T>(entry).ConfigureAwait(false);
        return true;
    }

    private bool LocalRemoveIf<T>(string name, string guardField, T? guardValue)
    {
        lock (MergeLock(name))
        {
            if (!_memoryCache.TryGetValue(name, out ICacheEntry<IDictionary<string, T?>>? held) || held is null || !held.Found || held.Value is null || !Holds(held.Value, guardField, guardValue))
            {
                return false;
            }

            RemoveLocal(name);
            return true;
        }
    }
    // Other nodes drop their copy of what this node changed; a failed announcement leaves the change standing.
    private async ValueTask AnnounceLocalAsync<T>(InternalHashCacheEntryOptions options)
    {
        try
        {
            await _eventPublisher.CacheRemovedAsync(options, typeof(T)).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
        }
    }
}
