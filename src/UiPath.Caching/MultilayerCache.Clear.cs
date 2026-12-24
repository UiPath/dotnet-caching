namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    private const int ClearPageSize = 500;

    public async ValueTask ClearAsync<T>(string namePrefix, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ArgumentException.ThrowIfNullOrEmpty(namePrefix);
        var storedPrefix = StoredPrefix(namePrefix);

        // Refused here, before the first removal, so a clear is never left half done.
        if (_memoryCache is not MemoryCache local)
        {
            throw new NotSupportedException("The local store of the cache cannot list its keys, so the cache cannot be cleared.");
        }

        var scanning = _innerCache as IPrefixScanTier;
        if (scanning is null && _sharedInner)
        {
            throw new NotSupportedException("The shared tier cannot list the keys of the cache, so the cache cannot be cleared.");
        }

        token.ThrowIfCancellationRequested();

        // Read before the scan: a write still queued, or kept for replay, can reach the shared tier at any time after it, with no local copy left to name it.
        string[] held = [.. _background.PendingKeys(), .. _replay?.Keys ?? []];
        var removed = true;
        if (scanning is not null)
        {
            await foreach (var page in scanning.ScanNamesAsync(storedPrefix, token).ConfigureAwait(false))
            {
                removed &= await RemoveStoredAsync<T>(page, token).ConfigureAwait(false);
            }
        }

        foreach (var page in LocalNames(local, held, storedPrefix).Chunk(ClearPageSize))
        {
            removed &= await RemoveStoredAsync<T>(page, token).ConfigureAwait(false);
        }

        // A peer may keep a fail-safe copy of a key that neither the shared tier nor this node still lists.
        var topicKey = _entryBuilder.BuildStoredEntryOptions<T>(CacheKey.Verbatim(storedPrefix), token).TopicKey;
        token.ThrowIfCancellationRequested();
        removed &= await _eventPublisher.TopicInvalidatedAsync(topicKey).ConfigureAwait(false);

        if (!removed)
        {
            throw new InvalidOperationException($"Not every key that starts with '{storedPrefix}' was removed and announced to the other nodes; the failure is in the log.");
        }
    }

    /// <summary>The names under the prefix of the held writes, the local entries and the fail-safe values, taken before any of them is removed.</summary>
    private static CacheKey[] LocalNames(MemoryCache local, string[] held, string prefix) =>
    [
        .. local.Keys
            .Select(static key => key as string ?? StaleValues.KeptName(key))
            .OfType<string>()
            .Concat(held)
            .Where(name => name.StartsWith(prefix, StringComparison.Ordinal))
            .Distinct(StringComparer.Ordinal)
            .Select(CacheKey.Verbatim),
    ];

    // The provider's key strategy, when it has one, puts its text before the name the caller's strategy composed. The one the writes use, not the option as it reads now.
    private string StoredPrefix(string namePrefix)
    {
        var strategy = _entryBuilder.KeyStrategy;
        if (strategy is DefaultCacheKeyStrategy)
        {
            return namePrefix;
        }

        if (FactoryCacheKeyspace.TryPrefixOf(strategy, out var prefix, out var reason))
        {
            return prefix + namePrefix;
        }

        throw new NotSupportedException(strategy is PrefixCacheKeyStrategy
            ? $"The CacheKeyStrategy option of the provider cannot be used to clear a cache. {reason}"
            : $"The CacheKeyStrategy option of the provider is a {strategy.GetType().Name}, not a PrefixCacheKeyStrategy, so the keys of the cache have no fixed start.");
    }

    private async ValueTask<bool> RemoveStoredAsync<T>(CacheKey[] names, CancellationToken token)
    {
        var options = Array.ConvertAll(names, name => _entryBuilder.BuildStoredEntryOptions<T>(name, token));
        var removed = await RemoveAsync<T>(options, token).ConfigureAwait(false);

        // A cancelled remove answers false rather than throwing.
        token.ThrowIfCancellationRequested();
        return removed;
    }
}
