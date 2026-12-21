namespace UiPath.Caching;

// Conditional writes are the Redis hash cache's: one script on the one key, so the guard and the write cannot be split. A hash cache with a local memory tier would also have to check and change a
// copy on each node, and a memory-only one has no shared copy to hold a guard on, so both refuse.
internal sealed partial class MultilayerHashCache
{
    public ValueTask<ConditionalWriteResult> SetFieldsIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> fields, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default)
    {
        ConditionalWriteArguments.ThrowIfNotPositive(options);
        throw Refused("write fields of a hash");
    }

    public ValueTask<ConditionalWriteResult> RemoveIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, CachePolicy? policy, CancellationToken token = default) =>
        throw Refused("delete a hash");

    ValueTask<StoreOutcome> IMigrationHashCache.WriteIfAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token) where T : default =>
        throw Refused("write fields of a hash");

    ValueTask<StoreOutcome> IMigrationHashCache.DeleteIfAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, CachePolicy? policy, CancellationToken token) where T : default =>
        throw Refused("delete a hash");

    private static NotSupportedException Refused(string what) =>
        new($"A hash cache with a local memory tier, or with only a memory tier, cannot {what} conditionally: only the Redis hash cache with no local tier can, so use that one.");
}