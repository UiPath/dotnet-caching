# Fetch many entries with one database round trip

Use the multi-key `GetOrAddAsync(entries, generator, ...)` overload instead of looping over single-key `GetOrAddAsync`. Each key is paired with an opaque state, such as a database id or a request object. The generator receives only the states of the entries that missed the cache, never the keys. N misses cost one source round trip instead of N, and no call site parses a cache key to recover an id.

## When to use

- You already have a batch of ids or keys up front (a page of results, a list from a request body) and would otherwise call single-key `GetOrAddAsync` in a loop.
- The generator talks to something with a multi-get shape, such as a SQL `WHERE id IN (...)`, a bulk HTTP endpoint or a batched gRPC call.
- You want stampede protection for overlapping batches: concurrent calls in one process share one generator run per missing key (see Notes).

## Code

```csharp
using UiPath.Caching;

public class UserCache(ICacheFactory cacheFactory, IUserRepository db)
{
    private readonly ICache cache = cacheFactory.CreateCache();

    public async Task<IReadOnlyDictionary<long, User?>> GetUsersAsync(
        IReadOnlyCollection<long> ids, CancellationToken token)
    {
        var entries = ids
            .Select(id => new KeyValuePair<CacheKey, long>((CacheKey)$"user:{id}", id))
            .ToArray();

        var results = await cache.GetOrAddAsync<User, long>(
            entries,
            async (missingIds, ct) =>
            {
                // Only the ids that missed every cache layer reach this point, as ids and not keys.
                var rows = await db.GetUsersAsync(missingIds, ct);
                return rows.Select(r => new KeyValuePair<long, User?>(r.Id, r)).ToArray();
            },
            policy: null,
            token: token);

        // results holds every distinct requested id exactly once, in request order.
        return results.ToDictionary(r => r.Key, r => r.Value);
    }
}
```

A loop over single-key `GetOrAddAsync` issues one `SELECT` per uncached id. The batch version issues one, however many ids miss.

## Keys you already own

If your cache keys already are your identity, there is no separate id to carry. Pair each key with itself, so `TState` is `CacheKey`:

```csharp
var entries = ids
    .Select(id => (CacheKey)$"user:{id}")
    .Select(k => new KeyValuePair<CacheKey, CacheKey>(k, k))
    .ToArray();

var results = await cache.GetOrAddAsync<User, CacheKey>(
    entries,
    async (missingKeys, ct) =>
    {
        var rows = await db.GetUsersByKeyAsync(missingKeys, ct);
        return rows.Select(r => new KeyValuePair<CacheKey, User?>(r.Key, r.Value)).ToArray();
    },
    policy: null,
    token: token);
```

The generator then receives `CacheKey[]` and returns pairs keyed by `CacheKey`. The synchronous `GetOrAdd` facade on `ICache<T>` takes `CacheKey[]` directly and does this pairing for you.

## Notes

The generator signature is `Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>>`. It receives the states of the entries that missed and returns a pair per state it could resolve.

The parameter order on `ICache` is `entries, generator, [expiration], policy, token`. Only `token` is optional, and `policy` has no default, so pass `policy: null` to use the provider defaults. `ICache<T>` has no `policy` parameter, since it resolves one at construction.

- Return a pair for every state you can resolve. A state you omit comes back as `default(T)` (`null` for a reference type) and is not cached, so the next call retries the source. That is correct for "no such row", but a permanently missing state is then re-queried every time. To remember a genuine absence, return an explicit `null` value for that state and enable `CacheNullValues`. The write still happens and stores `null`.
- Do not return states you were not asked for. They are silently ignored.
- Two states may share one key. Cache operations de-duplicate by `CacheKey` (one probe and one write per distinct key). Results de-duplicate by state (one entry per distinct requested state, in first-occurrence order). When two entries carry different states but the same key, the generator is asked once, about the first state seen for that key. The value it returns is reported under both states.
- One state under two different keys is a caller error. The first occurrence wins. The second entry is dropped entirely: never probed, never written, never passed to the generator. Keep states unique per call, or collapse them onto one key as described above.
- `TState` must have the equality you intend. It is used as a dictionary key internally. The compiler enforces `where TState : notnull`, but not that `Equals` and `GetHashCode` mean what you want. A reference-equality type used where value equality was meant silently produces duplicate result entries.
- Stampede protection on `MultilayerCache` depends on the lock profile. When the local lock is enabled, each missing key has one in-process generator run. A batch joins the run of a key that another batch or a single-key `GetOrAddAsync` already started, and runs one generator call for the keys that are still free, so overlapping batches deduplicate per key. When it is not, and the distributed lock is on, one composite lock derived from the whole set of missing keys guards the generator call. Two callers with the same miss set share it, and callers with different miss sets take different locks. Both apply to the fill path only. Rehydration locks per key, so two nodes whose aging sets merely overlap still refresh each shared key once.
- Your generator must be safe to call concurrently with itself. On `MultilayerCache` with rehydration enabled, one `GetOrAddAsync` call can invoke it twice at the same time over disjoint key sets. One invocation runs on the calling path for the missing keys. The other runs on a background task that refreshes the hit keys past their rehydrate threshold.

## When not to use

- You have one key at a time. The single-key `GetOrAddAsync` overload is simpler.
- Your data source has no efficient multi-get. If the batch generator would loop over single-item fetches internally, you have moved the loop without removing the round trips.
- You need one generator run per key across nodes when miss sets vary. The distributed lock covers the whole miss set of a call, not each key (see Notes).

## See also

- [concepts.md#batch-get-or-add](../concepts.md#batch-get-or-add)
- [reference/interfaces.md](../reference/interfaces.md)
- [how-to/resilience.md#stampede-protection](../how-to/resilience.md#stampede-protection)
