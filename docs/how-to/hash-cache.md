# Hash cache

`IHashCache<T>` models "one entry, many fields, one TTL" — like a Redis hash. Use it when
you want to read or write a subset of fields without round-tripping the whole object.

## When to use

- **Per-field reads on a logical record** — e.g. a user profile where most calls only need
  `Name` and `Email`. `IHashCache<UserFieldValue>` lets `GetItemAsync` fetch one field;
  `ICache<User>` would always materialize the whole `User`.
- **Side-channel metadata** — attach freshness / source / version info alongside the payload
  without polluting the payload type.
- **Bulk writes to one logical record** — `SetAsync(key, IDictionary<string, T?>)` issues a
  single Redis `HSET`, not N `SET`s.

## When not to use

- Single-value caches — use `ICache<T>`.
- Logical records where the whole thing is always read together — the per-field overhead
  isn't free.

## Basic CRUD

```csharp
public class UserDirectoryService(IHashCache<UserFieldValue> cache)
{
    // Read all fields of a logical record — Redis HGETALL
    public ValueTask<IDictionary<string, UserFieldValue?>> GetAllAsync(string userId, CancellationToken token) =>
        cache.GetAsync($"user:{userId}", token);

    // Read one field — single Redis HGET
    public ValueTask<UserFieldValue?> GetEmailAsync(string userId, CancellationToken token) =>
        cache.GetItemAsync($"user:{userId}", "email", token);

    // Write a full record — single Redis HSET with all fields
    public ValueTask<bool> SetAsync(string userId, IDictionary<string, UserFieldValue?> fields, CancellationToken token) =>
        cache.SetAsync($"user:{userId}", fields, TimeSpan.FromMinutes(5), token);

    // Drop the whole record
    public ValueTask<bool> RemoveAsync(string userId, CancellationToken token) =>
        cache.RemoveAsync($"user:{userId}", token);
}
```

`SetAsync(key, fields, TimeSpan, token)` uses `HashCacheSetOption.KeyReplace` by default:
the existing Redis key is deleted and re-created atomically inside a `MULTI`/`EXEC`
transaction, so stale fields from a previous write never linger. Use
`HashCacheSetOption.HashReplace` when you want to merge fields into an existing hash instead
of replacing the whole key.

## Subset reads

`GetAsync(key, string[] fields, token)` fetches only the listed fields. One round-trip; the
implementation uses Redis `HMGET`.

```csharp
// One Redis call — returns just these two fields.
var subset = await cache.GetAsync($"user:{userId}", new[] { "name", "email" }, token);
```

This matters at scale: a 50-field user profile that's read on every request can serve the
2 fields the request needs without paying for the other 48. The `_word_` underscore-wrapped
prefix is reserved for system fields — writes to such names are rejected. The `_metadata_`
system field in particular is filtered out of reads so it doesn't surface as a payload field;
other reserved names are write-protected but may still appear in legacy reads.

## Metadata

`HashCacheEntryOptions` is a record struct with four named fields:

```csharp
public record struct HashCacheEntryOptions(
    DateTimeOffset? ExpireTime = default,
    TimeSpan? TimeToLive = default,
    IDictionary<string, string?>? Metadata = null,
    HashCacheSetOption SetOption = HashCacheSetOption.KeyReplace);
```

The `Metadata` dictionary lets you attach side-channel key/value pairs (always
`string → string?`) alongside the payload fields. The metadata is stored in a reserved
`_metadata_` hash field and is never mixed with your payload — it doesn't appear in
`GetAsync` results.

```csharp
private const string LastSyncTimeKey = "_last_sync";
private const string SourceVersionKey = "_source_version";

public async ValueTask StoreAsync(
    string userId,
    IDictionary<string, string?> fields,
    DateTimeOffset lastSync,
    CancellationToken token)
{
    var metadata = new Dictionary<string, string?>
    {
        [LastSyncTimeKey] = lastSync.ToString("O"),
        [SourceVersionKey] = "v3",
    };
    var options = new HashCacheEntryOptions(
        TimeToLive: TimeSpan.FromMinutes(5),
        Metadata: metadata);
    await cache.SetAsync($"user:{userId}", fields, options, token);
}

public async ValueTask<bool> IsStaleAsync(string userId, TimeSpan threshold, CancellationToken token)
{
    var metadata = await cache.GetMetadataAsync($"user:{userId}", token);
    if (metadata?[LastSyncTimeKey] is not { } iso)
    {
        return true;
    }
    return DateTimeOffset.UtcNow - DateTimeOffset.Parse(iso, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind) > threshold;
}
```

Prefix metadata keys with `_` to signal that they're side-channel data rather than payload
fields. The library doesn't enforce this convention — it comes from consumer code in the
wild — but it makes human review easier and avoids accidental confusion with payload field
names. Metadata keys are stored under a single reserved hash field on the Redis side, so
there's no physical collision with payload fields regardless of naming. The `_word_` pattern
(leading and trailing underscores, e.g. `_metadata_`) is reserved by the library itself as a
system field; don't use that exact shape for your own metadata keys.

Use cases: record `LastSyncTime` / `SourceVersion` for cache-aside flows where the consumer
needs to decide whether to refresh in the background before the TTL expires. Pair with
[hydrating cache](resilience.md#hydrating-cache) for proactive refresh driven by metadata
staleness rather than absolute TTL.

`GetMetadataAsync` reads back only the metadata dictionary — it does not fetch payload
fields. `SetMetadataAsync` updates metadata in-place on an existing key without touching
payload fields or changing the TTL.

## Removing fields

`RemoveFieldsAsync(key, fields, token)` deletes just those fields (`HDEL`; a long list goes in commands of
`HashFieldBatchSize` fields) and returns `false` when a command or the event failed. The hash is dropped from the local tier
of the writing node and announced as removed, so every node, an older one too, refetches it whole on its next read. A hash left
without fields is gone. Reserved `_word_` names are rejected.

## Conditional writes

`SetFieldsIfFieldEqualsAsync(key, guardField, guardValue, fields, ...)` merges `fields` into the hash only while `guardField` holds
`guardValue`, and `RemoveIfFieldEqualsAsync(key, guardField, guardValue)` deletes the whole hash only while it does. Each is one atomic
step on the server (one Lua script, `HGET` then `HSET` or `DEL`), so a write that lands between your read and your conditional write is
never lost: the guard no longer holds and nothing is written. A conditional merge never creates a hash.

They are supported by the Redis hash cache with no local tier, and by the router's hash cache over it. A hash cache with a local memory
tier (the `InMemoryRedis` provider) and a memory-only one throw `NotSupportedException`: the guard cannot be held on every node's copy, so
use a Redis hash cache that has no local tier when you need a compare and set.

Both return a `ConditionalWriteResult`, not a `bool`, so a caller can tell why nothing changed:

| Result | Meaning | What to do |
| --- | --- | --- |
| `Applied` | The guard matched and the change is stored. | Nothing. |
| `ConditionNotMet` | The guard did not match, or the hash or the guard field is missing. Nothing changed. | Read the hash again and decide. |
| `Unavailable` | Nothing was sent (not connected, or cancelled first), or the keys are in a state of a move that does not support conditional writes. Nothing changed. | Try again later. |
| `Unknown` | The command may have run and its reply was lost, so the change may have been applied. | Read the hash again before acting; do not repeat the write blindly. |

**Cancellation.** A conditional write does not throw `OperationCanceledException`. A token that is cancelled before the command is handed
to the connection (before the router has the write fence and the key lock, or before the cache builds the command) answers `Unavailable`:
nothing was sent. A token cancelled after that answers what was answered, and `Unknown` when the command may have run.

The expiry overloads set the lifetime of the hash on success. With no expiry argument the lifetime the hash has is left as it is, and
the default expiry of the cache or of a router registration does not apply, unlike `SetAsync` with `HashReplace`, which drops it. An
expiry of `DateTimeOffset.MaxValue`, or a time to live of `TimeSpan.MaxValue`, is a request for no expiry: it takes the expiry off the hash.
Through the router a time to live is counted from the send, after the write fence and the key lock are held, so a wait for them does not
use it up. A deadline already in the past removes
the hash when the condition holds. A time to live that is not positive throws `ArgumentOutOfRangeException` before any cache or route is
chosen.

```csharp
// Flush: clear the dirty flag only if no newer write changed T since it was read.
var read = await hashes.GetAsync("item:42", Ct);
var result = await hashes.SetFieldsIfFieldEqualsAsync("item:42", "T", read["T"], new Dictionary<string, Beat?> { ["F"] = Clean }, Ct);

// Drop the hash only if it is still the one that was flushed.
var dropped = await hashes.RemoveIfFieldEqualsAsync("item:42", "T", read["T"], Ct);
if (dropped == ConditionalWriteResult.Unknown)
{
    // The delete may have run: read the hash before deciding what to do next.
}
```

**What `guardValue` must be.** The server compares the stored bytes of the guard field with the bytes of `guardValue`, so the value is
encoded the way the cache encodes a field it writes (the cache's serializer and format for `T`), and the encoding of the type must be
deterministic. Pass the value you read back from the same cache, or one built to equal it. A hash written by another client in another
encoding does not match, even when the values are equal. A `null` guard value matches a field stored as null (an empty string, when the
cache stores nulls).

**Retries.** The script is never sent again once it may have run, and a call sends at most one attempt that was not proven to have failed
before it left: after a send that was answered or whose answer was lost, no other send is made for that call. Only a command that provably
never reached the server (a refused `EVAL`, a command never written to a socket, or a timeout while it was still waiting to be sent) is sent
again, with the lifetime taken again just before the send.

**Through the router.** The router takes the same route, write fence and key lock as for a `SetAsync` or a `RemoveAsync`, and
the call is run by the client that holds the hash on the route: the library, or the application's adapter on the source path
(`ISourceHashCache<T>.SetFieldsIfFieldEqualsAsync` and `RemoveIfFieldEqualsAsync`, which keep returning a `WriteResult`). A guard compares
what the older client stores, so the adapter encodes `guardValue` in its own format. The adapter's `expiry` is `default` when the call
names none (keep the lifetime), a deadline, or a deadline of `DateTimeOffset.MaxValue` for no expiry. A condition that did not hold is an
answer, with `WriteResult.ConditionNotMet` set: the router returns `ConditionNotMet` and does not try the other client. A write the
library did not send falls back to the source, as a `SetAsync` does; one that neither client sent is `Unavailable`. Other versions of a
versioned hash cache are not touched.

While a group moves, the conditional writes follow the state of the move:

| State | Conditional write |
| --- | --- |
| Not moving, or a move that has not started (off) | Runs on the copy that holds the hash. |
| Instance move, done and swept | Runs on the destination, the one copy. |
| Key move, done and swept (including a cache registered with no source) | Runs on the standard copy, the only one left, in one script that also checks the identity of the move: a move that started again meanwhile makes it `Unavailable`. |
| Any state that writes two copies, or writes the source under an identity | Not applied: `Unavailable`, nothing written on either side. |
| Key move, while its keys move or before the sweep is done | Not applied: `Unavailable`, nothing written on either side. |

`Unavailable` in the last two rows is the answer of a write that was not applied, so a caller finds the move finished, or the state
changed, on a later attempt. A guard evaluated before the first of two steps could not be held through the second, so these states refuse
the call rather than risk restoring a hash a conditional delete removed.

## Hashes of many fields

A command on a hash with many fields blocks Redis while it runs, so the Redis hash cache splits them: with `HashFieldBatchSize` fields per
command (1000), a write of more fields is sent as several `HSET`s in flight together, a long subset read as several `HMGET`s, and a field
list to remove as several `HDEL`s. A replacing write (`KeyReplace`, the default) fills a staging key and renames it over the key, so
readers see the old hash or the new, never half of it; a merge (`HashReplace`) goes straight into the hash and is not atomic across
chunks. A read of the whole hash goes by `HSCAN` pages once the hash holds more than ten times `HashFieldBatchSize` fields (on Redis 7 and
later with read scripts); its pages are not one snapshot. Keep a hash within a size that suits its readers all the same: every read of it
moves every field.

## Bundled GET + TTL

`GetCacheEntryAsync` returns the value and its remaining expiration in a single Redis
transaction (`MULTI`/`EXEC`). One round-trip instead of two.

```csharp
// Before — two round-trips:
var value = await cache.GetAsync(key, token);
var ttl   = await cache.TimeToLiveAsync(key, token);

// After — one transaction:
var entry = await cache.GetCacheEntryAsync(key, token);
// entry.Value        — IDictionary<string, T?>
// entry.Expiration   — DateTimeOffset?
// entry.Found        — bool (false when the key doesn't exist)
```

Any code path that reads a cached value and then immediately checks its expiration — typical
for refresh-ahead and staleness-check logic — was paying double the Redis round-trips on
every hit. For services running cache-aside loops at thousands of ops/sec, collapsing that
pair into one round trip halves the Redis command rate for those paths. The migration is
mechanical: replace `GetAsync` + `TimeToLiveAsync` (or `ExpireTimeAsync`) pairs with
`GetCacheEntryAsync`, then use `entry.Value` and `entry.Expiration`.

**Routing note:** the value and TTL commands are each issued with the read flag (`PreferMaster`, or `PreferReplica` with `ReadFrom` set to `Replica`), so the routing holds for both. The pair is not atomic: a key that expires between them reads as a value without a TTL.

## `GetOrAddAsync`

`GetOrAddAsync` is the hash-cache equivalent of the standard cache-aside pattern: check the
cache, call the factory on a miss, write the result back.

```csharp
var profile = await cache.GetOrAddAsync(
    $"user:{userId}",
    async ct =>
    {
        // Called only on a cache miss.
        var user = await _db.GetUserAsync(userId, ct);
        return new Dictionary<string, string?>
        {
            ["name"]  = user.DisplayName,
            ["email"] = user.Email,
            ["plan"]  = user.SubscriptionPlan,
        };
    },
    expiration: TimeSpan.FromMinutes(10),
    token: token);
```

An empty dictionary returned by the factory is not written to the cache unless
`CacheNullValues` is enabled on the provider. The default write mode on a miss is
`HashCacheSetOption.KeyReplace` (the cache key is replaced wholesale). If you need
`HashCacheSetOption.HashReplace` (merge fields into an existing hash) on miss-write,
drop to the non-generic `IHashCache` surface — its `GetOrAddAsync` overload accepts a
`HashCacheSetOption setOption` parameter that the typed `IHashCache<T>` does not.

## Registration

`IHashCache<T>` is registered as a transient by `AddCaching(...)`. Inject it directly:

```csharp
// Program.cs — providers must be registered for the typed wrapper to do real work.
// AddCaching alone registers ICache<T>/IHashCache<T> but no provider, so
// ICacheFactory.CreateHashCache() falls back to NullHashCache (silent no-op).
builder.Services.AddCaching(
    builder.Configuration.GetSection("Caching"),
    b => b.AddRedisConnection().AddBroadcast()
          .AddRedis().AddInMemoryRedis().AddMemory()
          .AddResilienceStrategies().AddCloudEvents());

// Service constructor
public class UserDirectoryService(IHashCache<UserFieldValue> cache) { ... }
```

Under the hood the DI container resolves `HashCache<T>`, which wraps the `IHashCache`
singleton produced by `ICacheFactory.CreateHashCache()`. The cache key is namespaced by
type: `IHashCache<UserFieldValue>` and `IHashCache<OtherType>` share the same Redis
connection but use distinct key prefixes derived from the type name, so there are no
cross-type key collisions.

If you need a named cache (useful when two services want separate TTL policies for the same
`T`), construct `HashCache<T>` directly and pass a `policyName:` argument:

```csharp
services.AddSingleton<IHashCache<UserFieldValue>>(sp =>
    new HashCache<UserFieldValue>(
        sp.GetRequiredService<ICacheFactory>(),
        policyFactory: sp.GetRequiredService<ICachePolicyFactory>(),
        policyName: "UserDirectory"));
```

The `policyName` maps to a `CacheOptions.Policies` entry in `appsettings.json`, letting you
configure per-cache TTL, local expiration, and rehydration options independently of other
caches using the same `T`.

## Field-name constraints

Field names must be non-empty, non-whitespace strings. The `_word_` pattern (word
characters surrounded by underscores on both sides, e.g. `_metadata_`) is reserved for
system use. Writing a field with a reserved name throws `ArgumentException`. Reading a
system field directly via `GetItemAsync` also throws — use `GetMetadataAsync` to read
metadata.

## `RefreshAsync`

`RefreshAsync` updates the TTL on an existing key without touching the stored fields.

```csharp
// Extend the key's TTL to 10 more minutes without rewriting any fields.
await cache.RefreshAsync($"user:{userId}", TimeSpan.FromMinutes(10), token);
```

The `HashCacheEntryOptions` overload also lets you update metadata at the same time as the
TTL extension, in a single transaction. If the new expiration is in the past, the key is
deleted rather than updated.

## Multilayer behaviour

`MultilayerHashCache` wraps `RedisHashCache` with an in-process memory layer. All
`GetAsync`, `GetItemAsync`, and `GetCacheEntryAsync` calls check local memory first; a miss
falls through to Redis and back-fills local memory. `SetAsync` and `RemoveAsync` publish a
cache-set or cache-removed event over the configured topic so that all nodes in the cluster
invalidate their local copies.

Subset reads (`GetAsync(key, fields[])`) fetch the full hash from Redis on a remote miss,
store the complete record in local memory, and then project out the requested fields from
the in-memory copy on subsequent hits — so a second call for a different subset of fields
doesn't generate another Redis round-trip.

Metadata is propagated through the memory layer: a Redis read that returns metadata
populates `ICacheEntry.Metadata` in the local cache entry, and `GetMetadataAsync` returns
it from memory without a Redis call.
