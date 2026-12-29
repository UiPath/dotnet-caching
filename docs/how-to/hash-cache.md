# Hash cache

`IHashCache<T>` models "one entry, many fields, one TTL", like a Redis hash. Use it to read or write a subset of fields without round-tripping the whole object.

## When to use

- Per-field reads on a logical record. In a user profile where most calls need only `Name` and `Email`, `IHashCache<UserFieldValue>` lets `GetItemAsync` fetch one field. `ICache<User>` always materializes the whole `User`.
- Side-channel metadata. Attach freshness, source or version info next to the payload without polluting the payload type.
- Bulk writes to one logical record. `SetAsync(key, IDictionary<string, T?>)` issues a single Redis `HSET` for up to `HashFieldBatchSize` fields, not N `SET`s. Larger writes are chunked (see [Hashes of many fields](#hashes-of-many-fields)).

## When not to use

- Single-value caches. Use `ICache<T>`.
- Logical records that are always read whole. The per-field overhead is not free.

## Basic CRUD

```csharp
public class UserDirectoryService(IHashCache<UserFieldValue> cache)
{
    // Read all fields of a logical record (Redis HGETALL).
    public ValueTask<IDictionary<string, UserFieldValue?>> GetAllAsync(string userId, CancellationToken token) =>
        cache.GetAsync($"user:{userId}", token);

    // Read one field (a single Redis HGET on the Redis-only provider).
    public ValueTask<UserFieldValue?> GetEmailAsync(string userId, CancellationToken token) =>
        cache.GetItemAsync($"user:{userId}", "email", token);

    // Write a full record (a single Redis HSET up to HashFieldBatchSize fields).
    public ValueTask<bool> SetAsync(string userId, IDictionary<string, UserFieldValue?> fields, CancellationToken token) =>
        cache.SetAsync($"user:{userId}", fields, TimeSpan.FromMinutes(5), token);

    // Drop the whole record.
    public ValueTask<bool> RemoveAsync(string userId, CancellationToken token) =>
        cache.RemoveAsync($"user:{userId}", token);
}
```

`SetAsync(key, fields, TimeSpan, token)` uses `HashCacheSetOption.KeyReplace` by default. For up to `HashFieldBatchSize` fields, the existing Redis key is deleted and re-created atomically inside a `MULTI`/`EXEC` transaction. Larger writes stage the new hash and rename it over the key. Either way, stale fields from a previous write never linger. Use `HashCacheSetOption.HashReplace` to merge fields into an existing hash instead of replacing the whole key.

## Subset reads

`GetAsync(key, string[] fields, token)` returns only the listed fields.

```csharp
// Returns just these two fields.
var subset = await cache.GetAsync($"user:{userId}", new[] { "name", "email" }, token);
```

Against the `Redis` provider the read is one `HMGET`, so a 50-field profile serves the 2 fields a request needs without moving the other 48. The default multilayer provider (`InMemoryRedis`) reads the whole hash on a local miss and projects the fields from its local copy. See [Multilayer behaviour](#multilayer-behaviour).

The `_metadata_` system field is filtered out of reads, so it never surfaces as a payload field. Other names that follow the reserved pattern (see [Field-name constraints](#field-name-constraints)) are write-protected but may still appear in legacy reads.

## Metadata

Store payload fields and freshness or version metadata side by side in one entry. The metadata never collides with payload fields, and the default reads do not return it. Typical uses:

- Cache-aside flows that must know how fresh a cached value is before deciding to refresh it.
- Recording the source version, the last-sync timestamp or the origin of a value.
- Payload types that cannot carry the metadata, such as a DTO with a fixed schema.

`HashCacheEntryOptions` is a record struct with four named fields:

```csharp
public record struct HashCacheEntryOptions(
    DateTimeOffset? ExpireTime = default,
    TimeSpan? TimeToLive = default,
    IDictionary<string, string?>? Metadata = null,
    HashCacheSetOption SetOption = HashCacheSetOption.KeyReplace);
```

`Metadata` is a `string` to `string?` dictionary. It is stored in the reserved `_metadata_` hash field as one serialized value, never mixed with the payload fields. Every parameter has a default, so `new HashCacheEntryOptions(Metadata: metadata)` is enough when you do not want to set a lifetime. The lifetime then comes from the policy and the provider defaults, and `SetOption` is `KeyReplace`.

```csharp
using System.Globalization;
using UiPath.Caching;

public class UserDirectoryCache(IHashCache<string> cache)
{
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
        if (metadata is null
            || !metadata.TryGetValue(LastSyncTimeKey, out var iso)
            || iso is null)
        {
            return true;
        }

        var lastSync = DateTimeOffset.Parse(iso, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
        return DateTimeOffset.UtcNow - lastSync > threshold;
    }
}
```

`GetMetadataAsync` returns `null` when the key has no metadata, and the dictionary indexer throws `KeyNotFoundException` for a missing key. Use `TryGetValue`, as the sample does.

Prefix metadata keys with `_` to mark them as side-channel data in logs and debuggers. The library does not enforce this. The reserved `_word_` shape applies to payload field names. Metadata keys are not checked, and they live inside the single metadata field, so they cannot collide with payload fields.

`GetMetadataAsync` reads only the metadata dictionary and no payload fields. `SetMetadataAsync` updates metadata in place on an existing key without touching the payload fields or the TTL.

### Read the value and the metadata together

`GetAsync` and `GetMetadataAsync` are two independent reads, and the pair is not atomic. When you need the payload and its metadata from the same read, call `GetCacheEntryAsync` and use `entry.Value` and `entry.Metadata`. A hash that is read in pages is not one snapshot, so there the two can come from different writes (see [Hashes of many fields](#hashes-of-many-fields)).

```csharp
var entry = await cache.GetCacheEntryAsync($"user:{userId}", token);
if (entry.Found)
{
    var fields = entry.Value;
    string? syncedAt = null;
    entry.Metadata?.TryGetValue(LastSyncTimeKey, out syncedAt);
}
```

### When not to use metadata

- The freshness info is a real payload field. Model it as a field and skip metadata.
- The metadata is always read together with the full payload. Embed it in one of the payload fields instead.
- The cache has a very tight memory budget. The metadata field adds its own overhead to every entry.

To refresh in the background before the TTL runs out, use [rehydration](resilience.md#rehydration). Rehydration is triggered by the fraction of the entry's lifetime that has passed (`Threshold`), and it does not read metadata. Check metadata in your own code when staleness depends on the source version or the sync time.

## Removing fields

`RemoveFieldsAsync(key, fields, token)` deletes just those fields with `HDEL`. A long list goes in several commands of up to `HashFieldBatchSize` fields each, `_version_` included. It returns `false` when a command or the event failed. The hash is dropped from the local tier of the writing node and announced as removed, so every node, an older one too, refetches it whole on its next read. A hash left without fields is gone. Reserved `_word_` names are rejected.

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

The adapter also implements `TryAddAsync`, which writes the whole hash and its expiry in one atomic step, only when the key is absent.
A `GetOrAddAsync` fill on the source path uses it, so a hash that another client wrote while the generator ran stays, and the caller
gets it. An unreadable or empty hash is replaced with `SetAsync`.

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

A command on a hash with many fields blocks Redis while it runs, so the Redis hash cache splits the work with `HashFieldBatchSize` fields per command (1000):

- A write of more fields is sent as several `HSET`s in flight together.
- A long subset read is sent as several `HMGET`s.
- A long field list to remove is sent as several `HDEL`s.

A replacing write (`KeyReplace`, the default) fills a staging key and renames it over the key. Readers see the old hash or the new one, never half of it. A merge (`HashReplace`) goes straight into the hash and is not atomic across chunks.

A read of the whole hash goes by `HSCAN` pages once the hash holds more than ten times `HashFieldBatchSize` fields (on Redis 7 and later with read scripts). A node learns the size from its first read of the hash, which is one `HGETALL`; from then on it reads that hash by pages. Its pages are not one snapshot. Keep a hash within a size that suits its readers, because every read of it moves every field.

## Scripted merges

A merge (`HashReplace`) of up to `HashFieldBatchSize` fields goes to Redis in a `MULTI`/`EXEC` transaction: the fields, the removal of the `_tags_` and `_version_` fields and the expiry, five commands for one field. A layered cache with `PeerFieldUpdates` off that holds a copy of the hash puts one `EXISTS` ahead of the fields, in the same transaction, script or pipeline. The connection's user needs `EXISTS`: a server that refuses it to the user refuses the whole transaction. When Redis no longer has the hash, the merge drops the copy, and the next read takes the hash from Redis. With more background merges of the key waiting behind it, the copy stays until the last of them lands.

`Caching:Redis:ScriptedHashMerges` (off by default) sends the same merge as one script, which Redis runs as one step, so the hash never has the fields without the expiry:

```json
"Caching": { "Redis": { "ScriptedHashMerges": true } }
```

It applies to a merge that needs nothing from the server but the write, with or without an expiration. A write with `KeyReplace`, a write of more than `HashFieldBatchSize` fields, a fill, a counted write of a layered cache with `PeerFieldUpdates` and a write the router traces keep the transaction.

Before you turn it on:

- The connection's user needs `EVAL` and `EVALSHA` (ACL category `@scripting`) with `HSET`, `HDEL`, `PEXPIRE` and `PERSIST`. A server that refuses the script gets that write, and every later one, as the transaction, and the cache logs one warning.
- A merge into a key that holds another type fails and changes nothing. The transaction answers `true` there and gives that key the expiry of the write.
- It works on Redis 6.0 and later, in a cluster too: the script names its one key.

## Pipelined merges

A merge (`HashReplace`) of up to `HashFieldBatchSize` fields goes to Redis in a `MULTI`/`EXEC` transaction: the fields, the removal of the `_tags_` field and the expiry, five commands for one field. A cache that adds single fields often, such as a set that grows one member at a time, pays that for every member.

`Caching:Redis:PipelinedHashMerges` (off by default) sends such a merge as one `HSET` and one `PEXPIRE` in a pipeline, after the `EXISTS` of a layered cache that holds a copy:

```json
"Caching": { "Redis": { "PipelinedHashMerges": true } }
```

```csharp
// One HSET and one PEXPIRE: the hash keeps its other fields and takes the new expiry.
await cache.SetAsync(key, new Dictionary<string, string?> { [member] = "1" },
    new HashCacheEntryOptions(TimeToLive: TimeSpan.FromHours(6), SetOption: HashCacheSetOption.HashReplace), token);
```

It applies to a write that has an expiration and needs nothing from the server but the write. A write with `KeyReplace`, a merge with no expiration, a write of more than `HashFieldBatchSize` fields, a fill, a counted write of a layered cache with `PeerFieldUpdates` and a write the router traces keep the transaction.

Before you turn it on:

- The commands are not atomic. When the connection fails between them, a hash the write created stays without an expiry until the next write gives it one. Use it where a reader repairs or accepts that, for example by writing again when `GetCacheEntryAsync` returns an entry that never expires. A hash that expires between the `EXISTS` and the fields is told as found, and the local copy then stays until its own expiration.
- The write does not remove the `_tags_` field. Keep the setting off for a hash cache that a router or a key move serves.
- The write does not remove the `_version_` field either. Keep the setting off where another node has `PeerFieldUpdates` on for the same hashes: a node that misses the event of the merge could keep the old field until its copy expires.
- A merge into a key that holds another type fails and returns `false`. Its expiry is still sent, as in the transaction.

## Bundled GET and TTL

`GetCacheEntryAsync` returns the value and its remaining expiration from one read.

```csharp
// Two calls:
var value = await cache.GetAsync(key, token);
var ttl   = await cache.TimeToLiveAsync(key, token);

// One call:
var entry = await cache.GetCacheEntryAsync(key, token);
// entry.Value        IDictionary<string, T?>
// entry.Expiration   DateTimeOffset (DateTimeOffset.MaxValue when the key has no TTL)
// entry.Found        bool (false when the key does not exist)
```

The read is a `PTTL` and an `HGETALL` sent together in one round trip, also where `ReadScriptsEnabled` is on: a script makes the server copy every field once more, which a large hash pays for in latency. The pair is not atomic. A key that expires between the two commands is a miss, and a key written between them can have more time left than the entry says, or read as one without a TTL. A hash that was larger than ten times `HashFieldBatchSize` at its last read is read with a script on Redis 7 and later, which hands it over by pages. Both commands carry the read flag (`PreferMaster`, or `PreferReplica` with `ReadFrom` set to `Replica`).

Code that reads a value and then checks its expiration, as refresh-ahead and staleness checks do, halves its Redis command rate with this call. Replace each `GetAsync` plus `TimeToLiveAsync` (or `ExpireTimeAsync`) pair with `GetCacheEntryAsync`, then use `entry.Value` and `entry.Expiration`.

## Tell an absent hash from a failed read

`GetAsync` and `GetCacheEntryAsync` return an empty hash when the key is absent, and also when Redis did not answer. Call `TryGetAsync` when the two need different handling, for example when an absent hash means that its owner is gone.

```csharp
var read = await cache.TryGetAsync(key, token);
if (read.Outcome == SnapshotOutcome.Absent)
{
    // Redis answered that there is no such hash.
}
```

| `Outcome` | Meaning |
| --- | --- |
| `Found` | `read.Entry` has the fields, the expiration and the metadata. A hash cached empty is found, with no field. |
| `Absent` | Redis answered that there is no hash under the key. |
| `Unreadable` | The key holds a hash that this cache cannot read or deserialize. |
| `Failed` | The read failed, or was not sent because the connection is down or the circuit is open. The hash may be there. A key of another type answers this too. |

- A local copy answers `Found` with no read of Redis, as it does for `GetAsync`.
- `Absent` is what the server that took the read holds. A replica can lag behind, and it may answer while the primary is down, or at any time with `ReadFrom` set to `Replica`.
- A hash that holds metadata and no field answers `Absent`, as it is a miss for the other reads.
- Through the router, `Absent` is an answer of the client the route takes. The outcome is `Failed` when that client fails and the other one has no such hash, and when an instance move does not read a source that is down. A field that the library client cannot deserialize answers `Unreadable` there when its value has a format header, and `Failed` when it has none.
- A cancelled read throws `OperationCanceledException`.

## `GetOrAddAsync`

`GetOrAddAsync` is the hash-cache form of cache-aside: check the cache, call the factory on a miss, write the result back.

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

An empty dictionary returned by the factory is not written unless `CacheNullValues` is enabled on the provider. The write mode on a miss is `HashCacheSetOption.KeyReplace`, so the key is replaced wholesale. For `HashCacheSetOption.HashReplace` (merge fields into an existing hash) on a miss, use the non-generic `IHashCache`. Its `GetOrAddAsync` overload accepts a `HashCacheSetOption? setOption` parameter that the typed `IHashCache<T>` does not, and takes an absolute `DateTimeOffset` expiration.

## Registration

`AddCaching(...)` registers `IHashCache<T>` as a transient. Inject it directly.

The sample needs `using UiPath.Caching.Config;`, `using UiPath.Caching.Polly;` and `using UiPath.Caching.CloudEvents;`.

```csharp
// Program.cs: providers must be registered for the typed wrapper to do real work.
// AddCaching alone registers ICache<T>/IHashCache<T> but no provider, so
// ICacheFactory.CreateHashCache() falls back to NullHashCache (a silent no-op).
var section = builder.Configuration.GetSection("Caching");
builder.Services.AddCaching(
    section,
    b => b.AddRedisConnection().AddBroadcast()
          .AddRedis().AddInMemoryRedis().AddMemory()
          .AddResilienceStrategies().AddCloudEvents(),
    o => section.Bind(o));

// Service constructor
public class UserDirectoryService(IHashCache<UserFieldValue> cache) { ... }
```

The options callback binds the root `CacheOptions`, which carries `KeyNamespace`. Without it, `KeyNamespace` stays blank and the first Redis call throws.

The DI container resolves `HashCache<T>`, which wraps the `IHashCache` singleton produced by `ICacheFactory.CreateHashCache()`. The type is not part of the Redis key. Every hash cache shares one keyspace, and the default key strategy passes keys through unchanged. `IHashCache<A>` and `IHashCache<B>` therefore collide when they use the same key. Give each type its own prefix with a `PrefixCacheKeyStrategy`:

```csharp
services.AddSingleton<IHashCache<UserFieldValue>>(sp =>
    new HashCache<UserFieldValue>(
        sp.GetRequiredService<ICacheFactory>(),
        cacheKeyStrategy: new PrefixCacheKeyStrategy("users")));
```

For a named cache, which is useful when two services want separate TTL policies for the same `T`, construct `HashCache<T>` directly and pass a `policyName:` argument:

```csharp
services.AddSingleton<IHashCache<UserFieldValue>>(sp =>
    new HashCache<UserFieldValue>(
        sp.GetRequiredService<ICacheFactory>(),
        policyFactory: sp.GetRequiredService<ICachePolicyFactory>(),
        policyName: "UserDirectory"));
```

The `policyName` maps to a `CacheOptions.Policies` entry in `appsettings.json`. It lets you configure per-cache TTL, local expiration and rehydration options independently of other caches that use the same `T`.

## Field-name constraints

Field names must be non-empty, non-whitespace strings. Any name of 3 or more characters that starts and ends with `_` (for example `_metadata_`) is reserved for system use. Writing a field with a reserved name throws `ArgumentException`. Reading a system field directly with `GetItemAsync` also throws. Use `GetMetadataAsync` to read metadata.

## `RefreshAsync`

`RefreshAsync` updates the TTL on an existing key without touching the stored fields.

```csharp
// Extend the key's TTL to 10 more minutes without rewriting any fields.
await cache.RefreshAsync($"user:{userId}", TimeSpan.FromMinutes(10), token);
```

The `HashCacheEntryOptions` overload also updates metadata at the same time as the TTL extension, in a single transaction. If the new expiration is in the past, the key is deleted rather than updated.

On `InMemory`, which has no distributed tier, `RefreshAsync` moves the TTL of this node's entry in place and answers `true`. It answers `false` when the key has no entry, the event was not published, the entry was replaced or removed meanwhile, the new lifetime, after the local cap, is not in the future, or with a custom `ICacheEntryFactory` or `IMemoryCacheFactory`. With `options` that carry metadata it changes nothing and answers `false`: write the hash again with `SetAsync` to change its metadata.

## Multilayer behaviour

`MultilayerHashCache` wraps `RedisHashCache` with an in-process memory layer.

- `GetAsync`, `GetItemAsync` and `GetCacheEntryAsync` check local memory first. A miss falls through to Redis and back-fills local memory.
- `SetAsync` and `RemoveAsync` publish a cache-set or cache-removed event over the configured topic, so all nodes invalidate their local copies.
- A subset read (`GetAsync(key, fields[])`) fetches the full hash from Redis on a remote miss and stores the complete record in local memory. Later hits project the requested fields from the in-memory copy, so a second call for different fields does not cost another Redis round trip.
- Metadata passes through the memory layer. A Redis read that returns metadata populates `ICacheEntry.Metadata` in the local entry, and `GetMetadataAsync` returns it from memory without a Redis call.

## See also

- [Interfaces reference](../reference/interfaces.md#ihashcachet)
- [Rehydration](resilience.md#rehydration)
