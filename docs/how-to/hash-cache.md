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

`GetAsync` and `GetMetadataAsync` are two independent reads, and the pair is not atomic. When you need the payload and its metadata from the same read, call `GetCacheEntryAsync` and use `entry.Value` and `entry.Metadata`.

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

`RemoveFieldsAsync(key, fields, token)` deletes just those fields with `HDEL`. A long list goes in several commands of `HashFieldBatchSize` fields each. It returns `false` when a command or the event failed. The hash is dropped from the local tier of the writing node and announced as removed, so every node, an older one too, refetches it whole on its next read. A hash left without fields is gone. Reserved `_word_` names are rejected.

## Hashes of many fields

A command on a hash with many fields blocks Redis while it runs, so the Redis hash cache splits the work with `HashFieldBatchSize` fields per command (1000):

- A write of more fields is sent as several `HSET`s in flight together.
- A long subset read is sent as several `HMGET`s.
- A long field list to remove is sent as several `HDEL`s.

A replacing write (`KeyReplace`, the default) fills a staging key and renames it over the key. Readers see the old hash or the new one, never half of it. A merge (`HashReplace`) goes straight into the hash and is not atomic across chunks.

A read of the whole hash goes by `HSCAN` pages once the hash holds more than ten times `HashFieldBatchSize` fields (on Redis 7 and later with read scripts). Its pages are not one snapshot. Keep a hash within a size that suits its readers, because every read of it moves every field.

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

On Redis 7 and later, with `ReadScriptsEnabled` on (the default), the read is one read-only script. Otherwise it is an `HGETALL` and a `PTTL` sent together in one round trip. The fallback pair is not atomic: a key that expires between the two commands reads as a value without a TTL. Both commands carry the read flag (`PreferMaster`, or `PreferReplica` with `ReadFrom` set to `Replica`).

Code that reads a value and then checks its expiration, as refresh-ahead and staleness checks do, halves its Redis command rate with this call. Replace each `GetAsync` plus `TimeToLiveAsync` (or `ExpireTimeAsync`) pair with `GetCacheEntryAsync`, then use `entry.Value` and `entry.Expiration`.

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

## Multilayer behaviour

`MultilayerHashCache` wraps `RedisHashCache` with an in-process memory layer.

- `GetAsync`, `GetItemAsync` and `GetCacheEntryAsync` check local memory first. A miss falls through to Redis and back-fills local memory.
- `SetAsync` and `RemoveAsync` publish a cache-set or cache-removed event over the configured topic, so all nodes invalidate their local copies.
- A subset read (`GetAsync(key, fields[])`) fetches the full hash from Redis on a remote miss and stores the complete record in local memory. Later hits project the requested fields from the in-memory copy, so a second call for different fields does not cost another Redis round trip.
- Metadata passes through the memory layer. A Redis read that returns metadata populates `ICacheEntry.Metadata` in the local entry, and `GetMetadataAsync` returns it from memory without a Redis call.

## See also

- [Interfaces reference](../reference/interfaces.md#ihashcachet)
- [Rehydration](resilience.md#rehydration)
