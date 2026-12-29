# Glossary

Alphabetical lookup for terms used across the docs.

### App-wide-only field

A field on `RedisStreamsTopicOptions` or `RedisPubSubTopicOptions` whose per-topic override is silently ignored, because the value is read at provider construction. See [how-to/broadcast.md](../how-to/broadcast.md#app-wide-only-fields).

### Background distributed write

`BackgroundDistributedWrite`: a single-key set returns once the value is in the local tier, and the distributed write follows detached. Writes to one key keep their order. See [concepts.md](../concepts.md#background-distributed-writes).

### Bundled GET+TTL

A read of the value and its TTL in one round trip. For a string on Redis 7 and later it is one read-only script (`EVAL_RO`) while `ReadScriptsEnabled` is on, the default. Otherwise, and for a hash, it is a pair of commands sent together, and the pair is not atomic. It is implemented on `ICache.GetCacheEntryAsync<T>` and `IHashCache.GetCacheEntryAsync<T>`. It routes by `ReadFrom` (the primary by default, a replica with `Replica`) through the flag on each command.

### CacheKey

A typed wrapper around `string` used everywhere a key is accepted. It converts implicitly from `string`.

### CachePolicy

Per-cache-instance settings, resolved at `ICache<T>` construction by name (defaulting to `typeof(T).FullName`). A policy drives local and distributed TTLs, the generator timeout (`FactoryTimeout`), jitter, rehydration and lock settings. It is not the resilience pipeline, which is the Polly settings for Redis calls. See [how-to/resilience.md](../how-to/resilience.md#named-policies).

### Change token

The mechanism that drops one local entry when an invalidation arrives for its key, or when events were missed. A layered string cache keeps one observer on a topic for all its entries and finds the entry of an event by its key; an entry gets a token of its own when its first event arrives. Entries of the other kinds carry their token from the store on.

### Cooldown

How long the lock of a key stays held after a failed rehydrate attempt, so a failing refresh does not retry at once. It starts at `RehydrateOptions.BaseCooldown` and doubles with each repeated failure, up to `MaxCooldown`.

### Disconnected mode

The state while the connection monitor reports the distributed tier unhealthy. The cache serves from the local tier under the tighter cap `LocalMaxExpirationDisconnected`. `UseLocalOnlyWhenDisconnected` decides whether writes stay local too.

### Distributed lock

Cross-node single-flight through `IDistributedLock`. The default implementation, `RedisDistributedLock`, uses `LockTakeAsync` and `LockReleaseAsync` with a `SourceUri`-prefixed token. See [how-to/resilience.md](../how-to/resilience.md#stampede-protection).

### Distributed tier

The tier behind the local tier, held in Redis. `InMemoryRedis` has both tiers, and the set cache uses the same names. Say "Redis provider", not "Redis tier", when the `Redis` provider is meant.

### Doorbell (notify)

The Pub/Sub channel a stream publisher fires after every `XADD` (on by default), so the other nodes wake at once instead of waiting for the next poll. It is best effort, and the poll continues as a safety net. See [how-to/broadcast.md](../how-to/broadcast.md#notify-doorbell).

### Event

A message published on a topic, such as a set, a removal or a refresh of a key. Its effect on a receiving node is an [invalidation](#invalidation).

### Format id

The byte in front of a value that a [value serializer](../how-to/extending.md#value-serializers) wrote. It names the format, so any node can pick the right reader. JSON has none. The ranges, including the ids the library allocates and the application-private ranges, are listed in [format-ids.md](format-ids.md). See also [concepts.md](../concepts.md#value-serializers-and-the-format-header).

### Generated expiration

A lifetime the generator picks for the value it returns, instead of the policy. `GetOrAddWithExpirationAsync` takes a `GeneratedValue<T>`. A null expiration leaves it to the policy.

### Generator

The caller's function that makes a value on a miss. The `FactoryTimeout` option and the `uipath.caching.factory.timed_out` event say "factory", and the docs say generator.

### Hash field

One named value inside a hash cache entry. All fields share the entry's one TTL. Names of the form `_word_`, such as `_metadata_` and `_version_`, are reserved.

### Hash tag

A `{...}` substring inside a Redis key that pins the key to a single shard in Redis Cluster. The sharded Pub/Sub strategy uses it so the doorbell channel and the stream key land on the same slot.

### Invalidation

What an [event](#event) does on the receiving node: the local entry for the key is dropped, and the next read goes to the distributed tier. A peer's set of a key that is held locally and was read within its local expiration is instead refreshed in the background (`RefreshLocalOnPeerWrite`). A copy not read in that time is dropped.

### Jitter

A uniform random delay added to the distributed TTL at write time (`CachePolicy.JitterMaxDuration`), to spread cluster-wide expirations after bulk writes.

### KeyNamespace

`CacheOptions.KeyNamespace`, the cache key prefix that scopes all keys an app writes. It is required: the first Redis key throws when it is blank. It prevents collisions when several services share a Redis instance.

### Local tier

The in-process memory tier of a cache. `InMemoryRedis` has a local tier and a distributed tier, `InMemory` has the local tier only, and the set cache uses the same names.

### Loss / subscription gap / missed events

Missed events is the umbrella term: a node may not have seen some events, so it clears its local tier. A loss is known: events were removed before the node read them (`MissedEventsReason.Lost`, for example entries trimmed from the stream). A subscription gap is a possible miss: the subscription was not in place for a while (`MissedEventsReason.SubscriptionGap`).

### Multilayer cache

A cache with a local tier in front of a distributed one. `InMemoryRedis` is the one with both. Reads go to the local tier first, and writes pass through both.

### Peer field update

A write that tells the other nodes which hash fields it wrote, so a node whose local copy is exactly one write behind patches the copy instead of dropping it. Off by default, see `PeerFieldUpdates` in [settings](settings.md). See [version / epoch](#version--epoch).

### Per-topic overlay

The `Topics[]` array under `Broadcast:RedisStreams` or `Broadcast:RedisPubSub`. Each entry's fields override the app-wide values for that topic only. See [how-to/broadcast.md](../how-to/broadcast.md#per-topic-overrides).

### Planned maintenance

A provider-announced window in which the Redis server is about to restart or fail over (Azure Redis `NodeMaintenanceStarting`). The library probes and reconnects, and the health check stays green. `PlannedMaintenanceEnabled` switches it, and `IRedisPlannedMaintenance` reports it.

### Primary / replica

The write node of Redis and its read copies. The docs say primary and replica, and the shipped names keep `Master` (`RedisReadFrom.Master`, `MasterReadWindow`). Reads go to the primary unless `ReadFrom` is `Replica`.

### Redis keyspace

A short literal segment inserted between `KeyNamespace` and the rest of the key. `DefaultRedisKeyStrategyFactory` inserts `s` and `h` for the caches, and the broadcast paths insert `st` and `ps` through their own `PrefixStrategy`. Packages layered on the library reserve their own through `ReserveRedisKeyspace`.

The segment identifies the Redis data type the key holds (string, hash, stream or Pub/Sub channel), so caches of different types cannot collide on the same Redis key. The constants live on `UiPath.Caching.Redis.RedisKeyspaces`. See [how-to/telemetry-and-strategies.md](../how-to/telemetry-and-strategies.md#final-key-shape-on-redis).

### Rehydration

Proactive background refresh of an entry before it expires, set by `CachePolicy.RehydrateEnabled` and `RehydrateOptions`. It never returns stale data. See [how-to/resilience.md](../how-to/resilience.md#rehydration).

### Separator

`CacheOptions.Separator`, default `:`. It joins prefix segments in keys, channel names and stream keys.

### Set cache

One key holding a set of members, reached through `ISetCache` or `ISetCache<T>`. The `UiPath.Caching.Queue` package and `IQueueCacheFactory` call it a queue cache. See [concepts.md](../concepts.md#set-caches).

### Single-flight

In-process, one generator runs per key on a cache miss, and the other callers on the node join it. `Lock.LocalSingleFlightEnabled` switches it. Across nodes the [distributed lock](#distributed-lock) does the same job. The docs do not use "shared run" or "local lock".

### SourceUri

`CacheOptions.SourceUri`, which identifies the machine or pod in cross-node sync events. The default is `urn:` followed by the lowercased machine name.

### Stale read

A single-key plain read that returns an expired value kept by fail-safe. Enable it with `FailSafeAllowStaleReads`. `GetCacheEntryAsync` marks the result with `ICacheEntry.IsStale`. See [Stale values on plain reads](../how-to/resilience.md#stale-values-on-plain-reads).

### State / argument

State is the `TState` a batch `GetOrAddAsync` pairs with each key, handed back to the generator for the keys that missed. An argument is one value for the whole call (`TArg`). Neither is cache state or a setting.

### Stream maintainer

The `RedisStreamHealthMaintainer` background service that trims streams and quarantines groups with no consumers. See [how-to/broadcast.md](../how-to/broadcast.md#stream-maintainer).

### Topic

The abstraction events are published to and read from, by name. `TopicKey` carries the name, and `ITopicFactory` resolves it to a `RedisStreamsTopic` or `RedisPubSubTopic`.

### Transport

What carries a topic's events between nodes: Redis Streams (the default) or Redis Pub/Sub, named in `KnownTopicNames`.

### Two surfaces

`ICache<T>` and `IHashCache<T>` (typed, with a generator) versus `ICache` and `IHashCache` (dynamic key). See [reference/interfaces.md](interfaces.md).

### Validators

The `ETag` and `LastModified` values that identify the source version of a cached value. A conditional refresh generator returns them from `GeneratorContext<T>.Modified`. A later `GetOrAddAsync` generator receives them on its `GeneratorContext<T>` when the cache has them. See [conditional refresh](../how-to/choosing-a-get-or-add-overload.md#conditional-refresh-with-getoraddasync).

### Version / epoch

A hash's version counts its writes, kept in the reserved `_version_` field. The high bits are the epoch, drawn when a write makes the hash. A hash made again after a removal, expiry or eviction has a new epoch, and so has one that lost fields to `RemoveFieldsAsync` or took a `HashReplace` sent in chunks.
