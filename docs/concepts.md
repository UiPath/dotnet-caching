# Caching concepts

This page builds a mental model of the library. It explains what each concept is and why it is shaped that way, so the how-to pages and reference tables are easier to follow. Each section links to the page that holds the operational detail.

The page covers ten concepts: providers, layers, topics, locks, policies, value serializers, telemetry, the two API surfaces, batch get-or-add and set caches. They are largely independent, but they compose. A single `GetOrAddAsync` call can touch the first seven. The provider resolves which tiers to read and write. The layers decide what is already in memory and what is in Redis. Topics keep remote nodes in sync after the write. Locks prevent redundant generator runs. The policy governs lifetimes and rehydration. The serializer decides the stored format. Telemetry records the outcome. Set caches stand apart: they are a separate package with a separate API shape, and they reuse the provider names and the options sections.

---

## Providers

A *provider* is the factory for an `ICache` / `IHashCache` pair backed by one storage technology. `CacheOptions.DefaultCache` selects the provider a cache uses. The library ships three base providers, named on the static class `KnownCacheProviderNames`: `"InMemory"`, `"Redis"` and `"InMemoryRedis"`. The same class names four per-transport flavors of the in-memory providers, described under [Flavors of `InMemoryRedis` and `InMemory`](how-to/broadcast.md#flavors-of-inmemoryredis-and-inmemory).

The cache builder registers providers (`AddMemory`, `AddRedis`, `AddInMemoryRedis`) and the factory resolves them by name. You can register several and let individual caches opt into a non-default one by passing a provider name to the factory.

Providers share one Redis connection. A *named caching stack* (`AddNamedCaching`) is the other axis: the whole set of providers, locks and topics again, on a second Redis connection, reached through keyed services under the stack's name. See [recipes/second-redis-connection.md](recipes/second-redis-connection.md).

`InMemoryRedis` is the default and the right choice for most services. It combines an in-process memory tier (the local tier) with a shared Redis tier (the distributed tier) and wires up cross-node invalidation through topics. When a service runs several replicas, each node's in-memory copy stays consistent without application-level plumbing.

That wiring is automatic: `AddInMemoryRedis()` calls `AddBroadcast()` for you, so broadcast is on whether or not you call it, and a code-only `AddBroadcast(enabled: false)` does not stick. To turn it off, or to keep both tiers with a transport other than Redis Streams (which matters against Redis-compatible backends that lack `XREADGROUP`), see [how-to/broadcast.md](how-to/broadcast.md#enabling-and-disabling-broadcast).

`Redis` sends every read and write straight to Redis, with no in-process copy. Choose it when values are large or numerous enough that duplicating them in every process's heap is too costly. It still uses the policy system, the resilience pipelines and telemetry. Without a local tier there is nothing to invalidate across nodes.

Every Redis key the library writes carries a short *keyspace* segment between `KeyNamespace` and the logical key: `s` for `ICache` values, `h` for `IHashCache` values, `st` for stream keys and `ps` for Pub/Sub channels (the constants live on `RedisKeyspaces`). An `ICache<User>` write at `user:42` becomes `my-service:s:user:42`, and an `IHashCache<UserField>` write at the same logical key becomes `my-service:h:user:42`. The two never compete for one Redis key, so no `WRONGTYPE` error can occur. See [how-to/telemetry-and-strategies.md](how-to/telemetry-and-strategies.md#final-key-shape-on-redis) for the full key shape.

`InMemory` is for single-process scenarios such as CLI tools, integration tests and local development without Redis. It needs no Redis connection. Internally it is the same `MultilayerCache` engine as `InMemoryRedis`, with a no-op inner tier. It joins the broadcast system only if you set `BroadcastEnable: true` on `InMemoryCacheOptions` and call `AddBroadcast()` yourself, because `AddMemory()` does not wire it. With both set, you can test cross-node invalidation without Redis by supplying another topic transport.

A common pattern is to pick the provider at startup from configuration. The service reads whether Redis is enabled and sets `CacheOptions.DefaultCache` to `KnownCacheProviderNames.InMemoryRedis` or `KnownCacheProviderNames.InMemory`. Consumer code is identical either way, so the same binaries run in development without Redis and in production with it. [recipes/provider-fallback.md](recipes/provider-fallback.md) shows the wiring.

When the shipped providers do not fit, implement `ICacheProvider` and register it. A Memcached backend and an in-memory fake with deterministic eviction are two examples. The contract and a worked example are in [how-to/extending.md](how-to/extending.md#custom-cache-provider). For a non-Redis broadcast transport such as Kafka, NATS or an in-memory test transport, implement `ITopicProvider` the same way.

See also: [recipes/provider-fallback.md](recipes/provider-fallback.md), [how-to/resilience.md](how-to/resilience.md), [how-to/extending.md](how-to/extending.md).

---

## Layers

The `InMemoryRedis` provider, and structurally `InMemory` as well, is built on `MultilayerCache`. That class wraps an inner `ICache` as the distributed tier and puts an in-process memory cache in front of it as the local tier.

```mermaid
flowchart LR
    App["App code\n(ICache&lt;T&gt; / IHashCache&lt;T&gt;)"] --> ML[MultilayerCache]
    ML -->|read first| LT[(Local tier: in-process)]
    ML -->|miss / write| DT[(Distributed tier: Redis)]
    ML -. wraps .-> SF[Single-flight\nlock]
    ML -. wraps .-> POL[Resilience pipeline]
    DT -.write fan-out.-> TOPIC{{Redis Streams\nbackplane}}
    TOPIC -->|invalidation event| OtherLT[(Other nodes' local tier)]
    OtherLT -.evicts.-> MLB[MultilayerCache on node B]
```

A read through `GetAsync` or `GetOrAddAsync` checks the local tier first. A hit returns at once, with no network round trip. On a local miss the call reads the distributed tier, keeps the result locally and returns it. If both tiers miss, the generator you supplied runs, the value goes to both tiers, and the call returns. The caller cannot tell the difference: `cache.GetAsync(key)` works the same on `InMemoryRedis`, `Redis` and `InMemory`.

Why two tiers? The local tier removes Redis latency and bandwidth from the hot path. The distributed tier lets the cache survive a restart and lets processes share a warm dataset, so a restarted replica does not start cold. The cost is that a node's local tier can drift from the distributed tier when another node writes. Topics close that gap, as the next section explains.

Four options on `InMemoryRedisCacheOptions` shape how the tiers interact.

`LocalMaxExpiration` caps the local lifetime. A written entry lives locally for `min(entry.Expiration, LocalMaxExpiration)`. A short cap, such as two minutes against an hour in Redis, limits how stale a node's copy can get after a write arrives from another node.

```json
{
  "Caching": {
    "InMemoryRedis": {
      "LocalMaxExpiration": "00:02:00"
    }
  }
}
```

`LocalMaxExpirationDisconnected` (30 seconds by default) is a tighter cap that applies while the connection monitor reports the distributed tier as unhealthy. During an outage the local tier keeps serving reads, but its entries expire quickly, so the process repopulates from fresh data once Redis returns.

`UseLocalOnlyWhenDisconnected` is on by default. While the distributed tier is unhealthy, a local hit is served and writes stay local, capped at `LocalMaxExpirationDisconnected`. That serves possibly stale data instead of losing the local copy. Set it to `false` to drop the local entry and answer a miss.

`ClearLocalOnReconnect` is also on by default. When a `RedisPubSub` topic's connection is restored, it expires the local entries, because invalidations published during the outage never reached this node. `RedisStreams` needs no clear: its consumer group resumes after the last delivery and replays what the outage held back. If the stream was trimmed past that point or removed, the topic expires every local entry it invalidates, whatever this option says.

The three disconnected-scenario options need the connection monitor, which is on by default (`CacheOptions.ConnectionMonitorEnabled`, overridable per provider). Without it the cache cannot tell connected from disconnected, and the disconnected behavior never triggers. `LocalMaxExpiration` does not depend on the monitor.

A `GetOrAddAsync` miss takes the key's run and runs the generator. Callers that arrive meanwhile join the run and share its value. A miss has one of two causes. Redis answered that the key is absent, or the read failed (it threw, timed out or met an open circuit). After a failed read the key may well hold a value and Redis cannot take another, so the generated value stays in the local tier only, for `LocalMaxExpirationDisconnected`. The next read after that asks Redis again. A stored value that cannot be deserialized is not a failed read. It counts as a miss, and the generated value replaces it.

The local copy never outlasts a change made while the generator ran. If this node writes or removes the key, or a peer's event for it arrives, before the generator returns, the value reaches its callers but is not kept. When the distributed tier refuses the write, the value is kept locally for `LocalMaxExpirationDisconnected`, so later callers reuse it instead of running the generator again.

A refresh event from another node drops this node's local copy when a distributed tier sits below it. The next read takes the value and its expiration from that tier. On `InMemory`, which has no distributed tier, and in hash caches, the event renews the local copy with the expiration it carries. On `InMemory`, a `RefreshAsync` call moves the expiration of the node's own copy in place, publishes the event, and answers `true`. It answers `false` when the key has no entry, the event was not published, the entry was replaced or removed meanwhile, the new lifetime, after the local cap, is not in the future, with a custom `ICacheEntryFactory` or `IMemoryCacheFactory`, and for a hash refresh that carries metadata.

With `EntryMetadataEnabled`, a Redis value can have two lifetimes: the logical expiration the caller asked for and, under a policy with `FailSafeDistributedEnabled`, a stale window after it. A read judges the value by its logical expiration. The expired copy stays in Redis only as a fail-safe fallback for a cold node. See [Fail-safe from the Redis copy](how-to/resilience.md#fail-safe-from-the-redis-copy).

See also: [how-to/resilience.md](how-to/resilience.md), [reference/settings.md](reference/settings.md#cachinginmemoryredis-inmemoryrediscacheoptions).

---

## Topics & cross-node sync

A *topic* is a pub/sub channel over which events flow between nodes. Its main use here is cache invalidation. When node A writes or removes a value, it publishes an event on the topic, and every other node listening removes that key from its local tier. This is how `InMemoryRedis` keeps per-process copies consistent without calling Redis on every read.

Without topics, a write on one node would update the distributed tier and leave every other node's local tier holding the old value until it expired. With `LocalMaxExpiration` at ten minutes, those nodes could serve stale data for ten minutes. Topics shrink that window to a few Redis round trips. If a doorbell ring is missed, the node waits for the next poll, `NotifiedPollInterval` (1 s for `RedisStreams` by default). On a stream that had been idle, the wait can be up to `IdlePollInterval` (5 s by default).

The library ships two topic transports, named in `KnownTopicNames`.

`RedisStreams` (`"RedisStreams"`) is the default. It publishes with `XADD` and consumes with `XREADGROUP`, with one consumer group per source identity (`CacheOptions.SourceUri`, the machine name by default). Processes that share a machine need distinct `SourceUri` values to act as independent consumers. Delivery is at-least-once and durable: events stay in the stream and replay if a consumer falls behind or restarts. The consumer polls at `PollInterval` (250 ms by default). By default (`NotifyEnabled`) the publisher also rings a Pub/Sub notify channel, a doorbell that wakes the poll loop at once. While the doorbell is live the consumer polls at `NotifiedPollInterval`, and the wait grows to `IdlePollInterval` while the stream stays idle. Delivery then takes a few round trips in the common case, and stream durability still covers lagging or restarted consumers. Without the doorbell, worst-case invalidation latency is one polling interval.

`RedisPubSub` (`"RedisPubSub"`) uses Redis Pub/Sub directly. It is simpler and has lower steady-state overhead, but delivery is fire-and-forget: a message published while a subscriber is disconnected or lagging is lost. It suits caches where an occasional stale local entry is acceptable and you want to minimize Redis CPU.

`ITopicFactory` resolves a topic provider by name, and the provider creates the topic for a `TopicKey`. Topics carry `ICacheEvent` payloads. The multilayer cache uses one topic per value type for invalidation events by default. `CacheOptions.DefaultTopic` sets the transport (`"RedisStreams"` by default) used when a cache names none.

Cross-node sync has a cost: every write fans out an event to every node on the topic. In a large cluster with a high write rate, that traffic can matter. The per-topic options (polling interval, consumer capacity, stream trimming) control the fan-out without touching the cache. Topics can also serve as a lightweight event bus for other coordination inside a service.

See also: [how-to/broadcast.md](how-to/broadcast.md), [reference/settings.md](reference/settings.md#cachingbroadcastredisstreams-redisstreamstopicoptions).

---

## Locks

`MultilayerCache.GetOrAddAsync` can deduplicate concurrent generator calls with two cooperating mechanisms.

The in-process single-flight is a table of runs keyed on the cache key (`LocalSingleFlightEnabled`, on by default for `InMemoryRedis` and `InMemory`). When several callers on one node miss the same key, the first takes the key's run and runs the generator. The others join the run and receive its result. Nobody waits on a lock, so there is no timeout to tune. A caller stops waiting only through its cancellation token.

`IDistributedLock` extends single-flight across nodes. The default implementation, `RedisDistributedLock`, uses Redis `SET NX`. A node that loses the acquire waits with exponential backoff and then re-checks the cache instead of running its own generator. This stops every replica from doing the same costly work after a cluster-wide miss. The lock is off by default (`DistributedLockEnabled` is null, which means false). To turn it on, set `DistributedLockEnabled: true` on the provider options or in a `CachePolicy.Lock` block.

Cross-node single-flight needs the `InMemoryRedis` provider. `AddInMemoryRedis()` registers `RedisDistributedLock` for you. The `InMemory` provider always passes `NullDistributedLock` to `MultilayerCache`, so its lock options are inert, even if you add `.AddRedisDistributedLock()`. Call `AddRedisDistributedLock()` only to register `IDistributedLock` for direct use in your own code.

When the distributed lock is enabled, `GetOrAddAsync` takes the key's run first, which is cheap and in-process. The caller that runs the generator then tries the distributed lock and reads both tiers again once it holds it. Callers that join the run never touch Redis. If the lock cannot be acquired (it is contended, or Redis is unavailable), the call falls back to per-node single-flight, so lock failures never stall a caller indefinitely. The aim is to reduce redundant work, and neither lock guarantees exactly-once generator execution.

`NullDistributedLock` is the no-op default when no distributed lock is registered. Single-node and local-development setups lose nothing with it, because single-flight still coalesces callers within the process. For multi-node deployments, enable the distributed lock when the generator is expensive and a simultaneous cold miss across the cluster would hurt.

`ICache.TryAddAsync` answers a different question. It writes the key only if it is absent (Redis `SET NX`) and returns `true` only to the caller that created it. Use it for at-most-once decisions keyed by something: a dedup marker, an idempotency key, electing the node that runs a job. It is not a lock. The claim expires on its own TTL, and a later `SetAsync` or `RemoveAsync` on the key ignores it. When you need a lease you can release early, use `IDistributedLock`. When you need an atomic, expiring "first one here wins" marker, use `TryAddAsync`. See [the interfaces reference](reference/interfaces.md#icache) for the per-provider behavior, including why it fails closed when the distributed tier is disconnected.

The `Lock` member of `CachePolicy` (a `LockProfile?`) tunes locks per cache. It mirrors the lock fields on the cache-wide options and merges field by field with the default policy, so a named policy can override one field and inherit the rest.

See also: [how-to/resilience.md](how-to/resilience.md#stampede-protection), [recipes/avoid-raw-iredisconnector.md](recipes/avoid-raw-iredisconnector.md), [recipes/conditional-add.md](recipes/conditional-add.md).

---

## Policies

`CachePolicy` is the per-cache-instance configuration record. An `ICache<T>` / `IHashCache<T>` that is injected or built from an `ICacheFactory` binds a policy by name at construction, and the default name is `typeof(T).FullName`. The `CreateCache<T>` and `CreateHashCache<T>` extensions on `ICacheFactory` bind no named policy unless you pass one, and the cache then uses the factory's default policy. The policy drives lifetimes, the factory timeout, jitter, rehydration, locks and the serializer for that cache. Policies are declared in configuration under `Caching.Policies`, so you can add or change one without recompiling.

A `null` field means "inherit from the next level". Resolution runs from the call to the default:

1. A per-call argument, such as an explicit `expiration:`, wins over everything else.
2. The named policy (`CacheOptions.Policies[name]`), already merged with `CacheOptions.DefaultCachePolicy`.
3. The cache instance's effective default: the provider options merged with `CacheOptions.DefaultCachePolicy`. For lock fields, `MultilayerCache` then applies built-in fallbacks.

To switch a feature off explicitly, set its boolean to `false`, not `null`. If `DefaultCachePolicy` enables rehydration and a named policy sets `RehydrateEnabled = null`, rehydration stays on. `RehydrateEnabled = false` turns it off for that cache only. `LockProfile` and `SerializerPolicy` merge field by field. `RehydrateOptions` is replaced as a whole when a named policy sets it, so a policy that changes only `Threshold` must restate the other fields. Most services need no policy configuration. Named policies pay off when caches for different data have different freshness or cost needs.

Lifetimes are layered. `LocalExpiration` caps the local lifetime for one cache, like `LocalMaxExpiration` does for a provider. `LocalExpirationOnRead` caps a copy kept from a distributed read, and `LocalExpirationDisconnected` applies while the distributed tier is down. `DistributedExpiration` is the Redis lifetime used when the caller passes no `expiration:`.

`FactoryTimeout` is the longest the generator may run inside `GetOrAddAsync`. Past it, the generator's cancellation token is cancelled. A generator that honors the token ends the call with a `TimeoutException`. A generator that ignores the token keeps running, and its result is used when it returns. With no timeout the generator runs without a deadline, so set one for generators that call external services. Otherwise a slow upstream can hold a lock for a long time.

`JitterMaxDuration` adds a random offset from `[0, JitterMaxDuration)` to the Redis expiration at write time, unless the caller passed an explicit expiration. It spreads expirations after a bulk warm-up, so entries written together do not all fall off Redis at the same moment. `LocalJitterMaxDuration` does the same for the local lifetime. Keep the jitter smaller than the base lifetime.

Rehydration refreshes entries in the background before they expire. When `RehydrateEnabled` is `true` and `Rehydrate` carries a `RehydrateOptions`, the first read after an entry passes `Threshold` of its lifetime (0.75 by default) schedules a background generator run. Foreground callers keep getting the current value. After a failed refresh, an exponential cooldown (`BaseCooldown`, `MaxCooldown`) keeps the upstream from being hit repeatedly, and the distributed lock's TTL enforces it across nodes. A node that wins the per-key lock first reads the key from the distributed tier. If another node already refreshed it, this node adopts that copy and skips the generator. See [how-to/resilience.md](how-to/resilience.md#rehydration) for the settings, adoption rules and telemetry.

### Background distributed writes

`BackgroundDistributedWrite` (off by default) makes a single-key `SetAsync`, and the write after a `GetOrAddAsync` miss, return once the value is in the local tier. The distributed write runs detached. Batch writes, `RemoveAsync`, refresh and metadata writes, and a fill under the distributed lock stay awaited. The `IDistributedCache` adapter always writes in the foreground.

Three consequences matter when you turn it on:

- Writes to one key reach Redis in the order they were issued, and an awaited write or removal of the key waits for the background writes still running.
- Other nodes can read the previous value until the write lands, about one round trip. If the write fails, the value stays local for `LocalMaxExpirationDisconnected` and no event is sent.
- At most `MaxBackgroundWrites` run at once, and a write past that is done in the foreground. Disposing the cache waits up to `BackgroundWriteDrainTimeout` for the rest.

Do not mutate a value after passing it to a write, because the local tier holds it. A local fill that races a write or a peer's event for the same key keeps nothing locally, so an older value cannot replace a newer one. The `uipath.caching.background_write.fill_refused` and `uipath.caching.background_write.coalesced` metrics count those cases. Two awaited writes of one key that overlap in one node keep nothing locally, since their replies can be handled in another order than Redis took the writes; a hash with `PeerFieldUpdates` on is kept where its write count tells the order. The options are in [reference/settings.md](reference/settings.md).

### A generated value stored after a peer removed the key

A node can store a generated value just after another node removed the key, because the removal's event arrives a little later than the removal. The node remembers for 10 seconds which keys it generated and stored, 4,096 at most in each cache. When it then hears that a peer removed such a key, or cleared the topic or a prefix that the key has, it removes the key from the distributed tier and publishes that. A later read generates the value again. A generated `null` that the cache stores counts as a value.

A write of the whole value or a removal by the node itself, once Redis has taken it, ends this for the key. A refresh, a create that found the key, a conditional write that found the same value, a `HashReplace` merge, and a write that failed or whose outcome is not known do not, because the old value or part of it can still be there.

- An event marks why it was sent in the property `_cause_`, beside a `_version_` with no value, by which 3.1.x nodes read it as an event without properties. When a node takes a value back, its event alone makes no other node do the same, so nodes that generate a hot key do not remove each other's values. A peer that has also heard a write of the key since its own load began does take its value back, because the first node may have removed that write. A generated value that a node announces is marked as one: a peer drops or refreshes its local copy as before, but it does not count as a write.
- A clear by prefix names its prefix in the property `_prefix_`. The nodes still drop all their local copies of the topic, but remove only the generated values whose key has the prefix. A clear from an older node names none and counts for every key.
- The removal can also take a newer value that a peer wrote meanwhile. That costs a miss, never an older value.
- `uipath.caching.fill.undone` counts these, tagged `cache.name` and `result`: `undone`, `unknown` (the command failed or timed out), `refused` (the cache was disposed), `superseded` (the node changed the key first), `failed` or `dropped` (more than 4,096 keys waited).

This does not cover an event that is lost or arrives after more than 10 seconds, a `Redis` cache with no local tier, which hears no events, a value stored with `TryFillAsync`, a store whose outcome is not known and that Redis takes only after the node has removed the key again, or the values that a many-key `GetOrAddAsync` generates again in the background before they expire. A `TryFillAsync` that stores a value does not end what the node remembers of an earlier fill of the key, since its value may have been loaded before the removal, so a removal heard later can take it back. With `RemoveTombstone` on, the store itself is refused, and the node remembers nothing.

### Refresh on a peer's write

By default, when a peer writes a key that this node holds and has read recently (within the policy's `LocalExpiration`), the node keeps serving its copy and refreshes it from the distributed tier in the background. An entry no local read has hit in that time is idle and is dropped, as it would be without this feature. After a peer's write, the node serves its old copy until the refresh lands, typically one round trip. A local write always wins over a refresh. `RefreshLocalRetryWindow` (100 ms by default) lets a refresh that could not settle be read again for a short time.

Removals, topic-wide invalidations, subscription gaps, losses, any event while the distributed tier is disconnected, and policies that opted out still drop the copy at once. Opt out per policy with `RefreshLocalOnPeerWrite: false` for read-after-peer-write data such as revocations. The outcomes are reported by these metrics, each tagged with the cache name:

- `uipath.caching.peer_refresh.started`, `.kept` and `.discarded` (a refresh lost to a newer local write) count refreshes.
- `uipath.caching.peer_refresh.read_ms` measures the distributed read.
- `uipath.caching.peer_refresh.dropped` counts dropped local copies, with a `reason` tag of `idle`, `not_found`, `failed`, `timed_out`, `declined`, `overflow`, `still_dirty`, `expired` or `not_kept`.

Only the `failed` and `timed_out` drops also emit a `uipath.caching.peer_refresh.dropped` event, because they point at the distributed tier.

### Quiet fills

`TryFillAsync` ([how-to/quiet-fills.md](how-to/quiet-fills.md)) writes the distributed tier without an event, as the fill after a `GetOrAddAsync` miss does. `SetIfChangedAsync` sends no event when the stored value is unchanged, and announces a replacement as a normal write does. When no event is sent, peers are not told, so a copy a peer already holds lasts until its own local lifetime ends. That copy can exist only if the distributed tier lost the key early, and it lives at most as long as the smaller of the entry's TTL and `LocalMaxExpiration`.

The write after a miss only stores the value if the key is absent. A call that loses returns the value it found and keeps it locally, and its own generated value is discarded, so nodes that miss together converge on the first write. A fill also watches its own key from before the generator runs until the value is kept. If anything changes the key meanwhile, the value is returned to the caller but neither written nor kept.

See also: [how-to/resilience.md](how-to/resilience.md#named-policies), [reference/settings.md](reference/settings.md#policiesname-cachepolicy).

---

## Value serializers and the format header

Values are JSON unless a policy says otherwise. A policy chooses its format with `Serializer`, a `SerializerPolicy` with three settings:

- `Write` names a registered serializer, or `json`. Its values are stored behind a *format id* (a one-byte or two-byte header, see [format ids](reference/format-ids.md)). JSON has no header, and no JSON text starts with a byte a header can use.
- `Read` lists the formats the policy accepts, plus the one it writes. Any other registered format is a counted miss (`uipath.caching.serializer.unreadable`), and the key stays as it is. A string value in a format that no serializer is registered for is a miss too, if the read looks for a header (see [custom proxies](how-to/extending.md#choosing-when-a-format-is-written)). When a serializer is registered and `RemoveUnreadable` is on, the default, a read that recognizes such a header also tries to delete the key, unless the value changed in the meantime.
- `MigrateOnRead` rewrites a value read in another format into the `Write` format, in the background.

The reader looks at the first byte. A format id picks the serializer registered for it, and anything else is JSON. Unless the policy limits `Read`, this works whatever the reading policy writes, so a key written as JSON, then MessagePack, then JSON again reads correctly each time. Hash fields and a hash's `_metadata_` field follow the same rule. Events stay JSON unless you register an event format such as `AddMessagePackEvents`.

Three settings decide how a new format reaches the fleet:

| Setting | What it does |
|---|---|
| `FormatNegotiation:Mode` = `Auto` (default) | A node writes the policy's format only while every node on the transport is known to read it, and writes JSON until then. A node that registers the serializer and sets `Write` can be deployed in one step. This needs the default JSON proxy or an `IHeaderFreeSerializerProxy`. Until the switch the latter writes its own bytes, not plain JSON, so every node that shares the keys must read them. With another custom proxy nothing is held back, and deploying readers first does not help (see [custom proxies](how-to/extending.md#choosing-when-a-format-is-written)). |
| `FormatNegotiation:Mode` = `Force` | A node writes exactly what each policy says, with no node list. Deploy readers first and set `Write` only after every node has the serializer registered. |
| `Serializer.MigrateOnRead` | Moves values already in Redis to the `Write` format as they are read. It never rewrites toward JSON and never rewrites while the node list holds the format back. |

With the default JSON proxy, switching a policy back to JSON is safe at any time: new writes are JSON and older values still read. A node that cannot read a format treats the value as a miss and the generator rewrites it, so a bad rollout costs load, never a wrong value. With an `IHeaderFreeSerializerProxy` the same holds only on nodes that look for a header: those with a serializer registered and, for string values, those with `RemoveUnreadable` off.

For the rollout steps, node list behavior, migration limits, the inventory and sweep calls and rollback, see [Rolling out a serializer change](how-to/extending.md#rolling-out-a-serializer-change). To write or register a serializer, see [how-to/extending.md](how-to/extending.md#value-serializers).

### Entry frames

On a Redis provider with `EntryMetadataEnabled`, a value is stored in an *entry frame* when its policy has `FailSafeDistributedEnabled` or when it carries conditional refresh validators (see [Conditional refresh](how-to/choosing-a-get-or-add-overload.md#conditional-refresh-with-getoraddasync)). The frame is a short head in front of the value's own bytes. It holds the logical expiration and, when there is one, the stale window, the modification time and the ETag. With a window, the key's TTL is the lifetime plus the window.

Every node on 4.0.0 reads frames, whether or not the option is on. Frames are written only while the frame write gate is open, which follows the same rule as other formats: it opens once every node the transport shows advertises it and `UpgradeHold` has passed. A node before 4.0 reads no frame and advertises nothing, so it keeps frames back. With `FormatNegotiation:Mode` = `Force` nothing keeps them back, so every node must read frames first. The rollout and rollback order is in [Fail-safe from the Redis copy](how-to/resilience.md#rollout).

`RedisCacheOptions.FrameClock` decides whose clock judges a frame. `Server` (the default) reads the key's TTL together with the value. `Client` sends one `GET` and judges the frame by its own expiration on the reading node's clock, which is cheaper but trusts the nodes' clocks to agree. Clock skew then moves a value's end by the skew, never past the key's own TTL. Use `Client` only where NTP or chrony holds the skew small. The settings are in [reference/settings.md](reference/settings.md).

A custom serializer that writes no format header, and whose bytes can start with `0x0E`, should add a header. Its output can be misread as a frame. JSON text and every value with a format header never are.

---

## Telemetry

`ICachingTelemetryProvider` is the instrumentation seam. The library takes no dependency on a particular telemetry SDK. It calls four methods on this interface and the host decides where the signal goes: OpenTelemetry, an in-house system, or a test double that records calls.

`TrackEvent` reports rehydration outcomes, lock acquire and release, connection-monitor state changes and stream receipts. `TrackMetric` reports counters and timings, such as statistics flushed at `StatisticsFlushInterval`. `TrackDependency` records Redis dependency calls with start time and duration, in the standard OpenTelemetry dependency model. `TrackException` captures failures inside resilience pipelines, such as a generator timeout. Hit and miss outcomes flow through `TelemetryScope.Track(hit)` as the metrics `Caching.Stats.Hits.<provider>.<method>.<type>` and `Caching.Stats.Misses.<provider>.<method>.<type>`.

The tag parameters are `TelemetryTags<string>` (and `TelemetryTags<double>` for metric dimensions), a struct that holds up to nine pairs inline, so the hot path allocates no dictionary. A provider can implement `ITelemetryListening` to say when nothing would be recorded, and the Redis operation timer and the topic metrics then skip their work.

The usual integration is OpenTelemetry. `.AddOpenTelemetry()` on the cache builder registers `UiPath.Caching.OpenTelemetry.CachingTelemetryProvider`, backed by an `ActivitySource` and a `Meter` both named `UiPath.Caching`. Add them to your OpenTelemetry setup with `AddSource("UiPath.Caching")` and `AddMeter("UiPath.Caching")`. Raw Redis command spans are a separate, optional layer: supply a custom `IConnectionMultiplexerFactory` that calls `StackExchangeRedisInstrumentation.AddConnection(...)` on each new connection. The cache-level signals flow either way.

You can also register your own `ICachingTelemetryProvider` instead of calling `.AddOpenTelemetry()`. The interface has four methods and no default bodies, so a provider implements each one, with an empty body for a signal it drops. Moq or NSubstitute can mock it in tests.

See also: [how-to/telemetry-and-strategies.md](how-to/telemetry-and-strategies.md), [recipes/custom-telemetry-provider.md](recipes/custom-telemetry-provider.md).

---

## Two surfaces

Most consumers use the typed surface, `ICache<T>` and `IHashCache<T>`, created through `ICacheFactory` extension methods. It gives compile-time safety, one `ICacheKeyStrategy` per cache, and `CachePolicy` resolution by `typeof(T).FullName` for injected caches. The non-generic `ICache` and `IHashCache` are the dynamic-key surface, for code where the key or value type varies per call. Neither is more capable than the other. They fit different problems.

A service typically declares extension methods on `ICacheFactory` that return `ICache<UserDto>` or `IHashCache<OrgPermissions>`, each with a prebuilt key strategy. Callers write `factory.Users()` and need no knowledge of keys, policies or provider names. Tuning one cache's lifetime or enabling rehydration is a named entry in `CacheOptions.Policies`, with no code change when the method passes the resolved policy. All of a service's typed caches also show up as methods on `ICacheFactory`, which makes them easy to find.

`IHashCache<T>` is the variant for hash-structured values. A hash key maps to a dictionary of fields, and you can read or remove individual fields. Removing a field keeps the other fields in Redis, but each node drops its whole local copy of the hash. Per-user settings stored as a map are a typical fit. It resolves policies the same way `ICache<T>` does, including the factory extension caveat above.

The non-generic surface appears in framework-level glue where the key or value type is unknown until call time. A MediatR pipeline behavior that caches arbitrary query responses is the usual example. The behavior receives a dynamic request type, builds a key from its properties and calls `GetOrAddAsync` on a bare `ICache`. Using `ICache<T>` there would need one cache instance per query type.

Both surfaces are cheap to keep alive. `CreateCache()` does no connection pooling or heavy setup, because the provider manages the Redis connection. It is fine to inject `ICacheFactory` into a singleton and to call `factory.Users()` on every request, since the result is the same cache instance each time.

See also: [reference/interfaces.md](reference/interfaces.md), [recipes/factory-extension-methods.md](recipes/factory-extension-methods.md), [recipes/mediatr-pipeline-behavior.md](recipes/mediatr-pipeline-behavior.md).

### Typed keys

`ICache<TKey, TValue>` is the typed surface for a cache whose keys are not `CacheKey` values. Pick it over `ICache<T>` when every caller would otherwise build the key from the same id, or when the values are plain structs such as `bool`, `int` or `DateTime`. You create it from a `CacheDefinition<TKey, TValue>`, and each member forwards to the member of the same family on `ICache<T>`, so lifetimes, single flight, fail-safe and events are unchanged.

```csharp
public readonly record struct MembershipKey(Guid TenantId, int UserId);

private static readonly CacheDefinition<MembershipKey, bool> Memberships = CacheDefinition.Create<MembershipKey, bool>(
    "memberships", KnownCacheProviderNames.InMemoryRedis, new PrefixCacheKeyStrategy("memberships"),
    keyFormat: static key => $"{key.TenantId}:{key.UserId}");

ICache<MembershipKey, bool> memberships = factory.CreateCacheFrom(Memberships);
CacheValue<bool> read = await memberships.TryGetAsync(new MembershipKey(tenantId, userId), ct);
```

Every member formats its key with the definition's `keyFormat`. It can be left out for `string`, `int`, `long` and `Guid`, where the key text is what the implicit conversion to `CacheKey` gives, so the typed cache and `ICache<T>` name the same entry under the same key strategy. A `string` is therefore normalized, by default trimmed and lowercased (with `CacheOptions.KeyCasing` set to `Sensitive`, only trimmed); pass `keyFormat: CacheKey.Verbatim` to keep it as given. Every other key type needs a formatter, and `Create` throws `ArgumentException` without one.

`TryGetAsync` returns `CacheValue<TValue>`, and `Found` is true only for a stored value that is not null, so a stored `false` or `0` is found and a miss is not. With `CacheNullValues` on, a stored null still reads as not found. There is no `GetAsync` that returns the bare value, because a plain struct miss would look like the default value. A plain struct is stored as `TValue?`, with the same key and bytes as `ICache<TValue?>` writes, and the key strategy and `CacheDefinition.ValueType` see that type.

Batch reads and batch `GetOrAddAsync` answer in the order of the keys, and a key that appears twice gets its value at both places. The batch generator runs at most once on the calling path, with the missing keys in that order (rehydration can also run it in the background, as in [Batch get-or-add](#batch-get-or-add)); a key it does not return reads as not found and is not cached.

The typed surface has no `CacheKeyHandler` interpolated-key overloads, no `TState` or `TArg` overloads (the generator receives the key), no `GetOrAddResultAsync`, and no `SetManyAsync` or `RemoveManyAsync` (`SetAsync` and `RemoveAsync` take arrays).

Some answers differ by value type and provider:

- For a `ReadOnlyMemory<byte>` value, an empty value reads as a miss, and a generator in a conditional refresh sees no previous value for it.
- For a plain struct value, a stored null (written through an `ICache<T?>` that shares the key, with `CacheNullValues` on) reads as not found in `TryGetAsync` and in batch answers. It is still a hit, so the single-key `GetOrAddAsync` and `GetOrAddWithExpirationAsync` answer the default value and do not run the generator. `FillResult.Existing` and `ChangeResult.Current` hold the default value too.
- On the memory provider, a conditional refresh gets a previous value only when fail-safe is enabled, or in a background rehydration.
- The `Expiration` of a fill or change result is null on every provider that keeps a memory copy (`InMemory` and `InMemoryRedis`). Only the `Redis` provider sets it. See [Quiet fills](how-to/quiet-fills.md).

### Clearing one cache

`ICache<T>.ClearAsync()` removes what one typed cache holds. It is meant for an administrative action or a rare event, not for a request path: on a Redis-backed provider it scans every Redis primary, so its cost grows with the number of keys in Redis, not with the size of the cache.

The clear finds the cache's keys by their prefix, so the cache needs a key strategy whose layout declares a prefix, which `PrefixCacheKeyStrategy` does (a custom strategy must write exactly that prefix before the name), and a Redis-backed provider also needs a built-in Redis key strategy (the default prefix strategy, with or without shard keys, or a `RedisKeyFormat`). A provider's own cache key strategy must meet the same rule or be the default one. A prefix that holds a brace, or starts or ends with white space, is refused, and so is a custom local store or Redis tier that cannot list its keys, or a cache with no clear support, such as a custom provider's `ICache`. In each case `ClearAsync` throws `NotSupportedException` with the reason.

The prefix is all that identifies the keys. A clear removes the string cache keys under it, including the keys of a second cache with the same prefix or with a nested one (`roles` also clears `roles:admin`). With a shard (hash tag) key format, a leftover key under the prefix that has no tag is matched by the scan but stays, because the remove addresses the tagged key; the cache cannot read such a key either. Hash cache and set cache keys are not touched.

On `InMemoryRedis`, a clear does the following:

1. It scans every primary for the string keys under the prefix, in pages of 500, and removes each page as any remove does, so other nodes drop those keys.
2. It removes this node's memory entries and fail-safe values under the prefix, and the writes under it that this node still holds for later: queued in the background, or kept for replay after a Redis outage. A value that a generator is making on this node for such a key goes to its callers and is not stored.
3. It publishes one topic invalidation. Every other node then drops all its memory entries of the cache's value type, so other caches of that type reload from Redis there, as after a batch above `BatchTopicInvalidationThreshold`. A node that has used fail-safe for that type also drops its provider's fail-safe values of every value type.

Without broadcast, other nodes hear nothing and keep their memory copies until they expire. The `Redis` provider has no memory tier, so it only scans and removes. On `InMemory`, a clear removes this node's entries and fail-safe values under the prefix, and a value being generated for such a key is not kept. With broadcast enabled, other nodes drop the keys this node held and then, through the topic invalidation, all memory entries of the value type. A node that has used fail-safe for that type also drops the provider's fail-safe values of every value type. Without broadcast, only this node changes. On a disabled provider, a cache that meets the prefix rule returns without doing anything.

A clear is not atomic. A write that runs during the clear can survive it. A load that began before the clear on another node, or in a cache of the `Redis` provider, can store its value after the clear when the key existed nowhere yet. With `DisconnectedWriteReplayLimit` above 0 (it is off by default), a clear drops only the writes that the node running it keeps for replay; another node can still send a kept write for a key that exists nowhere else, and the value returns. The clear compares the primaries and the slot ranges the client knows before and after the scan. It does not detect a slot move the client has not learned of yet, or a server that restarted, or failed over behind the same address, during the scan, and the keys of such a server can then be skipped. On a node with no broadcast, where the cache has so far used no fail-safe, background write or conditional write (such as `SetIfChangedAsync`), a read that was already in flight when the clear ran can put the old value back into that node's memory until it expires there, as with a remove.

A clear that throws may have removed part of the cache:

- `RedisConnectionException`: no primary is connected, a cluster node gives no slot map, the connected primaries of a cluster do not hold every slot, or the connector does not answer which key prefix it adds, and then the clear removes nothing. The slot check reads the cluster configuration the client cached for each primary. When a node has no cached slot map, or the cached configuration does not show every slot on a connected primary, the clear refreshes the client's cluster configuration once and judges by what the refresh read. It is refused when a node still gives no slot map, when the refreshed configuration still shows a slot with no connected primary, when the refresh could not run or read nothing new, or when the connector is a custom one. It is also thrown after the scan when the primaries or their slots changed during the clear, so some keys may remain, and a connection lost during the scan can throw it after some pages were removed.
- `TimeoutException`: a command timed out (`RedisTimeoutException` is a `TimeoutException`), as a slow `SCAN` does, or the resilience pipeline's circuit was open while the first connect was still pending. Other errors from Redis and from the resilience pipeline pass through to the caller.
- `InvalidOperationException`: a key could not be removed or announced. It is thrown at the end of the clear.
- `OperationCanceledException`: the clear was cancelled.

For a cache handed out by a key move router, see [Operating a key move](how-to/key-move.md).

---

## Batch get-or-add

`GetOrAddAsync(entries, generator, ...)` pairs each key with a caller state (`TState`), such as a database id or a request object. It probes every key once, then calls the generator at most once on the calling path, with only the states of the entries that missed both tiers. It does not call the generator at all when nothing missed. A generator that reads a database or an HTTP API therefore makes one round trip for N misses instead of N, and no call site has to parse a cache key to recover an id.

Cache operations de-duplicate by `CacheKey`: one probe, one lock participant and one write per distinct key. Results de-duplicate by state: one entry per distinct requested state, in first-occurrence order. If two states share a key, the generator is asked once, about the first state seen, and its value is reported under both. One state paired with two keys is a caller error. The first occurrence wins and the second key is dropped.

Three behaviors affect how you write the generator:

- A state the generator does not return comes back as `default(T)` and is not cached, so the next call retries the source. Return an explicit `null` to remember the miss (subject to `CacheNullValues`).
- Within a node, each missing key has one generator run at a time. A batch or a single-key call that misses a key already being generated joins that run, and the generator runs only for the remaining keys. With the distributed lock on, the batch also takes one lock derived from the whole set of its missing keys. Across nodes, only batches with identical miss sets exclude each other.
- With rehydration on, hit keys past their threshold are refreshed by one background generator call. It can run concurrently with the calling-path call over a different key set, so the generator must be safe to call concurrently with itself.

If your keys already are their identity, pair each key with itself (`TState` is `CacheKey`). There is no key-only async overload, as [recipes/batch-get-or-add.md](recipes/batch-get-or-add.md#keys-you-already-own) shows.

See also: [recipes/batch-get-or-add.md](recipes/batch-get-or-add.md), [reference/interfaces.md](reference/interfaces.md), [how-to/resilience.md](how-to/resilience.md#stampede-protection).

---

## Set caches

The caches above map one key to one value (`ICache<T>`) or to a bag of named fields (`IHashCache<T>`). A third shape maps a key to an unordered collection of unique members, backed by a Redis set. It lives in the opt-in `UiPath.Caching.Queue` package. You reach it through `ISetCache<T>` / `ISetCache`, created by `IQueueCacheFactory` instead of `ICacheFactory`.

The package name is misleading, because a set is not a queue. Members have no insertion order, and `PopAsync` removes a random member (`SPOP`), not the oldest. Nothing here delivers, acknowledges or redelivers work items. A set cache is a primitive for de-duplication, membership tests and "claim any one of these" distribution.

### Registration and backings

Three registration methods mirror the core ones and share their configuration sections. Add the one that matches your backing. You may register more than one, and the factory then selects by provider name.

Add `using UiPath.Caching.Queue.Config;` for the three extensions.

```csharp
b.AddQueueMemory();        // local tier only, no Redis prerequisite
b.AddQueueRedis();         // distributed tier only; requires the core Redis services
b.AddQueueInMemoryRedis(); // multilayer; also registers the Redis backing it uses as its distributed tier
```

Each registers the `IQueueCacheProvider` for its backing, plus `IQueueCacheFactory`, `ISetCache` and `ISetCache<T>`. `AddQueueInMemoryRedis` contributes two providers, because the multilayer provider resolves its distributed tier through the Redis one. The factory picks a provider by `CacheOptions.DefaultCache`, as the core factory does, so a memory-only service must point `DefaultCache` at `InMemory`.

When caching is off, or the registered backing is disabled, the registration degrades to `NullSetCache`: reads report empty and writes report nothing written. Asking the factory for an unregistered or disabled provider by name does not return a no-op. It returns whatever `DefaultCache` resolves to, and only when that is missing or disabled too do you get `NullSetCache`. Disabling the `Redis` backing therefore does not make an explicit `CreateSetCache("Redis")` inert.

Avoid registering both queue backings while `DefaultCache` is `InMemoryRedis` and the `Redis` one is disabled. The outcome depends on registration order, and neither is what you want:

- `AddQueueInMemoryRedis()` then `AddQueueRedis()` throws `InvalidOperationException` on first use. The multilayer provider builds its distributed tier by asking the factory for `Redis`, the disabled provider forwards that to the default (the multilayer provider itself), and it re-enters its own lazy initializer.
- `AddQueueRedis()` then `AddQueueInMemoryRedis()` turns the whole queue surface into no-ops, because the disabled registration installs the null factory first.

`AddQueueInMemoryRedis()` on its own is fine. To turn the Redis set cache off, leave the multilayer backing out instead of disabling the tier under it. Options bind from the same `Caching:InMemory`, `Caching:Redis` and `Caching:InMemoryRedis` sections as the core providers, as described in [reference/settings.md](reference/settings.md#queue-caches-uipathcachingqueue).

On Redis, a set cache has its own keyspace segment, `se`, next to `s` for values and `h` for hashes, so a set and a string cache can share a key name. Writes go to the primary, and reads go to the primary unless `ReadFrom` is `Replica`. An add is one transaction that applies `SADD` and the key's expiry together. As with the core Redis caches, a Redis failure is logged and swallowed: reads report empty and writes report nothing written.

### Expiration applies to the key, not the member

Redis sets have no per-member TTL. Every expiration (from the caller, `CachePolicy.DistributedExpiration`, the provider's `DefaultExpiration` or `CachePolicy.DefaultDistributedExpiration`) applies to the whole key. Every add that carries at least one member re-applies it, so adding one member resets the lifetime of the entire set. Usually that extends it, and a caller who passes an earlier deadline shortens it. An add with an empty collection returns before the write, so it cannot refresh a set's lifetime. On the Redis backing the chain always resolves to some deadline, so a set never lives forever by default. A non-positive duration, or a deadline in the past, raises `ArgumentOutOfRangeException`.

### What the multilayer set cache caches

`AddQueueInMemoryRedis` puts an in-process snapshot in front of the Redis set. Its coherence model differs from the key-value caches. There is no backplane: no Streams message and no Pub/Sub invalidation. Three rules keep local state in step instead.

- A snapshot is created only by a full read that returns something. `MembersAsync` on a local miss fetches the set and stores all of it, bounded by `LocalMaxExpiration`. An empty fetch stores nothing. While connected, adds and removes update an existing snapshot but never create one, so a write-only node keeps nothing locally. With `UseLocalOnlyWhenDisconnected` in force, adds do create local state, capped by `LocalMaxExpirationDisconnected`.
- Reads (`MembersAsync`, `CountAsync`, `ContainsItemAsync`, `ContainsAsync`) are answered locally when a snapshot exists and never reach Redis.
- Pops always go to Redis while connected, then remove what they popped from the local snapshot. Two nodes therefore never pop the same member because one held a stale view.

Another node's adds and removes are invisible to this node until its snapshot expires. `LocalMaxExpiration` is the only staleness bound. It defaults to one minute, and `null` stores snapshots with no time bound, which leaves cross-node staleness unbounded and is wrong for a multi-node deployment. If many nodes write a set and readers need accuracy, keep that window short or use the `Redis` backing directly.

When the connection monitor is on and Redis is unreachable, the behavior follows the core multilayer cache. With `UseLocalOnlyWhenDisconnected`, the snapshot keeps serving reads and absorbs writes. Without it, the snapshot is dropped and reads report empty. Both switches are off by default. `LocalMaxExpirationDisconnected` (30 seconds) bounds only the local state that a disconnected add writes. It does not shorten a snapshot fetched while connected, and disconnected pops and removes leave that deadline alone.

### Retries and serialization

Popping is destructive and not idempotent: a retried `SPOP` removes a second member, and the first is lost with the failed reply. Pops therefore run on the pipeline named by `RedisSetCacheOptions.ResilienceKeyName`, which defaults to none. Name a pipeline that retries only where losing a member is acceptable. Everything else uses the standard `Read` and `Write` pipelines.

Membership is decided on serialized bytes, in both tiers, so the serializer is part of the contract. Two equal values must serialize identically, or the same logical member is stored twice and the tiers disagree about the set's contents.

See also: [reference/interfaces.md](reference/interfaces.md#set-surface), [reference/settings.md](reference/settings.md#queue-caches-uipathcachingqueue), [how-to/resilience.md](how-to/resilience.md), [how-to/extending.md](how-to/extending.md).
