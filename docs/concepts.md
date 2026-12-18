# Caching concepts

This page builds a mental model of the library. It explains the *what* and the
*why* of each concept so the how-to pages and reference tables are easier to
follow. If you have already worked through the quickstart, you have seen the
moving parts in action; this page explains why they are shaped the way they are.
Each section closes with a pointer to the place that carries the operational
detail.

The nine concepts covered here — providers, layers, topics, locks, policies,
telemetry, the two API surfaces, batch get-or-add, and set caches — are largely independent
of one another, but they compose. A single `GetOrAddAsync` call can touch all of
the first eight: the provider resolves which tiers to read and write, the layers
determine what is already in memory vs. Redis, topics keep remote nodes in sync
after the write, locks prevent redundant generator runs, the policy governs TTLs
and rehydration, and telemetry records the outcome. Set caches stand apart — a
separate package and a separate API shape, reusing the provider names and the
options sections but taking no part in get-or-add. Understanding each piece
individually makes the composed behavior predictable.

---

## Providers

A *provider* is the factory for an `ICache` / `IHashCache` pair backed by a
particular storage technology. The library ships three providers; which one a
cache instance uses is governed by `CacheOptions.DefaultCache`. The canonical
string values are collected on the static class `KnownCacheProviderNames`:
`"InMemory"`, `"Redis"`, and `"InMemoryRedis"`. Providers are registered in the
DI container by the cache builder (`AddMemory`, `AddRedis`, `AddInMemoryRedis`)
and resolved by name at runtime, so you can register multiple providers and
let individual caches opt into a non-default one by passing a provider name to
the factory.

Providers share one Redis connection. A *named caching stack*
(`AddNamedCaching`) is the other axis: the whole set of providers, locks and
topics again, on a second Redis connection, reached through keyed services under
the stack's name. See [recipes/second-redis-connection.md](recipes/second-redis-connection.md).

`InMemoryRedis` is the default and the right choice for most services. It
combines an in-process memory tier (L1) with a shared Redis tier (L2), and it
wires up cross-node L1 invalidation automatically via topics. When a service
runs multiple replicas, every node's in-memory snapshot stays consistent without
any application-level plumbing. The higher-level concepts of L1/L2 tiers and
topics are described in their own sections below; what matters here is that
`InMemoryRedis` is the composition that ties them together.

"Automatically" is literal: `AddInMemoryRedis()` calls `AddBroadcast()` for you, so
broadcast is on whether or not you call `AddBroadcast()` yourself, and a code-only
`AddBroadcast(enabled: false)` does not stick. To turn it off, or to keep L1+L2 while
using a transport other than Redis Streams (which matters against Redis-compatible
backends that lack `XREADGROUP`), see
[how-to/broadcast.md](how-to/broadcast.md#enabling-and-disabling-broadcast).

`Redis` is the provider to choose when you want every read and write to go
straight to Redis and never be fronted by an in-process copy. The typical reason
is footprint: if cached values are large or numerous enough that duplicating them
in every process's heap is prohibitive, `Redis` keeps memory consumption
bounded. It still benefits from the library's policy system, resilience
pipelines, and telemetry; only the in-process memory tier is absent. Because
there is no L1, cross-node invalidation via topics is also unnecessary for a
`Redis`-only deployment, though the broadcast infrastructure remains available
if you want it for other purposes.

Every Redis key the lib writes carries a short *Redis keyspace* segment between
`KeyNamespace` and the logical key — `s` for `ICache` STRING values, `h` for
`IHashCache` HASH values, `st` for Stream keys, `ps` for Pub/Sub channels (the
constants live on `RedisKeyspaces`). The keyspace prevents type-collision
errors when the same logical key is used by caches of different types: an
`ICache<User>` write at `user:42` becomes `my-service:s:user:42` on Redis while
an `IHashCache<UserField>` write at the same logical key becomes
`my-service:h:user:42`, so the two never compete for the same Redis key and no
`WRONGTYPE` error can occur. See
[how-to/telemetry-and-strategies.md](how-to/telemetry-and-strategies.md#final-key-shape-on-redis)
for the full key-shape breakdown.

`InMemory` is for single-process scenarios — CLI tools, integration tests, or a
service running in local development where a Redis instance is not available. No
Redis connection is required. Under the hood it uses `MultilayerCache` backed by
`NullCache` as the inner tier, so architecturally it is the same engine as
`InMemoryRedis` with Redis replaced by a no-op. The provider can participate in
the broadcast system if you both set `BroadcastEnable: true` on `InMemoryCacheOptions`
and call `AddBroadcast()` explicitly in the builder chain — unlike `AddInMemoryRedis()`,
`AddMemory()` does not wire `AddBroadcast()` for you. With both opted in, cross-node
invalidation logic can be tested without Redis by wiring an alternative topic transport.

A real pattern seen in consumer code is to select the provider at startup based
on configuration rather than hard-coding one. The service reads whether Redis is
enabled and supplies either `KnownCacheProviderNames.InMemoryRedis` or
`KnownCacheProviderNames.InMemory` as `CacheOptions.DefaultCache`. The cache
consumer code is identical either way — `GetOrAddAsync` works the same on any
provider — so the same binaries run in local development without Redis and in
production with it. The recipe page linked below shows the exact wiring,
including how to avoid leaking a Redis dependency into tests that do not need it.

When the three shipped providers don't fit — for example, you need a Memcached backend or an in-memory fake with deterministic eviction for integration tests — implement `ICacheProvider` and register it on the `ICacheFactory`. The full contract and a worked example live in [how-to/extending.md](how-to/extending.md#custom-cache-provider). The same path applies to broadcast: implement `ITopicProvider` for a non-Redis transport (Kafka, NATS, an in-memory test transport).

See also: [recipes/provider-fallback.md](recipes/provider-fallback.md), [how-to/resilience.md](how-to/resilience.md), [how-to/extending.md](how-to/extending.md).

---

## Layers (L1 / L2)

The `InMemoryRedis` provider (and, structurally, `InMemory` as well) is built on
`MultilayerCache`. That class wraps an inner `ICache` as the L2 tier and places
an in-process memory cache in front of it as L1.

A read from `GetAsync` or `GetOrAddAsync` always checks L1 first. If the key is
present in L1, the call returns immediately — no network round-trip. On an L1
miss the call fetches from L2 (Redis), writes the result into L1, and returns it
to the caller. If L2 also misses, the user-supplied generator runs, the result
is written to both tiers, and the call returns. The split is invisible to the
caller: `cache.GetAsync(key)` works the same whether the cache is `InMemoryRedis`,
`Redis`, or `InMemory`.

A layered cache keeps an adopted entry from a frame with a stale window only when its inner tier uses the same `TimeProvider` instance to measure the entry's lifetime.

Three options on `InMemoryRedisCacheOptions` shape how the two tiers interact.

`LocalMaxExpiration` caps the L1 TTL. When a value is written, the L1 entry's
effective lifetime is `min(entry.Expiration, LocalMaxExpiration)`. Keeping L1
entries short-lived (for example, capping at two minutes while L2 entries live
for an hour) limits how stale an in-process snapshot can become after a write
arrives from another node. In configuration:

```json
{
  "Caching": {
    "InMemoryRedis": {
      "LocalMaxExpiration": "00:02:00"
    }
  }
}
```

`LocalMaxExpirationDisconnected` is a tighter cap applied when the connection
monitor reports that L2 is unhealthy. The default is 30 seconds. When the Redis
connection is degraded you still want L1 to serve reads, but you want entries to
expire relatively quickly so that as soon as connectivity is restored the process
re-populates from a fresh L2 rather than serving stale data for the full
`LocalMaxExpiration` window.

`UseLocalOnlyWhenDisconnected`, on by default, changes the disconnected behavior
further: while L2 is unhealthy, an L1 hit is served and writes are kept in L1
only, capped at `LocalMaxExpirationDisconnected`. That serves potentially stale
data rather than losing the local copy during a Redis outage. Set it to `false` to
drop the local entry and answer a miss instead. An L1 miss still asks L2: the
monitor also tracks the broadcast connection, so "unhealthy" can mean only that one
is down, and with the fail-fast backlog policy a read on a dead data connection
fails at once rather than waiting for its timeout.

`ClearLocalOnReconnect`, also on by default, expires a `RedisPubSub` topic's
L1 entries when its connection is restored, through their change tokens, so on
any local tier. Invalidations published while the connection was down never
reached this node, so an entry cached before the outage could otherwise outlive a
change made during it. `RedisStreams` needs no clear: the consumer group resumes
after its last delivery and replays what the outage held back. When entries past
it were trimmed first, or the group or stream was removed while in use, the topic
expires every local entry it invalidates, whatever `ClearLocalOnReconnect` says.
Below Redis 7.0, which does not count the entries a group read, any trim past this
node's last delivery counts as a loss, even one that removed only entries it had
read. Concurrent single-key reads of one key share a single L2
read when they read the same value type with the same `LocalExpiration` (or
`LocalExpirationOnRead`) and `LocalExpirationDisconnected`, so the refill after a clear costs one read per key
per node for each such combination; reads that differ in any of them, and
multi-key reads, read L2 themselves.

A `GetOrAddAsync` miss takes the key's run and runs its generator, and the callers
that arrive meanwhile join the run and share its value. When L2 refuses the
write, the generated value is kept in L1 for `LocalMaxExpirationDisconnected`, so
callers that come after reuse it instead of each running the generator again.

A miss is one of two kinds. Redis answered that the key is absent, or the read
failed: it threw, timed out, or an open circuit refused it. After a failed read
the key may well hold a value, and Redis is in no state to take another, so the
value the generator returns is kept in L1 only, for
`LocalMaxExpirationDisconnected`, and is not written to L2. This is what happens
while L2 is disconnected, applied to the one key whose read failed; it needs no
connection monitor. The next read after the L1 copy expires asks L2 again. A
batch `GetOrAddAsync` decides per key: on a cluster, the keys of a slot whose read
failed are kept in L1 and the others are written. A stored value that cannot be
deserialized is not a failed read: it is a miss, and the generated value replaces
it.

The L1 copy does not outlast a change made while the generator ran: when this
node writes or removes the key, or a peer's event for it arrives, before the
generator returns, the generated value is returned to its callers but not kept.
Under a distributed lock the read made after the lock is taken decides, not the
read before it, and a failed read is always read again under the lock, even with
`DistributedLockSkipReread`. A fail-safe generation that finishes after
`FailSafeTimeout` keeps its value in L1 only, as it would have on time.

Two reads still treat a failure as a plain miss, so the value generated after
them is written to L2 as before: a read under a policy that serves stale reads
(`FailSafeAllowStaleReads`), and a hash cache read. An explicit `SetAsync` writes
L2 as it always did.

A refresh event from another node, sent by `RefreshAsync` or a metadata update,
drops this node's L1 copy of the key when an L2 tier sits below it. The node does
not renew the copy with the expiration the event carries, since L2 may not have
taken it, and its next read takes the value and its expiration from L2. On the
`InMemory` provider, which has no L2, and in the hash caches, the event renews
the L1 copy with the expiration it carries.

With `EntryMetadataEnabled` on the Redis provider, a value in L2 can have two lifetimes: the logical
expiration the caller asked for and, under a policy with `FailSafeDistributedEnabled`, a stale window
after it. Redis keeps the key for both. A read judges the value by its logical expiration, so past it
the value is a miss for every caller, and the expired copy stays in Redis only for the fail-safe
fallback of a cold node (see [Fail-safe from the Redis copy](how-to/resilience.md#fail-safe-from-the-redis-copy)).
A value read from such an entry stays bound, on this node's monotonic clock, to the key's own TTL:
L1 stops answering at its logical end as the read saw it.

Why split into two tiers at all? L1 eliminates Redis latency and bandwidth on
the hot path — for a busy service, removing the network hop from cache reads can
have a measurable throughput impact. L2 makes the cache survive a process
restart and lets multiple processes share a warm dataset: a freshly restarted
replica does not start cold if other replicas have already populated Redis. The
tradeoff is that each node's L1 can drift from L2 when another node writes a new
value. Topics solve that problem, and their relationship to layers is explained
in the next section.

It is worth noting that these disconnected-scenario options
(`LocalMaxExpirationDisconnected`, `UseLocalOnlyWhenDisconnected`,
`ClearLocalOnReconnect`) require the connection monitor to be active;
`LocalMaxExpiration` caps every L1 entry and does not. It is on by default (`CacheOptions.ConnectionMonitorEnabled`),
and `InMemoryRedisCacheOptions.ConnectionMonitorEnabled` overrides it per provider. Without the monitor the cache
cannot distinguish "connected" from "disconnected" and the disconnected behavior
never triggers.

See also: [how-to/resilience.md](how-to/resilience.md), [reference/settings.md#cachinginmemoryredis-inmemoryrediscacheoptions](reference/settings.md#cachinginmemoryredis-inmemoryrediscacheoptions).

---

## Topics & cross-node sync

A *topic* is a pub/sub channel over which events flow between nodes. The most
visible use of topics in this library is cache invalidation: when node A writes
or removes a value, it publishes an invalidation event on the topic; every other
node listening on that topic removes the corresponding key from its L1. This is
how the `InMemoryRedis` provider keeps per-process snapshots consistent across a
deployment without requiring every process to call Redis on every read.

Without topics, a two-tier design would create a correctness hazard: a write on
one node would update L2 but leave every other node's L1 holding the old value
until it naturally expired. If `LocalMaxExpiration` were set to ten minutes,
every node except the writing one would serve stale data for up to ten minutes.
Topics collapse that window to a few Redis round trips when the doorbell rings; a missed ring
waits for the next poll, `NotifiedPollInterval` (1 s for `RedisStreams` by default), or up to
`IdlePollInterval` (5 s by default) on a stream that had been idle.

The library ships two topic transports, named in `KnownTopicNames`.

`RedisStreams` (`"RedisStreams"`) is the default. It uses Redis Streams — XADD
for publishing and XREADGROUP for consuming — with a consumer group per process.
Delivery is at-least-once and durable: events are retained in the stream and can
be replayed if a consumer falls behind or restarts. The consumer polls the stream
at `PollInterval` (default 250 ms; `NotifiedPollInterval` while the doorbell is live, 1 s unless `PollInterval` is set, growing to `IdlePollInterval` while the stream stays idle), and by default (`NotifyEnabled`) the
publisher also rings a Pub/Sub notify channel that acts as a doorbell: a cheap
PUBLISH message wakes the poll loop immediately, so delivery takes a few Redis
round trips in the common case while stream durability is preserved for lagging
or restarted consumers. Without the doorbell, worst-case invalidation latency is
one polling interval. You get the low latency of Pub/Sub and the reliability of
Streams.

`RedisPubSub` (`"RedisPubSub"`) uses Redis Pub/Sub directly. It is simpler and
has lower steady-state overhead, but delivery is fire-and-forget: messages
published while a subscriber is disconnected or lagging are lost. It is a
reasonable choice for caches where occasional stale L1 entries are acceptable
and you want to minimize Redis CPU.

`ITopicFactory` resolves a `TopicKey` to a topic implementation. Topics are
typed by event payload, making them usable for any event structure, not just
cache invalidation. The multilayer cache uses one topic per provider for L1
invalidation events; the factory lets different providers or custom components
share or isolate their topic channels. `DefaultTopic` on `CacheOptions` sets the
transport name (`"RedisStreams"` by default) applied when no topic is specified
for a particular cache.

Cross-node sync is not free. Every cache write fans out an invalidation event to
every node listening on the topic. In a large cluster with a high write rate,
topic traffic can become non-trivial. The per-topic options — polling interval,
consumer capacity, stream trimming — give you control over that fan-out at the
topic level without touching the cache itself. Topics can also be used
independently of the multilayer cache if you need a lightweight event bus for
other coordination purposes within a service.

See also: [how-to/broadcast.md](how-to/broadcast.md), [reference/settings.md#cachingbroadcastredisstreams-redisstreamstopicoptions](reference/settings.md#cachingbroadcastredisstreams-redisstreamstopicoptions).

---

## Locks

`MultilayerCache.GetOrAddAsync` can deduplicate concurrent generator calls using
two cooperating lock abstractions.

The in-process single-flight is a table of runs keyed on the cache key
(`LocalSingleFlightEnabled`, on by default for the `InMemoryRedis` and `InMemory` providers).
When N concurrent callers on the same node all miss the cache for the same key, the
first takes the key's run and runs the generator; the rest join the run and receive
the result it produced. Nobody waits on a lock, so there is no timeout to tune; a
caller stops waiting only through its cancellation token.

`IDistributedLock` extends single-flight across nodes using Redis `SET NX`. The
default implementation is `RedisDistributedLock`. When a node acquires the
distributed lock, every other node that loses the acquire will wait with
exponential backoff — initial interval 50 ms (`CacheOptions.DistributedLockPollInterval`),
capped at 500 ms (`DistributedLockMaxPollInterval`), with ±20% jitter at each
step to de-synchronize competing waiters — and then re-check the cache rather
than running their own generator. This prevents the same costly work from
happening on every replica simultaneously after a cluster-wide cache miss. The
distributed lock is off by default (`DistributedLockEnabled` is null / false on
the options); `AddInMemoryRedis()` registers the implementation automatically,
so the typical opt-in is just setting `DistributedLockEnabled: true` on the
provider options or in a `CachePolicy.Lock` block. `AddMemory()` does **not**
register `RedisDistributedLock` (the in-memory provider passes
`NullDistributedLock` to `MultilayerCache`), so memory-only deployments and any
custom wiring that skips `AddInMemoryRedis()` should add
`.AddRedisDistributedLock()` explicitly on the builder.

`ICache.TryAddAsync` sits alongside these but answers a different question. The
locks exist to reduce redundant work — the degradation above is deliberate, and
neither lock guarantees exactly-once generator execution. `TryAddAsync` instead
returns a decision the caller can branch on: it writes the key only if it is
absent (Redis `SET … NX`) and returns `true` only to the caller that created it,
so it is the right primitive for at-most-once semantics keyed by something (a
dedup marker, an idempotency key, electing which node runs a job). It is not a
lock: the claim expires on its own TTL, carries no ownership token, and any later
`SetAsync`/`RemoveAsync` on the key ignores it. When you need a fencing token and
an explicit release, use `IDistributedLock`; when you need an atomic, expiring
"first one here wins" marker, use `TryAddAsync`. See
[the interfaces reference](reference/interfaces.md#icache) for the per-provider
behavior, including why it fails closed when the L2 is disconnected.

When the distributed lock is enabled, `GetOrAddAsync` takes the key's run first
(cheap, in-process) and the caller that runs the generator then attempts the
distributed lock, reading both tiers again once it holds it; callers that join the
run never touch Redis. A failure to acquire the
distributed lock (because it is contended or Redis is unavailable) degrades
gracefully: the call falls back to per-node single-flight only. Callers are
never stalled indefinitely by lock failures. The degradation is intentional:
the goal of the distributed lock is to reduce redundant work, not to guarantee
exactly-once generator execution.

`NullDistributedLock` is the default no-op shim when the distributed lock is not
registered. Single-node deployments and local-development configurations are
perfectly fine with it: single-flight still coalesces concurrent callers within
the same process. For multi-node deployments, wiring `RedisDistributedLock` is
advisable when the generator is expensive and simultaneous cluster-wide cold
misses would be problematic.

Per-cache-instance tuning is available via the `Lock` member on `CachePolicy`
(of type `LockProfile?`). `LockProfile` mirrors the lock fields on the cache-wide
options (`LocalSingleFlightEnabled`, `DistributedLockEnabled`, `LocalSingleFlightTimeout`,
`DistributedLockTimeout`, `DistributedLockExpiry`, `DistributedLockSkipReread`) and is merged field-by-field
against the default policy, so a named policy can override one field while
inheriting the rest. This is one of the two places in `CachePolicy` where
field-level merging applies; `RehydrateOptions`, by contrast, is replaced
wholesale when a named policy sets it (see the Policies section below).

See also: [how-to/resilience.md#stampede-protection](how-to/resilience.md#stampede-protection), [recipes/avoid-raw-iredisconnector.md](recipes/avoid-raw-iredisconnector.md).

---

## Policies

`CachePolicy` is the per-cache-instance configuration record. Every
`ICache<T>` / `IHashCache<T>` binds a policy by name at construction; the
default name is `typeof(T).FullName`. The policy drives TTLs, factory timeout,
jitter, rehydration, and lock settings for that specific cache. Policies are
declared in configuration under `Caching.Policies` and bound by the DI
container at startup, so you can add or change a policy without recompiling.

The resolution chain for any `null` field is: named policy (`CacheOptions.Policies[name]`,
pre-merged with `CacheOptions.DefaultCachePolicy` at factory construction)
→ the cache instance's effective default (provider options merged with
`CacheOptions.DefaultCachePolicy`; for lock fields, MultilayerCache also applies hardcoded
fallbacks like `5s` distributed-lock expiry and `500ms` timeouts). A field set to `null`
always means "inherit from the next level down." To explicitly disable a feature, set the
relevant boolean to `false`, not `null`.
The distinction matters: if `DefaultCachePolicy` enables rehydration and a named
policy sets `RehydrateEnabled = null`, rehydration remains on because `null`
inherits. Setting `RehydrateEnabled = false` turns it off for that cache only.

TTLs are layered across policy and per-call arguments. `LocalExpiration` is a
per-policy L1 cap analogous to `LocalMaxExpiration` on the provider options but
applied narrowly to one cache instance. `LocalExpirationDisconnected` does the
same for the disconnected scenario. A copy kept from an L2 read lives for the
entry's remaining L2 life, capped by `LocalExpirationOnRead` when set and by
`LocalExpiration` otherwise, so a policy can keep written copies briefly and read
copies for as long as L2 does. While L2 is disconnected a read copy takes the
smaller of `LocalExpirationDisconnected` and that read cap, which falls back to
`LocalMaxExpiration` when neither read nor write cap is set, so a long disconnected
cap never keeps a read copy longer than a connected one. `LocalJitterMaxDuration` adds a random offset from
`[0, LocalJitterMaxDuration)` to the L1 cap each time a copy is kept while L2 is
connected. `DistributedExpiration` is the L2 lifetime
used when the caller of `GetOrAddAsync` or `SetAsync` does not supply an explicit
`expiration:` argument. A caller-supplied expiration always wins over the policy
value; use per-call overrides for one-off needs without declaring a dedicated
policy.

`FactoryTimeout` is the maximum time the generator is allowed to run when called
from `GetOrAddAsync`. If the generator exceeds this duration, the call is
cancelled and an exception propagates to the caller. When `FactoryTimeout` is
null the generator runs without a deadline. Setting an explicit timeout is
advisable for generators that call external services, so that a slow upstream
cannot hold a cache lock indefinitely.

`JitterMaxDuration` adds a random offset drawn from `[0, JitterMaxDuration)` to
the resolved L2 expiration at write time. This spreads cluster-wide expirations
after a bulk warm-up — for example, after a deploy where every node fetches and
caches the same data simultaneously. Without jitter, every entry written during
warm-up has the same absolute expiry and all of them fall off Redis at once,
producing a coordinated miss storm. Jitter applies only when the caller does not
supply an explicit expiration. Setting `JitterMaxDuration` to a value smaller
than `DistributedExpiration` gives a modest spread while keeping TTLs
predictable; a value larger than the base lifetime produces highly skewed TTLs
and should be avoided.

Rehydration is the headline policy capability. When
`RehydrateEnabled` is `true` and `Rehydrate` carries a `RehydrateOptions`
object, the cache performs proactive background refresh of entries before they
expire. The `Threshold` fraction (default `0.75`) defines the soft-TTL trigger:
once an entry has lived through 75% of its lifetime, the next read schedules a
background generator run. Foreground callers continue to receive the current
(still valid) value while the refresh happens off the hot path — there is no
blocking wait. If the background refresh fails, an exponential backoff governed
by `BaseCooldown` (default 5 s) and `MaxCooldown` (default 5 min) prevents
repeated failed refreshes from stampeding the upstream. Cooldown enforcement
uses the distributed lock's TTL so that backoff is consistent across nodes
without any additional shared state.

A node that wins the per-key lock first reads the key from the shared tier, once per
rehydration; that read counts in the Redis read metrics. The built-in Redis caches take
the value and its remaining lifetime from that read as one snapshot, in a single
read-only script on the primary (a transaction before Redis 7, with scripts off, and for a hash cache), so a write that lands meanwhile can never pair an old value
with the new lifetime. An inner cache that does not offer such a read, a custom `ICache` or
`IHashCache`, never adopts: its rehydrations run the generator as before. If the shared copy is not yet
past the threshold (more than `1 - Threshold` of the lifetime left), because another node
already refreshed it, the node keeps it locally and does not run the generator, and
telemetry records `uipath.caching.rehydrate.adopted` instead of `uipath.caching.rehydrate.succeeded`. A
missing copy, a copy without a deadline, an aged copy, a read that fails or outlasts its
own budget (a quarter of the rehydrate timeout, at most 2 s, added on top of the timeout),
a copy that could not be kept locally because the key changed meanwhile, or a disconnected
cache runs the generator as before. A batch generates only the keys whose shared copy is not fresh;
its `succeeded` event then carries an `adopted` tag with the number of keys adopted, and a
generator failure there counts only against the keys that were generated.
The remaining lifetime is converted with the node's clock when it is read, so clock skew
between node and server does not shift the margin.

`RehydrateOptions` is replaced wholesale when a named policy declares it —
there is no per-field merge. If your named policy needs to change only the
`Threshold` while keeping the cooldown defaults, it must redeclare all
`RehydrateOptions` fields explicitly.

When a service wants to tune just the lock behavior for a specific cache without
changing TTLs or rehydration, it adds a named policy with only the `Lock` field
populated. `LockProfile` fields are merged individually against the default
policy, so specifying `DistributedLockEnabled = true` in a named policy overrides
only that field while the timeouts come from the default policy or the
provider options.

A useful mental model for the entire policy system is that it works like CSS
specificity: the most specific setting (per-call argument) wins, then the named
policy, then the cache instance's effective default. The effective default is itself
a per-field merge — provider-specific options (`IMultilayerCacheOptions.LocalMaxExpiration`,
`DefaultExpiration`, lock fields) win field-by-field over `CacheOptions.DefaultCachePolicy`,
which fills any field the provider didn't set; for lock fields MultilayerCache additionally
supplies hardcoded fallbacks so every cache instance has a fully resolved lock by the time it
starts serving requests. Most services need no policy configuration at all when the
provider defaults are acceptable. Named policies become valuable when different
caches serving different data categories have meaningfully different freshness
requirements or cost profiles.

### Removing and setting many keys

`RemoveManyAsync` and `SetManyAsync` (cache and hash cache) write many keys that need not share a slot: one command per key, the commands
of a chunk in flight together, then the chunk's events together. They return the keys that failed (empty means done), so a caller retries
just those. The input is read in chunks of `BatchChunkSize`, at most `BatchConcurrentChunks` at a time, so a million keys need memory for a
chunk, not for the input; keep a chunk small enough to finish inside the request timeout. They are always awaited and wait for the
pending background writes of their keys. A removal is announced even when its delete failed, as `RemoveAsync` does; a set whose write
failed is not. Cancelling stops before the next chunk and throws, with the finished chunks left done. A key repeated in one call has no
order guarantee between chunks.

Above `BatchTopicInvalidationThreshold` keys (an input of known size), one `TopicInvalidated` event replaces the per-key events and every
node drops its whole local tier of the topic; if it cannot be published every key is returned. Nodes on an older version ignore it, so
enable it only when all nodes run this version. `RemoveAsync(CacheKey[])` and the batch `SetAsync` keep their all-or-nothing, single-slot
behaviour.

### Background distributed writes

`BackgroundDistributedWrite` (default off) makes single-key `SetAsync` and the write that
follows a `GetOrAddAsync` miss, on the cache and on the hash cache, return once the value is
in the local tier; the distributed write, and for a set the event after it, run detached. Batch writes,
`RemoveAsync`, refresh and metadata writes stay awaited, and so does a fill under the
distributed lock. The `IDistributedCache` adapter always writes in the foreground, whatever
its policy says, because its payload may be memory the caller reclaims on return.

- A set always writes the distributed tier first and publishes its event second, with or without the flag, so
  a node the event wakes reads the new value. A set returns `false` when either step fails.
- The value is in the local tier for `LocalMaxExpirationDisconnected` until the distributed write succeeds, then
  for the normal lifetime, unless a newer write, a removal or an invalidation replaced it.
  When the distributed write fails the value stays local for that cap and no event is sent.
- Writes to one key reach the distributed tier in the order they were issued: an awaited write or removal of
  the key waits for the background writes still running, and a background write waits for
  every write of the key issued before it, awaited ones and those that found no free place
  included. Awaited writes of one key still run side by side.
- At most `MaxBackgroundWrites` run at once; one past that is written in the foreground.
  Disposing the cache waits up to `BackgroundWriteDrainTimeout` for the rest, or for all of
  them with `Timeout.InfiniteTimeSpan`. Those it then cancels never reach the distributed tier; they are counted
  under the `drain_cancelled` stage.
- The value must not be mutated after the call, as for any write: the local tier holds it, and a write
  queued behind an earlier one for the key serializes it later.
- Other nodes can read the previous value until the write lands, about one round trip.
- A local miss that reads the distributed tier while a write or removal of the key is issued keeps nothing
  locally, so the older value it found cannot replace the newer one; the next read keeps it.
  Keys are grouped into 8192 stripes for this, so a write can also skip the local copy of a
  key sharing its stripe. A peer's write, removal or metadata change heard during the read, or lost events, keep nothing either,
  whether or not this node held the key. About (peer events per second x read latency) / 8192 of the fills are refused this
  way, each costing one more read later; a loss on the topic of one entry type refuses the fills in flight of every type. A
  subscription gap refuses every fill in flight even for a cache that keeps its entries over gaps (`ClearLocalOnReconnect: false`):
  that is safe, and costs only refills. Only
  topics built on the library's own Redis providers hear these events before the keys' tokens; a custom `ITopic` gets no such
  guarantee, and a fill that commits while its event is delivered may then keep the older value. Each refused fill is counted in the
  `uipath.caching.background_write.fill_refused` metric, tagged `reason`: `changed` when the stripe's change counter moved since the read began (a peer's event, a local apply, a write's end or a touch),
  `in_flight` when this node's write to the key or its stripe was still running, `untracked` when the read began before counting started, and `superseded` for a miss fill whose own key was written or removed while its generator ran (see [Miss fills](#miss-fills)). A queued background write of a key that a newer write of the key replaces is counted in the `uipath.caching.background_write.coalesced` metric.

### Refresh on a peer's write

When a peer writes a key this node holds in its local tier and has read within the policy's `LocalExpiration` (the cache's
`LocalMaxExpiration` when the policy sets none, 60 seconds when neither is set), the node keeps serving its copy and refreshes it from
the distributed tier in the background (a master read). An entry no local read has hit in that time, or none since it was stored, is
idle: it is dropped on the peer's write as before refreshing existed, with no master read, and counted as dropped with reason `idle`.
Reads are timed to the second. Entries built by a custom `ICacheEntryFactory` carry no read time and are always refreshed. After a peer writes a key, this node serves its old copy until the refresh lands, typically one inner-tier round
trip. The one bound on that staleness is about 4 x the cache `Timeout`: a queue wait and a read, each at most `Timeout`, and the same
again for the one re-read a second peer write or a declined keep causes. A policy's `RefreshLocalRetryWindow` (default 100 ms) lets a refresh that
could not settle be read again for that long after the first write the copy misses, so the bound is the larger of that and the window plus 2 x `Timeout`. With `Timeout.InfiniteTimeSpan` neither the queue wait nor the
read is bounded; zero and other negative values are rejected at startup. A refreshed copy keeps the last read time of the copy it replaces, so a key peers write twice between two local reads stays refreshed while it is read within that time. Every local store counts as a read when it happens; a copy kept by a refresh keeps the read time of the copy it replaced, so an entry nobody reads is dropped on a peer's write once its local expiration has passed since it was stored or last read.
A peer batch of a plain cache is refreshed with one read per entry type and policy instance, one command per cluster slot. Policies are
told apart by reference, so a policy object built for each call reads its keys one by one; share the policy object to batch them. A hash
cache that could not apply a peer update reads the whole hash, each key separately. A local write always wins over a refresh.

Still dropped at once: removals, a topic-wide invalidation (a batch above `BatchTopicInvalidationThreshold`), subscription gaps, losses
and errors, any event while the distributed tier is disconnected, policies that opted out, and keys past the refresh queue cap.

A refresh that cannot keep what it read drops the copy instead. A read that failed and a key gone from the distributed tier drop at once.
A key that waited longer than `Timeout` for its read, a read that timed out, a key a peer wrote again after one re-read, and a refreshed
value the local tier declined after one re-read because a key sharing its stripe changed are read again while the policy's
`RefreshLocalRetryWindow` (default 100 ms) has not passed since the first write the copy misses, and drop after it; a value declined
because a write of the key, or of a key sharing its stripe, is still in flight drops after the one re-read.

Outcomes are reported as metrics per drained batch, tagged with the cache name: `uipath.caching.peer_refresh.started` (keys read),
`.kept`, `.discarded` (a newer local write won) and `.dropped` (tagged `reason`: `idle`, `expired`, `timed_out`, `failed`,
`not_found`, `still_dirty`, `declined`, `overflow`, `not_kept`: a reread the cache may not keep, such as an entry without its
bounds from an inner cache the library does not know, which drops the held copy), plus `.read_ms` per read. A drop with reason `timed_out` or `failed` also
raises a `uipath.caching.peer_refresh.dropped` event.

Opt out per policy (`RefreshLocalOnPeerWrite: false`) for read-after-peer-write data such as revocations.

See also: [how-to/resilience.md#named-policies](how-to/resilience.md#named-policies), [reference/settings.md#policiesname-cachepolicy](reference/settings.md#policiesname-cachepolicy).

### Quiet fills

`TryFillAsync` and `SetIfChangedAsync` ([how-to/quiet-fills.md](how-to/quiet-fills.md)) write the distributed tier without an event, as the fill after a `GetOrAddAsync` miss does. Peers are not told, so what a peer already holds for the key stays until its own local lifetime ends. A key a fill finds absent can only be in a peer's local tier if the distributed tier lost it early; that copy lasts at most the smaller of the entry's TTL and `LocalMaxExpiration`, the same window a `GetOrAddAsync` fill leaves.

`SetIfChangedAsync` announces only a replacement, exactly as `SetAsync` does, so peers refresh or drop their copy of a value that really changed. A filled key and an equal value cost nothing.

These calls keep the value they read or wrote in the local tier under the rule a read hit follows: a mark is taken before the call to the distributed tier, and the value is installed only if no local write, removal or peer event for the key (or a key sharing its stripe) advanced it meanwhile. A refused keep does not change the outcome; a refused replacement also evicts the local copy it would have replaced, and is still announced. A local-only cache holds the key's local turn across the check and the write, so two concurrent fills of one key get one `Added`.

### Miss fills

The write after a `GetOrAddAsync` miss, in the foreground and under `BackgroundDistributedWrite`, a late fail-safe store, each key of a batch and a hash cache's whole-hash fill write only if the key is absent, and send no event. With scripts off (`ReadScriptsEnabled` set to `false`) that is `SET NX`, one command on a win, and an atomic read of the value and its TTL after a loss; with them on (the default), one script does both. A call that loses returns the value found and keeps it locally, and the value its generator made is discarded, so nodes that miss together converge on the first write. A replayed or timed-out write cannot overwrite a newer one. A cached null counts as a value. A stored value no serializer reads is replaced, as a plain write replaced it. With scripts on (the default) each key of a batch is one script; with them off a batch is written in one pipelined call per cluster slot (one flush for the keys of a slot). Each key is decided on its own, so one key losing does not change the others.

A fill also watches its own key from before its generator runs until the value is kept locally. A local `SetAsync`, `RemoveAsync`, `TryAddAsync` or batch write of the key, a peer's event for it, a topic invalidation or a gap in the subscription marks the fill superseded: its value is returned to the caller and is neither written nor kept, and a later read generates again. The flag is per key, so unlike the stripe counter that guards a read fill it is not tripped by a key that shares the stripe. It is checked before the write is queued, again under the key's turn just before the command, and again before the keep; a fill whose key changed sends no command at all, so it does not even write an absent key, and a key a removal has just deleted stays deleted. A change that lands after the last check before the command still wins no more than the command allows, since a peer's own write follows or precedes it in the store. The fill's own write, and the fill of another call, are not changes. A fill that finds the key deleted by another client or evicted, or removed after the check, still writes.

Hash caches write the whole hash only if the key is absent (a transaction on `EXISTS`, which adds a `WATCH` round trip to a win, or `RENAMENX` of the staging key for a hash too large for one transaction), and watch their key like any fill; a hash with no fields, or one whose expiration has passed, still deletes the key; a hash a peer wrote meanwhile is read whole, kept and returned, and `HashReplace` on `GetOrAddAsync` therefore means fill only if absent. A stored hash with a field no serializer reads is replaced.

A rehydration whose adoption read came from the library's Redis cache stores its generated value with a compare-and-set against the bytes that read saw, or `SET NX` when it saw nothing, and `SET NX` once more when the key is gone when the compare loses; when it loses, the write that landed is kept locally instead, and nothing is announced. This applies to single-key rehydration of the plain cache.
---

## Value serializers and the format header

Values are JSON unless a policy says otherwise; a call with no policy takes the default policy's choice. A
policy that sets `Serializer.Write` to a registered serializer writes its values in that serializer's format, behind a one-byte *format id*; JSON has no header,
and no JSON text starts with a byte a header can be. The reader looks at the first byte: a format id picks
the serializer registered for it, anything else is JSON. Unless the policy limits what it reads, it does this
whatever the reading policy writes, so a key written as JSON, then MessagePack, then JSON again reads correctly each
time. A policy that sets `Serializer.Read` reads only the formats it lists, plus the one it writes: any other
registered format, and JSON when it is not listed, is a miss (counted in `uipath.caching.serializer.unreadable`, tagged with the
format id, or `headerless` for bytes with no header) and the key is left as it is. Hash fields and a hash's
`_metadata_` field follow the same rule; `_version_` stays a plain number and is never inspected.

The reader looks only where it can tell a header from caller bytes, and only when a serializer is registered.
It does so when the cache's serializer is the default `SystemJsonByteSerializerProxy` itself, or when the
call's effective policy writes a serializer other than JSON: its own `Serializer.Write`, else the default
policy's, compared without regard to case. `Write = "json"` does not open it, and neither does what
`Serializer.Read` lists. A subclass, a custom `ISerializerProxy<byte[]>` and `RawByteSerializerProxy` (which
`AddDistributedCache` uses) keep their bytes as they are otherwise, so a stored `byte[]` that starts with
`0x02` reads back unchanged, also under a policy that writes JSON or lists other formats to read.

A hash write that names a serializer leaves out `_metadata_` when the metadata is empty and nulls are not
cached; the entry then reads with no metadata rather than an empty dictionary, and a `HashReplace` write also
deletes the field an earlier write left, in the same transaction as the fields (a replacement too large for one command is
written in chunks and deletes it right after). The JSON default keeps writing it. Events stay JSON for every policy, and a peer that applies another node's field update decodes the field
bytes by their header like any other read, with the gate its own policy for that key sets. Where serializers are registered and
the key's policy is not known to the peer, it does not apply the update and reads the hash instead.

### Entry frames

On a Redis provider with `EntryMetadataEnabled`, a value is stored in an *entry frame* when its policy has `FailSafeDistributedEnabled` or when it carries conditional refresh validators (see [Conditional refresh](how-to/choosing-a-get-or-add-overload.md#conditional-refresh-with-getoraddasync)). With `FrameClock = Client` and an open frame write gate, every value without a stale window is framed too, with the key's deadline (see below). The frame is the first byte `0x0E`, a version byte, a flags byte, then the logical expiration and the stale window, the modification time and the ETag, each only when present, then the value's own bytes, with their format header if the serializer writes one. With a window, the key's TTL is the lifetime plus the window, so the frame says where the value's own life ends inside the key's. A value with no expiration is stored without a window, and so is one whose serialized bytes start with `0x0E` or `0x0F`, with one warning. A frame without a window holds only validators, on a key whose TTL is the value's lifetime, or on a key with no TTL for a value with no expiration. A frame holds an ETag of up to 1024 UTF-8 bytes. A longer one is left out with one warning, and a value with no other validator and no window is stored as its plain bytes.

Reading a frame needs no option: every node from 3.2.0 unwraps it, on the header sniff path and on the plain path, so a node with the option off does not return frame bytes as a value. The option turns on writing, and the refresh script (see [the refresh](how-to/resilience.md#fail-safe-from-the-redis-copy)). A custom serializer without a format header whose output can pass the whole frame grammar, `0E 01` and a flags byte from 1 to 7, or 16, 18, 20 or 22 for a frame with a deadline, is misread as a frame, as one whose output looks like a tombstone is today. JSON text and every value with a format header never pass.

A value read judges a frame with a window by the key's TTL, which it reads with the value (`FrameClock = Server`, the default): the frame ends at the earlier of its own expiration and the key's deadline less its window. With `RedisCacheOptions.FrameClock = Client` the read is one `GET` with no `PTTL` and the frame ends at its own expiration on the reading node's UTC clock. That expiration was written by the writing node's clock, so clock skew moves the end. A reader whose clock is behind the writer's by some skew serves a value that long past its expiration, never past the key's own TTL, which ends at most the stale window later. A reader whose clock is ahead misses that long early, which costs a refill and serves nothing wrong. A cut TTL, such as an admin `EXPIRE` or `PEXPIRE` on the key, or an eviction, is not seen until the key is gone, and a `GET` answered just before the key ends can arrive after it, so a read can serve a frame for up to one round trip plus the clock skew after its key has expired, never past the frame's own expiration. A windowed frame whose expiration is the Never sentinel is a miss, as it is under `Server` on a key without a TTL. A windowed frame with a finite expiration on a key whose TTL was removed (`PERSIST`) is served until its own expiration, where `Server` misses it. A `Client` read goes to the primary only, as a `Server` read does: while the primary is unreachable or failing over the read fails, and it never reads a replica, which could still hold a frame the primary has removed or replaced. With `ReadFrom = Replica` the option is ignored, with one warning at startup, and the read keeps the server's clock, so a lagging replica cannot return an old frame. A get-or-add and a get-or-add result call of one key share one run under either clock, and a call that joins a run takes the verdict of the run's read, so a joined call can be judged by the other clock. `ContainsAsync`, the TTL commands and batch value reads keep the server's clock either way, and so does a single-key `GetAsync` under `FailSafeAllowStaleReads`, which reads the entry. With `EntryMetadataEnabled` and an open frame write gate, `Client` also stores the key's deadline in each value without a window. An entry read and the Redis read of a layered cache (`InMemoryRedis`) then trust that deadline with one `GET` while it is ahead on the reading node's clock. Once it has passed, one `PTTL` asks the server, a second round trip after the `GET`. A value without the deadline, written before the frame write gate opened or by a node on the server clock, costs that second round trip on every entry read until it is written again. That cost stays for a value that is never written again: one with no TTL, a key that a key move copied, or one that nodes on the server clock keep writing. Reads that return the expiration (`GetCacheEntryAsync`, `GetCacheEntriesAsync`, `GetOrAddResultAsync`) are entry reads. A reader behind the writer keeps its local copy up to the skew longer, never past its own read cap. An entry read under a policy with a stale window keeps the anchored read. Turn it on only where node clocks are held to a small skew, for example by NTP or chrony. For a frame with a window, that skew should be well below the stale window.

Frames are written only while the *frame write gate* is open. It follows the same rule as every other format: it opens only while every node the transport shows can read frames. Each node with the option on advertises `frame1`, and the slot opens after every node advertises it and `UpgradeHold` has passed. A node that advertises nothing but that the transport shows, such as a 3.1.x node, keeps frames back, and nothing overrides that. `AssumeAllNodesCanRead` covers only what the transport cannot show: an incomplete view, subscribers that cannot be counted, or broadcast off. `Force` writes frames at once. Both are your word that every node reads them. A 3.1.x node reads no frame: with the default JSON serializer it misses, and with `RawByteSerializerProxy` on a byte type or a custom serializer it can return the frame's bytes as the value. The rollout and rollback order is in [Fail-safe from the Redis copy](how-to/resilience.md#rollout). The inventory counts a frame as `frame`, and as `frame_windowed` when it has a window (see [telling when the old format is gone](#telling-when-the-old-format-is-gone)).

### Rolling a serializer out

With `FormatNegotiation:Mode` at `Force`, reading comes first, writing second. Every node from 3.2.0 reads every registered format, unless a policy limits it with `Serializer.Read`; nothing writes a
new one until a policy sets `Serializer`, so set it only after every node runs 3.2.0 or later with the
serializer registered. With the default `Auto`, a node that sees an older node keeps writing JSON by itself; see
[choosing when a format is written](#choosing-when-a-format-is-written).

A node that cannot read a format treats the value as a miss, and what happens to the key depends on why:

- A node before 3.2.0, or a 3.2.0 node with no serializer registered, hits a `JsonException` (logged at
  Warning) and keeps the key; the generator rewrites it as JSON. In a batch read one `JsonException` misses
  every key of the batch, and a hash misses whole, its `_metadata_` included.
- A 3.2.0 node with a serializer registered, reading an id none of its serializers owns, removes the key and
  counts it in `uipath.caching.serializer.unreadable`, but only if the key still holds the bytes it read. A newer value
  another node wrote in between, or a lagging replica's stale read, survives the removal. A hash with such a
  field misses whole and is left in place, still counted: removing it could drop what another node just
  wrote, and removing the one field would leave the rest looking like a complete hash.
- A value in a format the policy's `Serializer.Read` leaves out, JSON or a registered id, is a miss and is counted the same way, and the key stays,
  as does a hash with such a field: another policy or node reads it, and the next write replaces it. A `GetOrAdd` on a hash that found
  such a field writes with `KeyReplace` whatever it was asked, also through `InMemoryRedis`, since a write that only sets fields would leave the field to miss again. A `Read` without `json` needs every node on the shared keys in `Force`: a node in `Auto`
  writes JSON until every node reads the format, and a node whose list leaves it out reads that as a miss, which is why `Auto` refuses such a list. A `Force` node with one logs a warning.
- A registered serializer that throws on a value it owns is a logged miss, and the key stays, as for JSON that
  does not parse. The bytes may be good for another version of the type that other nodes still run during a
  rolling deploy, and a serializer disposed at shutdown says nothing about the data. This departs from the
  design spec, which removed such a value. An `OutOfMemoryException` from a registered serializer's payload is never treated as a failed read: it propagates from `Get`, `GetOrAdd` and the hash reads instead of becoming a miss that runs the generator. A value with no header (JSON) behaves as it does with no serializer registered, so an `OutOfMemoryException` there is a logged miss.

Events switch by themselves too. `AddMessagePackEvents(write: true)` writes binary events only while every live node is known to read
them, and JSON before and after, so no deploy order is needed; with `FormatNegotiation:Mode` at `Force` it writes binary at once, and then the
nodes must read both first. A node that cannot decode an event with a format id in front treats it as a topic loss and expires its local copies, and
a node before 3.2.0 skips a binary event silently, so keep the JSON decoder for good. See
[choosing when a format is written](#choosing-when-a-format-is-written) and [MessagePack events](how-to/extending.md#messagepack-events).

All of it shows up as factory load and churn during the deploy, never as a wrong value. Switching a policy back
to JSON is safe at any time: new writes are JSON and the older values still read.

### Choosing when a format is written

A policy's `Serializer.Write` names the format it *wants*. With `FormatNegotiation:Mode` at `Auto` (the default), a node writes it
only while every node that shares the transport (Streams or Pub/Sub) is known to read it, and writes JSON until then; this replaces the two-deploy
order for values, so a node that registers the serializer and sets `Write` can be deployed in one step. A policy that sets `Write = "json"`
is pinned to JSON, and `Mode = Force` writes exactly what each policy configures, as before. Binary events follow the same rule and are covered below.

How it works. An app with a serializer registered advertises what it reads, whether or not any policy of its own writes a non-JSON format and in either mode, so a node that only reads, or runs `Force`, never blocks the writers. In `Auto` it also reads the node list and decides, for every registered serializer, so a policy built at the call site that names one is held to the same decision as a registered policy. An app with no serializer registered and no binary event decoder does none of this: it advertises nothing, and so correctly counts as a node that cannot read. An app with only the decoder advertises the event formats it reads and decides events.

The advertisement says what the node's reads actually do. With the default JSON proxy a read looks for a format header whatever the policy writes. With a custom proxy, a subclass of the default or `RawByteSerializerProxy`, a read looks for one only under a policy that itself writes a non-JSON format; for every other policy (and the default policy, when it is not one) the node advertises that it reads JSON only, and no writer upgrades while such a node is on the node list. A policy on such a proxy never falls back to JSON either, since its bytes are not JSON and could read back as a header: it always writes the format it names, as in `Force`. A custom proxy that implements `IHeaderFreeSerializerProxy` promises that its bytes never start with a header byte (0x01 to 0x1F except tab, line feed and carriage return), and is treated as the default proxy is: its reads look for a header under every policy, the node advertises the formats it reads, a held write falls back to the proxy's bytes, and `MigrateOnRead` converts a value of it only when the proxy writes the value back byte for byte.

- Each node writes an advertisement (the formats it reads, and the read list of each policy that sets one) to a hash in Redis every
  15 seconds, stamped with the server's clock, so a node's own clock never matters. It advertises first when its hosted service starts, before it reads the
  node list; the service is registered with the caching, so an app hosted service that touches a cache earlier can subscribe first and be briefly unaccounted
  for. An advertisement counts for `LivenessWindow` plus two advertise intervals, so it outlives the consumer group of a node that crashed. A node that stops
  writes a departing advertisement (`left=1`) instead of deleting its own: its group is then a node that left, neither a reader nor an unaccounted one.
- Every node also reads that hash and the consumer groups of its Streams topics. A group has the node's source id as its name; one whose
  consumer read within `LivenessWindow` and that no fresh advertisement accounts for is a node that cannot say what it reads (a
  node before 3.2, for one), and it keeps every writer on JSON. A node that went quiet for longer than `LivenessWindow` no longer counts. Before Redis
  7.2 the server resets a consumer's idle time only when it delivers an entry, so on a stream with no traffic such a node counts as quiet
  while it still reads; it reads values written in the new format as misses until the next entry reaches it, which stops the writes.
  The router's cutover gate approves a switch that cannot be undone, so it does not take that risk: there a group that is idle past the window
  still counts while it has nothing left to read (see [Router](how-to/router.md#cutover)).
- The format is written once every advertisement lists it, no live node is unaccounted for, and that has held for `UpgradeHold` (an hour by default) since a node
  last joined or restarted (each process advertises its own id, so a restart under the same name is a join). A node that leaves never restarts the hold. A node that cannot read it stops the writes at once, and so does an unaccounted node over Streams; over Pub/Sub an unaccounted node takes two views to count. Redis being unreachable keeps the decision
  for `MaxViewAge` since the last good read, then writes JSON, and for two advertise intervals after it returns, so peers can advertise again; an advertisement that lacks the format is never excused. All of this runs on a timer; a read or a write sends no extra command, only a read of the cached decision and its age.

The hold trades speed for rollback safety. After a rollback to a build that cannot read the format, nodes miss on the values written in that
format and the generator rewrites them as JSON, never a wrong value. With the default hour, an app rolled back within the hour never wrote the
format at all. A shorter `UpgradeHold` switches sooner and widens that rollback window; zero switches as soon as the node list agrees.

An app that has `BroadcastEnabled` off, or that has neither a Streams nor a Pub/Sub topic, cannot see the others and writes JSON; set
`FormatNegotiation:AssumeAllNodesCanRead` to attest that every node that says nothing reads the desired formats. The attestation covers nodes that advertise nothing, and subscribers no advertisement accounts for, not a node whose advertisement lacks the format, and the hold still applies. Every node judges the others by its own `AdvertiseInterval` and `LivenessWindow`, so keep them alike across the fleet. Group
names that are not node ids (for example another app sharing the stream key) also count as live nodes, a safe false positive.
Telemetry is emitted only while this runs; see [telemetry](#telemetry-of-the-switch). The advertisement needs a host that runs hosted services: without one, nothing advertises and values stay JSON, and events stay JSON unless `Mode` is `Force`.

#### Events

Events use the same node list and the same rules, decided apart from values. Each advertisement also lists the event formats the node decodes (`er`): an app with an
event format registered (`AddMessagePackEvents` or `AddEventFormat`, either `write`) lists JSON and that format; a node with a serializer registered and no event format lists JSON; a node before this version
lists nothing, and so counts as one that cannot say what it reads. An app with an event format and no value serializer advertises and decides too, and lists JSON for values.

- `AddMessagePackEvents(write: true)` means binary events once every advertisement lists binary, no live node is unaccounted for, and `UpgradeHold` has passed. The first node that
  lists only JSON, or an unaccounted node, switches the events back to JSON at once. `write: false` always writes JSON and `Force` always writes binary.
- The decoder reads both formats always, so what was written before a fall back, or replayed from a stream backlog, still decodes. The formatter asks for the decision on every event
  and sends no command to Redis; it costs a read of the cached decision. An app that registers nothing is unchanged, and has no wrapper at all.
- An old node (3.0 or 3.1) cannot read binary events: it skips them without a trace and keeps what it has until its own `LocalMaxExpiration`. While it is live in the node list it blocks binary events,
  by the advertisement it does not write (on Streams, its consumer group; on Pub/Sub, its subscription). Its stale-L1 risk is therefore the join window, about one view interval from when it joins until the
  others see it; over Pub/Sub, a node that advertises nothing and takes a freed subscription slot, which stays hidden for up to the advertisement lifetime (`LivenessWindow` plus two advertise intervals) plus two views, about 180 s by default, while binary reaches it and it skips those events, so its local tier can serve a stale value for that window; and when a node judged dead (idle past `LivenessWindow`) returns on the same source id and replays what was written meanwhile. All are bounded by that old node's own `LocalMaxExpiration`: set a short one
  on old nodes, a few minutes, before enabling `write: true`. A node on this version never holds binary events back from itself; its local lifetimes are what you configured.

#### Pub/Sub

The Streams transport has a consumer group per node, which is how a node that advertises nothing is found. Pub/Sub has no membership, so over Pub/Sub the node list counts subscribers:

- Each node counts the subscribers of each channel it listens on with `PUBSUB NUMSUB`, on every server of the deployment, primaries and replicas, and sums them, because a subscriber is local to the server it
  connected to. Asking one server undercounts. A server this node knows about but is not connected to would hide its subscribers, so the whole view fails: it is not a partial sum, it resets the debounce
  and keeps the last decision until `MaxViewAge`, then JSON. The channel names it asks for carry the connection's `ChannelPrefix`, since the server only knows the prefixed ones.
- `NUMSUB` leaves pattern subscriptions out, so the same round trip also reads `PUBSUB NUMPAT`. Each node advertises the pattern subscriptions it holds (`psub`, none unless a channel strategy makes patterns),
  and more patterns on the servers than the advertisements claim is an unknown subscriber, under the same two-view rule as a surplus on a channel. `NUMPAT` counts the whole server and its unique patterns, not this app's
  channels: another app on the same Redis that subscribes to a pattern (a keyspace listener, say) keeps binary events on JSON, and so does a tool left running. There is no deficit rule for patterns. Set
  `AssumeAllNodesCanRead` to attest that none of them is a node that needs to read binary events.
- Each node advertises the subscriptions it holds (`sub`), once the server has confirmed them, and says so at once, not on the next interval. The order is deliberate: subscribe, then advertise. A claim made
  first would hide a subscriber that says nothing. A node that is stopping writes its departing advertisement (`left=1`) with the subscriptions it still holds, and its connection closes a little later, maybe views later:
  for as long as that advertisement lives, the count may include its subscription or not, either is clean, so a slow shutdown never takes the fleet to JSON. The node list sends one `PUBSUB NUMSUB` per server per view, for all
  the channels in it.
- More subscribers than advertisements account for is a node that cannot say what it reads, and keeps values and events on JSON. A surplus counts only when two views in a row show it, so a node that has subscribed and not
  yet advertised is absorbed. An upgrade needs two views in a row with no surplus and the same number of servers. An advertisement that lacks a format still stops the writes at once.
- Fewer subscribers than the advertisements claim is a count that does not add up too, and is unknown: JSON for values and events, after the same two views in a row. It is how a node that crashed shows,
  since its advertisement outlives its connection and a claim with no subscriber behind it would hide a node that says nothing. It is a departure, not a join, so it never restarts the hold: once the
  advertisement expires and the counts match again for two views, what was written before resumes at once. A node that joins meanwhile is a join, and waits for the hold, and so does a deficit that clears while the
  claim is still fresh: the count rose, so something subscribed, and it advertised nothing. A blip, one view of surplus, deficit or a change in the number of servers, pauses a hold in progress and does not restart it; a
  surplus confirmed in two views, or a node that lists no format, does; a deficit confirmed in two views never does, it holds the format back and keeps the hold it had earned. Each channel is judged on its own: a surplus on one channel and then on another is not two views of the same.
- When the server refuses `PUBSUB NUMSUB` (no permission, the command disabled or unknown), or a server that is up cannot answer, the count is unknown and the writes stay JSON, unless
  `AssumeAllNodesCanRead` is set. The node logs a Warning once, naming the fallback, and again when it can count. A failed or partial read keeps the last decision for `MaxViewAge`, as for the Streams node list, and the two
  views on either side of it are not consecutive.
- `PUBSUB NUMSUB` counts classic literal channels. A custom `IRedisChannelStrategy` that returns a pattern or a sharded channel cannot be counted, so the count is unknown for that node: JSON unless attested, logged
  once with the channel names.

Limits. A connection that half-closed keeps counting until Redis drops it, which only delays an upgrade. A node that crashed keeps the writes on JSON for as long as its advertisement lives (`LivenessWindow` plus
two advertise intervals) and for two views after it expires. A node that resubscribes after a reconnect is briefly short; two views absorb it. What remains hidden: an old node that subscribes to a channel in place of a
node that crashed, while that node's claim is still fresh, looks like the crashed node's subscription still held, and an old node that subscribes while a leaving node's advertisement is fresh looks like the leaving node still holding
its subscription. Either lasts at most the advertisement's lifetime (`LivenessWindow` plus two advertise intervals) plus two views, about 180 s by default; binary events reach that node, it skips them, and its local tier may serve a stale value until the window closes or its own `LocalMaxExpiration` passes.

An app with no Redis connection has no node list at all, and `write: true` writes JSON events unless `FormatNegotiation:AssumeAllNodesCanRead` attests that every node reads binary (the hold applies) or `Mode` is `Force`.

#### Telemetry of the switch

`uipath.caching.format.effective` is 1 while a format is written and 0 while it is not, tagged `kind` (`value` or `event`) and `format`, and `policy` for a value. `uipath.caching.format.fallback` counts transitions to JSON, tagged
`reason`, `kind` and `policy`; the reasons are `missing_format`, `unaccounted_group`, `unaccounted_subscriber`, `subscriber_deficit`, `transport_unknown`, `no_view` and `view_stale`. `uipath.caching.format.nodes` and `uipath.caching.format.view.age` are the live and
blocking nodes and the age of the view. Who blocks is kept off these metrics, whose tags are bounded: the node ids, or the Pub/Sub channels (or `(patterns)`) with a surplus or a deficit, are in a Warning log and on the separate `Caching.Stats.FormatBlockers`, each time the set
changes. Those are as many values as there are nodes, so a backend that turns a metric's tags into dimensions will see them as one each: alert on the metric's value, not on its tags. A fallback of an event has no `policy` tag.

### Migrating stored values to the new format

Switching what a node writes leaves the values already in Redis in their old format. They still read, so nothing has to move, but a key stays in the old format until something writes it again. `Serializer.MigrateOnRead` moves them as they are read: a policy that sets it rewrites each value it reads from Redis into its `Write` format, in the background. There are no operator phases. The write switch is decided by the node list ([choosing when a format is written](#choosing-when-a-format-is-written)), and migration follows it.

What it does:

- **Upward only.** A value is rewritten when the format the policy configures is one this node may write now, and the value is stored in another format the policy reads: JSON, or a registered format the write serializer does not own (MessagePack plain and compressed are one serializer's, so neither is rewritten into the other). It is never rewritten toward JSON. While the node list holds the format back, nothing is rewritten, and a policy that writes JSON rewrites nothing. With `Mode = Force` the configured format is always the one that may be written.
- **Only what a read found in Redis.** A value served from the local tier is never offered. A value outside the policy's `Read` list, or in an id nobody registered, is a miss as before and is never rewritten.
- **Off the caller's path.** The read returns the value it read and queues the rewrite. A key is offered at most once a minute (a hash field, at most once a minute each), at most 100 offers are taken a second, 1024 rewrites wait, and what waits weighs at most 32 MiB; past any of these the offer is dropped and counted, and a later read offers the key again (a hash read stops offering at the first refusal, so what is left waits for a later read). The 100 a second is per process, so a fleet of N nodes puts up to N times that on Redis. A value over 256 KiB is not offered, and one hash rewrite carries at most 1 MiB of the fields it takes (a field that came out lossy, and waits, does not use it up); the rest waits for a later read or a write. These limits are fixed. The rewrite reads its own copy of the value from the bytes it was given, so what the caller does with the object it was returned does not reach Redis, and it asks the node list again right before it writes: if a node that cannot read the format has joined meanwhile, nothing is written and the value is counted `held`.
- **Compare-and-set.** The rewrite replaces the bytes that were read only if the key still holds them, and keeps the TTL. A value written, deleted or rewritten by another node in between wins and is counted `changed`. A rewrite publishes no event, adds no stream entry and does not move `_version_`, since it changes no meaning: other nodes keep what they cached.
- **Only if it comes out the same.** The value is encoded in the new format and compared with what was read. JSON must come back as the same JSON document (member order, layout and the spelling of a number do not count); a value in another registered format must serialize to the same bytes. The rewrite is read back and compared once more, so a serializer that cannot carry the type is found out before anything is written. A value that would come out different, or that the target serializer throws for, is left as it is and counted `lossy` (the exception is also logged as a Warning, once an interval): a read into a type with fewer members than the stored value has (or more, with a default filled in), a number or an enum stored as a string, a member the serializer leaves out when it is null, a document that repeats a property name. It stays in its format until the next write, and is not looked at again for an hour. A value that equals `default(T)` (`0`, `false`, a default struct) and an empty value (the cached null) are never offered, and `_version_` is never rewritten, so such keys stay in the old format until written, and an inventory counts them as it finds them. JSON written by a custom or subclassed JSON proxy is not looked at at all, since its bytes are not known to be JSON.
- **Hashes, per field.** Each user field is decided on its own, and is offered on its own: fields in another readable format are rewritten together, fields already in the write format are left, a field that changed meanwhile is skipped alone, and a hash read one field at a time migrates one field at a time. A field named like a system one (`_word_`), left by an older version, is left. A hash with a field the call cannot read misses whole, and nothing in it is rewritten. `_metadata_` is not part of a rewrite: it keeps the format the hash was last written in, and the metrics and the inventory below ignore it. Peer fields exist only in events, which a rewrite never publishes.
- **Scripts.** A rewrite sends a script only where `ReadScriptsEnabled` is on (the default), and goes back to a transaction for good once the server refuses the script. That setting is named for reads but also decides this; rewrites have no switch of their own. Unlike a read, which needs Redis 7, the rewrite script runs on Redis 6 too, and it needs a user that may run `EVAL` and `EVALSHA` and write: `EVAL_RO` and `EVALSHA_RO` are not enough, and that refusal is what moves it to the transaction. The script is sent the bytes that were read with the new ones and compares them on the server. The transaction fetches the value to compare it, then sends the new one.
- **Shutdown.** What is queued is dropped, and a rewrite in flight is cancelled if it has not yet sent its command; one that has been sent completes, and a rewrite is a single compare-and-set, so nothing is left half-written. A failure caused by the shutdown is logged at Debug. Failures are otherwise logged once, then once every 30 seconds with how many followed.
- **One `Write` for the whole fleet.** Nodes configured with different `Write` formats and `MigrateOnRead` on rewrite each other's values back and forth: each reads the other's format as one to migrate. Compare-and-set and the once-a-minute offer per key bound it, but it is wasted load that never drains. Give every node the same `Write` before turning `MigrateOnRead` on.
- **Not everywhere.** The distributed-cache provider (`AddDistributedCache`) registers no serializer, so `MigrateOnRead` does nothing for it, and neither does it for an app with no serializer registered; no warning is logged.

#### Metrics and alerts

An app with a serializer registered counts every value it reads or writes, and what became of each rewrite:

| Metric | Tags | Counts |
|---|---|---|
| `uipath.caching.serializer.read` | `format`, `cache` (`Redis` for strings, `RedisHash` for hashes) | A value read from Redis (a field, for a hash) by the format it was stored in: `json`, or the name its serializer is registered under. |
| `uipath.caching.serializer.write` | `format`, `cache` | A value written (a field, for a hash), by format. `json` while the node list holds the format back. |
| `uipath.caching.serializer.rewrite` | `outcome`, `cache` | An offered value, by `done`, `changed` (the key moved on first), `lossy` (it would not come out the same, or the target serializer threw for it), `held` (the node list held the format back by the time it was to be written), `ratelimited`, `dropped` (a limit reached, or shutting down) or `failed`. A hash counts `done`, `changed`, `lossy` and `held` by field, and the others by field offered. `ratelimited` and `dropped` are reported once a second at most, as a count, not once per read. |

`uipath.caching.serializer.unreadable` and `uipath.caching.format.*` ([telemetry of the switch](#telemetry-of-the-switch)) keep their meaning. Alert on:

- `uipath.caching.serializer.rewrite` with `outcome` `failed` above zero for several minutes: Redis refused or timed out a rewrite, with a Warning in the log. Values keep reading, and nothing is lost.
- `uipath.caching.serializer.unreadable` rising after the switch: a node cannot read a format, as after a rollback or a deploy that lost the registration.
- `uipath.caching.format.effective` at 0 for the format you set, long after the node list should agree: no migration starts while it holds.

Watch, without alerting: `ratelimited` and `dropped` mean reads find values faster than they are rewritten, so the drain takes longer, which is harmless; `lossy` counts values that cannot migrate and stay in their format until written; `changed` is hot keys.

#### Telling when the old format is gone

Two readings, taken together:

- **What is stored.** `RedisCacheProvider.CountFormatsAsync` scans for the keys of a name pattern and counts strings and hashes by format. Get the provider from the container and ask with the names you call the caches with; it derives the keys from the same key strategy the caches use (`orders:*` is `{app}:s:orders:*` for strings and `{app}:h:orders:*` for hashes, cased as the caches case them), under the connector's prefix:

  ```csharp
  var redis = services.GetServices<ICacheProvider>().OfType<RedisCacheProvider>().Single();
  var counts = await redis.CountFormatsAsync("orders:*", cancellationToken);
  // { "json": 18234, "messagepack": 1203412 }   ("unknown" is CacheValueFormats.UnknownName)
  ```

  A headerless value counts as `json` (`CacheValueFormats.JsonName`), a registered id under its serializer's name, an entry frame as `frame` (and as `frame_windowed` too when it has a stale window), and anything else as `unknown`. A frame is counted as `frame` whatever format its value is in. On a cache with `FrameClock = Client` and `EntryMetadataEnabled`, every value written while the frame write gate is open sits in a frame, so the inventory does not show how far a migration has come there. `MigrateOnRead` and the sweep leave frames as they are, so such a value changes format only when it is written again. A value that never expires, or that `RefreshAsync` keeps alive, never migrates. A string counts once, except a frame with a stale window: `frame_windowed` overlaps `frame`, so that string counts under both, and the counts can add up to more than the keys. `CountFormatsAsync` and `CountFormatsByKeyAsync` return these two buckets too. A hash is counted once under each format any of its user fields is in, so a hash with fields in two formats appears under both, the counts can add up to more than the keys, and `json` at zero means no field is left in JSON (the question a drain asks); `_version_` and `_metadata_` are not looked at. A hash is sampled, not counted whole: its first 256 user fields in HSCAN order, a hundred to a page, so one of more than 256 fields can still hold JSON in a field the inventory did not reach. A pattern is a SCAN glob over the names, so `*` and `?` match as they do in Redis, and the glob characters of what the key strategy adds (the connector's key prefix, the application name, the separators) are escaped, so an application called `app[1]` is not read as `app1`. The scan runs on every primary, one after the other, with at most 32 commands in flight, and walks the whole keyspace of each twice (once for strings, once for hashes, 500 keys a page); run it off peak. The token is checked between pages. Other key types and empty values are not counted, and a key that moves between shards during a reshard can be counted twice. The obsolete shard-tag key strategy needs a pattern that carries its own `{tag}`.
- **What is still read.** `uipath.caching.serializer.read` with `format` `json` falls to zero as the values are rewritten or expire. It shows what the fleet depends on now, which a scan taken once does not.

The old format is drained when the inventory shows no `json` and `uipath.caching.serializer.read` shows none over a window as long as your longest `DistributedExpiration`. Values that are `lossy`, equal to `default(T)`, or over the size limit leave only by a write or by expiry; when only those remain, stop waiting, since they read as they always did. Draining does not retire the JSON decoder: under `Auto`, `Read` must keep `json`, because the writer falls back to it.

#### Counting by reason and sweeping what reads do not reach

`MigrateOnRead` moves only what a read finds. A value nobody reads, a key with no TTL and a key that was skipped stay in the old format, so two more calls on `RedisCacheProvider` work through them. Both are for an operator and run off the request path: they cost commands per key that a request never pays.

- **`CountFormatsByReasonAsync(CacheKey keyPattern, token)`** is the inventory with the reason a value is where it is, as a `FormatInventoryReport` (`ByFormat` is what `CountFormatsAsync` returns, `ByReason`, `Scanned`). The reasons are `format_json`, `format_<name>` for a registered serializer, `format_unknown`, `format_frame` (a value stored in an entry frame), `format_frame_windowed` (a frame with a stale window, also counted as `format_frame`), `empty` (the cached-null marker), `oversize` (a headerless string over 256 KiB; a frame is never `oversize`, whatever its length, because the sweep leaves frames as they are), `no_ttl` (a string with no lifetime) and `hash_sampled` (a hash, which is sampled at its first 256 user fields and never swept). One key can have several reasons. Each string costs a `PTTL`, and a headerless one a `STRLEN`, besides the three-byte read. A value equal to `default(T)` or one that would not come out the same needs the type, so only the sweep reports those. The count of each reason is also tracked as `uipath.caching.format.inventory{reason,group}`, with `group` set to `default` or to the `group` argument of the overload `CountFormatsByReasonAsync(keyPattern, group, token)`, so inventories of two sets of keys do not replace each other's gauge.
- **`SweepFormatsAsync<T>(CacheKey keyPattern, FormatSweepOptions options, token)`** rewrites the strings under the pattern into the format the default policy writes, in place, by the same conversion a read's rewrite uses: the lossless check, the compare-and-set that keeps the exact expiry (a transaction when the server refuses scripts), and no event. A writer or a delete that comes between the read and the write wins, and a deleted key is never created. It never calls the origin. It looks at strings only, on every primary one after another, and it throws `InvalidOperationException` when no serializer is registered or the default policy writes JSON. A key already in the target format costs one two-byte read and is not paced.
- **Limits.** `RatePerSecond` (50 by default) paces the keys taken in full (a current, recent or oversize key is not paced); the read rate of `MigrateOnRead` is separate. The sweep shares that feature's one-minute window per key and its byte budget, so a key a read offered a moment ago is skipped, and a key found lossy is not looked at again for an hour. `MaxValueBytes` (256 KiB, never more) leaves a bigger value as oversize. The node list is asked again for each key, and the first refusal ends the pass, so a node that joins without the format stops it. `Budget` ends a pass before the next key it would take in full once it has passed (an overrun of at most one key's turn; a pass always takes one key, so each one moves on), and `NextCursor` of the report, passed back as `Cursor`, continues from the start of the page it stopped in, whose finished keys are then current. A Redis error that is not the key's own (a timeout, a dropped connection, a busy or loading server) ends the pass the same way, with the report and a cursor, instead of throwing; `Completed` is true when every primary has been scanned to its end. Cancelling throws and leaves what was written as it is.
- **Reading the report.** `Converted` and `Changed` (a writer got there first) are the writes; `Lossy`, `DefaultOrEmpty`, `Oversize` are the residue that leaves only by a write or by expiry; `Held` means the node list does not allow the format now (the pass ends) or the byte budget was full (counted, and the pass goes on); `Current`, `Unreadable` (an id nobody registered), `Framed` (a value stored in an entry frame, which a sweep leaves as it is) and `Recent` are skipped. Each outcome is tracked as `uipath.caching.format.sweep{outcome,group}`; `FormatSweepOptions.Group` names the group tag.

Run a pass off peak, at a rate the Redis server can spare, and run the inventory again after it: what is left in `format_json` should be the residue reasons only.

#### Rolling back

Rolling back to a build that cannot read the format needs no step. As soon as a node that cannot read it joins, the node list holds the format back, so the new nodes write JSON again and rewrite nothing. The old nodes miss on the values already migrated and the generator writes them back as JSON, as for any value they cannot read (see [rolling a serializer out](#rolling-a-serializer-out)); an old node never rewrites upward. A value that no old node ever reads stays in the new format, and still reads on the new nodes. Under `Force`, or with `AssumeAllNodesCanRead`, nothing holds the format back, so turn `MigrateOnRead` off before rolling back: otherwise a node that can read the format keeps rewriting the JSON the old nodes write. Turning it off stops migrating at all; what was rewritten stays rewritten.

#### Events never retire JSON

Migration moves values, never events. An event is read for a moment and is not stored, so there is nothing to drain and the inventory does not see it. The event decoders read JSON and binary for good: what was written before a fall back, or replayed from a stream backlog, still decodes, and a node before 3.2 skips a binary event silently. Keep the JSON event decoder, even when every value is migrated. See [events](#events).

See also: [how-to/extending.md#value-serializers](how-to/extending.md#value-serializers).

---

## Telemetry

`ICachingTelemetryProvider` is the instrumentation seam. The library never takes
a hard dependency on a particular telemetry SDK; instead it calls the four
methods on this interface and lets the host decide how to route the signal. This
design means the caching library is useful in any service regardless of which
observability infrastructure the service uses — OpenTelemetry,
a proprietary internal system, or a test double that records calls for assertions.

Cache hit/miss outcomes are tracked through `TelemetryScope.Track(hit)`
and surface as metrics named `Caching.Stats.Hits.<provider>.<method>.<type>` /
`Caching.Stats.Misses.<provider>.<method>.<type>` (the elapsed time of the op is
the metric value). `TrackEvent` fires on other signals — rehydration outcomes,
distributed-lock acquire/release/cooldown, Redis connection-monitor state changes,
and stream receipt events. `TrackMetric` emits other counters and timings —
statistics flushed from the in-memory cache at the configured
`StatisticsFlushInterval`, profiler-derived counters, etc. `TrackDependency`
records Redis dependency events with start time and duration, following the
standard OpenTelemetry dependency/span model. `TrackException` captures failures that
occur inside resilience pipelines, such as a generator timeout or a Redis
command failure during a background
refresh.

All four methods accept tag-bag parameters as `TelemetryTags<string>`
(and `TelemetryTags<double>` for metric dimensions), a struct that holds up to
nine pairs inline, so the hot path stays allocation-free: no dictionary is heap-allocated on
each call. A provider may also implement `ITelemetryListening` to say when nothing would be
recorded; the Redis-tier operation timer and the topic metrics then skip their work. The interface has no default
bodies, which keeps it mockable: a provider implements all four methods.

The default integration path is OpenTelemetry. Calling `.AddOpenTelemetry()` on
the cache builder registers `UiPath.Caching.OpenTelemetry.CachingTelemetryProvider`,
an `ICachingTelemetryProvider` backed by a `System.Diagnostics.ActivitySource`
and a `Meter` both named `UiPath.Caching`. You collect those signals by adding
the source and meter to your OTel providers (`AddSource("UiPath.Caching")` /
`AddMeter("UiPath.Caching")`). Raw Redis **command** spans are a separate,
optional layer: supply a custom `IConnectionMultiplexerFactory` that calls
`StackExchangeRedisInstrumentation.AddConnection(...)` on each new connection.
Cache-semantic signals (`TrackEvent`, `TrackMetric`, `TrackException`, and the
hit/miss counters) flow through the adapter regardless of whether you also wire
up the Redis-command instrumentation.

Registering a custom `ICachingTelemetryProvider` implementation directly is also
first-class: if your service has its own telemetry surface, implement
the interface and register it in the DI container instead of calling
`.AddOpenTelemetry()`. The interface is small — four methods, each implemented,
with an empty body for a signal the service drops — so custom implementations are
straightforward to write, and Moq or NSubstitute can mock it in tests.

See also: [how-to/telemetry-and-strategies.md](how-to/telemetry-and-strategies.md).

---

## Two surfaces

> ### Typical vs. power-user surface
>
> Most consumers use **`ICache<T>` / `IHashCache<T>`** via `ICacheFactory`
> extension methods. The typed surface gives you compile-time safety, a single
> `ICacheKeyStrategy` per cache, and `CachePolicy` resolution by
> `typeof(T).FullName`.
>
> **`ICache` / `IHashCache`** are the dynamic-key power-user surface. Reach for
> them when keys or value types vary per call. They are not strictly more
> powerful than the typed surface — they are different shapes for a different
> problem.

The typed surface is what most consumer code in the UiPath codebase looks like.
A service declares extension methods on `ICacheFactory` returning
`ICache<UserDto>` or `IHashCache<OrgPermissions>`, each with a pre-built key
strategy, and callers invoke `factory.Users()` or `factory.OrgPermissions()`
without knowing anything about keys, policies, or provider names. The
`CachePolicy` is resolved automatically by `typeof(T).FullName`, so tuning a
specific cache's TTL or enabling rehydration is a matter of adding a named entry
to `CacheOptions.Policies` in configuration — no code change required. The
extension-method pattern also makes the caches easy to discover: all of a
service's typed caches are visible as methods on `ICacheFactory`, and each one
carries only the key strategy and policy relevant to its value type.

`IHashCache<T>` is the variant for hash-structured values — instead of a single
key mapping to a single value, a hash key maps to a dictionary of field/value
pairs. It is appropriate for data that is naturally structured as a group of
related fields (for example, per-user settings stored as a map) where you want
to fetch or evict individual fields without invalidating the whole entry. The
typed hash cache works the same policy-resolution way as `ICache<T>`.

The non-generic `ICache` and `IHashCache` surfaces appear in framework-level
glue where the key or value type is not known until call time. A MediatR
pipeline behavior that caches arbitrary query responses is the canonical example:
the behavior receives a dynamic request type, builds a key from the request's
properties, and calls `GetOrAddAsync` on a bare `ICache`. In that scenario,
using `ICache<T>` would require a separate cache instance per query type, which
is impractical. The non-generic surface is the right tool for that problem — not
a shortcut around it.

One thing both surfaces share is that the cache instance itself is lightweight
and cheap to keep alive. There is no connection pooling or heavy initialization
behind `CreateCache()`; the underlying Redis connection is managed by the
provider. It is fine to inject `ICacheFactory` into a singleton, and it is fine
to call `factory.Users()` on every request — the result is the same singleton
cache instance each time.

See also: [reference/interfaces.md](reference/interfaces.md), [recipes/factory-extension-methods.md](recipes/factory-extension-methods.md), [recipes/mediatr-pipeline-behavior.md](recipes/mediatr-pipeline-behavior.md).

---

## Batch get-or-add

`GetOrAddAsync(entries, generator, …)` pairs each key with an opaque caller state (`TState`) — a
database id, a request object, whatever names the entry in the caller's own vocabulary — probes every
key once, then invokes the generator **at most once on the calling path** with **only the states** of
the entries that missed both cache layers, never the keys — and not at all when nothing missed. A generator that fetches from a database or an HTTP API therefore
makes one round trip for N misses instead of N, and no call site parses a cache key to recover an id.

De-duplication is asymmetric: **cache operations de-duplicate by `CacheKey`** — one probe, one lock
participant, one write per distinct key — while **results de-duplicate by state** — one entry per
distinct requested state, in first-occurrence request order. When two entries carry different states
but the same key, the generator is asked once, about the first state seen for that key, and the value
it returns is reported under both states. The converse — one state paired with two different keys — is
caller error: the first occurrence wins and the second key is dropped entirely, never probed or written.

Semantics worth knowing:

- A state the generator does **not** return comes back as `default(T)` and is **not** cached, so the
  next call retries the source. Return an explicit `null` instead if you want the miss remembered
  (subject to `CacheNullValues`).
- States the generator returns that were not requested are ignored.
- `TState` is used as a dictionary key when matching the generator's output back to requests, so it
  must have the equality the caller intends. `where TState : notnull` is enforceable; sane
  `Equals`/`GetHashCode` semantics are not.
- Stampede protection uses **one lock derived from the missing key set**. Two concurrent batches
  with identical miss sets run the generator once; batches whose miss sets differ by even one key
  take different locks and both run it. A batch with a single miss locks on that key, so it
  serializes with concurrent single-key `GetOrAddAsync` calls.
- When rehydration is enabled, hit keys past their threshold are refreshed by **one** background
  generator call rather than one per key. That background call and the calling-path generator call
  for misses can run concurrently, over disjoint key sets, so the generator must be safe to call
  concurrently with itself. Unlike the fill path, rehydration takes **one distributed lock per key**,
  so overlapping-but-unequal aging sets on different nodes still refresh each shared key once.
- Keys de-duplicate on the **strategy-mapped** key. Two caller keys that an `ICacheKeyStrategy` maps
  onto the same cache key collapse to one probe, one generator request and one write.

Callers whose keys already are their identity pair each key with itself (`TState` is `CacheKey`);
there is no key-only async overload — see [recipes/batch-get-or-add.md](recipes/batch-get-or-add.md#keys-you-already-own).

See also: [reference/interfaces.md](reference/interfaces.md), [recipes/batch-get-or-add.md](recipes/batch-get-or-add.md), [how-to/resilience.md#stampede-protection](how-to/resilience.md#stampede-protection).

---

## Set caches

Everything above describes one key mapping to one value (`ICache<T>`) or to a bag of named fields
(`IHashCache<T>`). There is a third data shape: a key mapping to an **unordered collection of unique
members**, backed by a Redis set. It lives in the opt-in `UiPath.Caching.Queue` package and is
reached through `ISetCache<T>` / `ISetCache`, created by `IQueueCacheFactory` rather than
`ICacheFactory`.

**The package name is misleading: a set is not a queue.** Members have no insertion order, and
`PopAsync` removes a *random* member (`SPOP`), not the oldest. Nothing here delivers, acknowledges,
or redelivers work items. It is a cache primitive for de-duplication, membership tests, and
"claim any one of these" distribution.

### Registration and backings

The three registration methods mirror the core ones and share their configuration sections. Add the
one that matches your backing — registering more than one is legal, and the factory then selects
between them by provider name:

```csharp
b.AddQueueMemory();        // L1 only, no Redis prerequisite
b.AddQueueRedis();         // L2 only; requires the core Redis services
b.AddQueueInMemoryRedis(); // multilayer; also registers the Redis backing it uses as L2
```

Each one registers the `IQueueCacheProvider` for its backing, plus `IQueueCacheFactory`, `ISetCache`
and `ISetCache<T>`. `AddQueueInMemoryRedis` contributes two providers rather than one, because the
multilayer provider resolves its L2 tier through the Redis one — so `InMemoryRedis` and `Redis` both
show up in `ProviderNames`. The factory picks a provider by `CacheOptions.DefaultCache`, exactly like the core
cache factory, so a memory-only service must point `DefaultCache` at `InMemory`. When caching is
off, or the backing you registered is disabled, the registration degrades to `NullSetCache` — reads
report empty, writes report nothing written — so call sites need no conditional wiring. Resolution
by name is looser than it looks, though: asking the factory for a provider that is unregistered or
disabled does not hand back a no-op, it hands back whatever `CacheOptions.DefaultCache` resolves to,
and only when that is missing or disabled too do you get `NullSetCache`. Disabling the `Redis`
backing therefore does not, on its own, make an explicit `CreateSetCache("Redis")` inert.

One combination to avoid outright: registering both queue backings with `DefaultCache` left at
`InMemoryRedis` and the `Redis` one disabled. What you get depends on registration order, and
neither outcome is the one you wanted.

- `AddQueueInMemoryRedis()` followed by `AddQueueRedis()` throws on first use —
  `InvalidOperationException`, *ValueFactory attempted to access the Value property of this
  instance*. The multilayer provider builds its L2 by asking the factory for `Redis`; the disabled
  provider sends that request on to the default, which is the multilayer provider itself, and it
  re-enters its own lazy initializer.
- `AddQueueRedis()` followed by `AddQueueInMemoryRedis()` turns the whole queue surface into no-ops.
  The disabled registration installs the null factory first, and the later multilayer registration
  cannot displace it.

Registering `AddQueueInMemoryRedis()` on its own is unaffected, because `Caching:Redis:Enabled` binds
`RedisSetCacheOptions` only when `AddQueueRedis` runs: the Redis provider that the multilayer backing
co-registers stays enabled. If you want the Redis set cache off, leave the multilayer backing out
rather than disabling the tier underneath it. Options bind from the same
`Caching:InMemory` / `Caching:Redis` / `Caching:InMemoryRedis` sections as the core providers; see
[reference/settings.md](reference/settings.md#queue-caches-uipathcachingqueue).

On Redis the set cache keeps its own key namespace: the keyspace slot holds `se`, where the
single-value cache holds `s` and the hash cache holds `h`, so a set and a string cache can share a
key name without colliding. Writes are pinned to the primary, reads go to the primary unless `ReadFrom` is `Replica`, and an add is a
transaction that applies `SADD` and the key's expiry together. Like the core Redis caches, a Redis
failure is logged and swallowed rather than thrown: reads report empty and writes report nothing
written. Adds, pops and full-member reads check the connection first and return that same empty
answer without issuing a command; the membership, count, remove and key-existence calls always
issue theirs and reach the same catch when the connection is down.

### Expiration applies to the key, not the member

Redis sets have no per-member TTL. Every expiration — from the caller, from
`CachePolicy.DistributedExpiration`, from the provider's `DefaultExpiration`, and finally from
`CachePolicy.DefaultDistributedExpiration` — applies to the whole key, and **every add that carries
at least one member re-applies it**, so adding one member resets the lifetime of the entire set.
Usually that extends it; a caller who passes a deadline earlier than the current one shortens it
instead. An add with an empty collection returns before the write, so it is not a way to refresh a
set's time to live. On the Redis backing that chain
always resolves to some deadline: a set never lives forever by default. Expiration arguments are non-nullable and taken at face value: a non-positive duration, or a
deadline already in the past, raises `ArgumentOutOfRangeException` instead of being ignored.

### What the multilayer set cache actually caches

`AddQueueInMemoryRedis` puts an in-process snapshot in front of the Redis set, and its coherence
model is **not** the one used by the key-value caches. There is no backplane here: no Streams
message, no Pub/Sub invalidation. Local state is kept in step by three rules instead.

- **A snapshot is created only by a full read that returns something.** `MembersAsync` on a local
  miss fetches the set from Redis and stores the whole thing, bounded by `LocalMaxExpiration`; a
  fetch that comes back empty stores nothing. While the connection is up, adds and removes update a
  snapshot that already exists but never create one, so a write-only node keeps nothing locally.
  Local-only mode is the exception: with `UseLocalOnlyWhenDisconnected` in force, adds do create
  local state, capped by `LocalMaxExpirationDisconnected`.
- **Reads are answered locally when a snapshot exists.** `MembersAsync`, `CountAsync`,
  `ContainsItemAsync` and `ContainsAsync` are served from it and never reach Redis.
- **Pops always go to Redis** while the connection is up, then remove what they popped from the
  local snapshot. Two nodes therefore never pop the same member because one of them held a stale
  view.

The consequence worth internalizing: **another node's adds and removes are invisible to this node
until its snapshot expires.** `LocalMaxExpiration` is the staleness bound, and it is the only one.
It defaults to one minute, and it is nullable: `null` stores snapshots with no time bound at all,
which leaves cross-node staleness unbounded and is the wrong setting for a multi-node deployment.
If a set is written by many nodes and read for accuracy rather than for a hint, either keep that
window short or use the `Redis` backing directly.

When the connection monitor is enabled and Redis is unreachable, behavior follows the same options
as the core multilayer cache: with `UseLocalOnlyWhenDisconnected` the snapshot keeps serving reads
and absorbs writes; without it the snapshot is dropped and reads report empty rather than serving
data that cannot be refreshed. Both switches are off by default. Note what
`LocalMaxExpirationDisconnected` (thirty seconds) actually bounds: the local state a *disconnected
add* writes, so that it dies soon after Redis returns. It does not shorten a snapshot fetched while
connected, and disconnected pops and removes leave that deadline alone — an outage is not capped at
thirty seconds of stale reads.

### Retries and serialization

Popping is destructive and not idempotent: a retried `SPOP` removes a *second* member, and the first
one is lost with the failed reply. So pops do not share the `Write` pipeline. They run on the
pipeline named by `RedisSetCacheOptions.ResilienceKeyName`, which defaults to none — opt in
deliberately, and only where losing a member is acceptable. Everything else uses the standard
`Read` and `Write` pipelines.

Membership is decided on serialized bytes, in both tiers, which makes the serializer part of the
contract: two equal values must serialize identically, or the same logical member is stored twice
and the tiers disagree about what the set contains. Deterministic serialization matters here in a
way it does not for the single-value caches.

See also: [reference/interfaces.md](reference/interfaces.md#set-surface),
[reference/settings.md](reference/settings.md#queue-caches-uipathcachingqueue),
[how-to/resilience.md](how-to/resilience.md), [how-to/extending.md](how-to/extending.md).
