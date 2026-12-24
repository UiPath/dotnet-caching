# Settings reference

Every binding-visible property on every shipped options class, with shipped defaults, scope, and a one-line note. Keep the `AddCaching` settings in step with [`samples/UiPath.Caching.Sample/appsettings.all.json`](../../samples/UiPath.Caching.Sample/appsettings.all.json).

**Reading the Scope column:**

- **App-wide** — set under `Caching:<section>`; applies to the whole app.
- **Per-provider** — set under a provider section (`InMemoryRedis`, `Redis`, `InMemory`).
- **Per-topic** — set inside a `Topics[]` entry under `Broadcast:RedisStreams` or `Broadcast:RedisPubSub`.
- **Per-policy** — set inside an entry under `Policies` keyed by `typeof(T).FullName`.

**Code-only seams** — properties whose type is a delegate (`Func<...>`), `System.Type`, or a non-collection interface (`ICacheKeyStrategy`, `IRedisStreamKeyStrategy`, etc.) cannot bind from JSON via `ConfigurationBinder` and are not listed in their option's table here. They appear once at the end of each table as a *Code-only seams* footnote. Set them programmatically through the `Action<CacheOptions>` / provider-options delegates passed to `AddCaching` and `Add<Provider>` builder methods.

---

## Caching (CacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | App-wide | Master on/off switch for the caching subsystem. |
| `TelemetryEnabled` | `bool` | `true` | App-wide | Gates the `ICachingTelemetryProvider` seam; set to `false` to silence all cache metrics. |
| `BroadcastEnabled` | `bool` | `true` | App-wide | Gates the `ITopicFactory` wiring; set to `false` to disable all invalidation broadcasts. |
| `ShardKeyEnabled` | `bool` | `false` | App-wide | **Deprecated.** Wraps a brace-free cache key in a `{...}` hash tag so the key alone picks its slot. That changes which keys co-locate, not how evenly they spread: the tag is the whole key, so it spreads no better and cannot make a multi-key batch single-slot. A key that already carries a valid tag renders the same either way; one whose braces form no valid tag is refused while the flag is on. Redis hashes the first `{...}` in the key, so a hash tag in `KeyPrefix` takes precedence over the tag this flag adds; keep braces out of `KeyNamespace`, `Separator` and the differentiator, since braces there change which span Redis hashes. Flipping the flag rewrites every brace-free key, so leave it as your deployment has it. To batch across keys on a cluster, give the keys a shared hash tag yourself. |
| `AuditEnabled` | `bool` | `true` | App-wide | Log writes whose serialized size exceeds `LargeValueThreshold` bytes. |
| `DefaultCache` | `string` | `"InMemoryRedis"` | App-wide | Provider name resolved when no explicit provider is requested; values: `InMemory`, `Redis`, `InMemoryRedis`. |
| `DisabledProviderFallback` | `string?` | `null` | App-wide | Off when null or blank: a named provider that is unknown, disabled or not registered gives `DefaultCache`, as it always did. When set, `CreateCache(providerName)` and `CreateHashCache(providerName)` give this provider for a known name that is disabled or not registered, `NullCache` if it is disabled too, and throw for an unknown name. Set it to `InMemory` so Redis off degrades to the local cache. A null or blank provider name gives `DefaultCache` either way. The fallback must be registered or a `KnownCacheProviderNames` value, checked when the factory is built. |
| `DefaultTopic` | `string` | `"RedisStreams"` | App-wide | Topic provider used when no explicit topic is requested; values: `RedisStreams`, `RedisPubSub`. |
| `SourceUri` | `Uri?` | `urn:<hostname>` | App-wide | Machine/pod identity embedded in cross-node sync events; use _placeholder_ `"urn:machine1"` in config, override per environment. |
| `Separator` | `char` | `':'` | App-wide | Character used to join cache key segments. |
| `KeyNamespace` | `string` | _required_ | App-wide | Short application name prefixed to every Redis name; apps throw at startup if blank or missing. `AppShortName` still binds in 4.0.0 and is removed in 4.1.x; setting both to different values fails at startup. |
| `KeyCasing` | `CacheKeyCasing` | `Insensitive` | App-wide | Key case folding applied when a key is built without an explicit mode, including every implicit `string` -> `CacheKey` conversion. `Insensitive` trims and lowercases (historical behavior); `Sensitive` preserves the caller's casing. `Verbatim` is not valid here: it is set per key with `CacheKey.Verbatim` and the options validation rejects it. **Changing this relocates every cache key** — existing entries become unreachable and are rewritten under the new spelling. The distributed cache always uses `Sensitive` and is unaffected. Scope is the **process**, not the container: `CacheKey` is a struct built by callers without access to DI, so the setting is seeded into the static `CacheKey.DefaultCasing`. Hosting two differently-configured containers in one process is therefore unsupported — the last `AddCaching` wins for both. |
| `LargeValueThreshold` | `int` | `20000` | App-wide | Byte threshold for audit logging; writes whose payload exceeds this are logged when `AuditEnabled` is `true`. |
| `ConnectionMonitorEnabled` | `bool` | `true` | App-wide | Enable Redis health-check polling app-wide; provider-level `ConnectionMonitorEnabled` inherits this when `null`. |
| `StartupWarmUp` | `StartupWarmUpMode` | `Background` | App-wide | At host start, runs the miss, local hit and Redis miss paths once, on a layered cache and a hash cache of its own, on reserved keys under `uipath-caching-warmup-`, so the first request does not compile them. The Redis hit and write paths, and the app's own value types and serializers, are still compiled by the first request. It runs in the application container only, not in named caching stacks. It opens the Redis connection at start (see `WarmUpOnStart` below) and sends at most four reads, one command each where read scripts run (Redis 7 and later) and a read plus `PTTL` otherwise; a resilience pipeline with retries can repeat a read, and writes nothing there. It skips the Redis paths when the connection does not come up. With `Background` it runs after host start and host start does not wait for it. With `BeforeReady` host start waits for it, at most 10 seconds, so the app reports ready only after it. Either way the run stops at 10 seconds and on host stop, and a failure never fails the start; a failed Redis read logs as any cache read does. Its own caches send nothing to the app's telemetry or logs; the app's Redis tier counts the reads as its own. A Redis user limited to key patterns needs read access to `uipath-caching-warmup-*` under the app's key prefix. Runs only where the host starts hosted services. Set `Off` to skip it and keep the Redis connection lazy. |
| `DistributedLockPollInterval` | `TimeSpan` | `00:00:00.050` | App-wide | Initial wait between distributed-lock acquire retries; doubles per attempt up to `DistributedLockMaxPollInterval`. |
| `DistributedLockMaxPollInterval` | `TimeSpan` | `00:00:00.500` | App-wide | Upper bound for the exponential-backoff retry interval used by the distributed lock. |
| `Policies` | `IDictionary<string, CachePolicy>` | `{}` | App-wide | Named per-cache policies; see [Policies\[\<name\>\] (CachePolicy)](#policiesname-cachepolicy). |
| `DefaultCachePolicy` | `CachePolicy?` | `null` | App-wide | Fills gaps in each cache instance's effective default. Provider-specific options (`IMultilayerCacheOptions.LocalMaxExpiration`, `DefaultExpiration`, lock fields) win per field; `DefaultCachePolicy`'s fields fill any the provider left null. Also merged into every named policy at factory construction. See [Policies\[\<name\>\] (CachePolicy)](#policiesname-cachepolicy). |

*Code-only seams:* the default `ICacheFactory` and `ICachePolicyFactory` registrations are swapped via the fluent `builder.UseCacheFactory<T>()` / `builder.UseCachePolicyFactory<T>()` extensions (instance and `Func<IServiceProvider, T>` overloads also exist). Both are intentionally not bindable from JSON — `ConfigurationBinder` has no string → `Type` converter. See [how-to/extending.md](../how-to/extending.md#swapping-the-default-factories) for custom factory wiring.

*Startup precompile:* with `Enabled` on, `AddCaching` starts one background thread that compiles the methods a host runs before it is ready, so host start finds most of them compiled. Methods that only a host with a Redis connection runs are left out without `AddRedisConnection`. The thread is not started on one core or on a runtime without a JIT, and it ends when the list ends. Turn it off with the AppContext switch `UiPath.Caching.DisableStartupPrecompile`: `<RuntimeHostConfigurationOption Include="UiPath.Caching.DisableStartupPrecompile" Value="true" />` in the app's project file, or `AppContext.SetSwitch` before `AddCaching`.

---

## Caching:Connections:Redis (RedisConnectionOptions)

> `ThreadPoolSocketManager` was removed in 2.0 (a no-op since StackExchange.Redis 3.0). A section that still carries it fails `AddRedisConnection` at startup; delete the key. See [Upgrading to 2.0](../upgrade-to-2.0.md#configuration-keys).

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `ConnectionString` | `string` | _required_ | App-wide | StackExchange.Redis connection string; apps fail at startup without a valid value. Use `"localhost:6379"` as a local placeholder. |
| `ConnectionStringExtraParams` | `string?` | `null` | App-wide | Appended verbatim to `ConnectionString`; useful for Azure Redis extra parameters. |
| `ConnectTimeout` | `TimeSpan?` | `null` | Per connection | Time allowed to establish a connection. |
| `SyncTimeout` | `TimeSpan?` | `null` | Per connection | Time allowed for a synchronous command. |
| `AsyncTimeout` | `TimeSpan?` | `null` | Per connection | Time allowed for an asynchronous command. The client follows the sync timeout when async is unset. |
| `WarmUpOnStart` | `bool` | `false` | App-wide | When `true`, kicks off the Redis connection at host startup via a hosted service (running any auth configurators), best-effort (never fails startup). With `false` the connection opens on first cache use, unless `Caching:StartupWarmUp` (default `Background`) opens it at start to warm the read paths; set that to `Off` too for a fully lazy connection. |
| `BackOffMilliseconds` | `int` | `1000` | App-wide | ms to wait before reconnecting after a connection failure. |
| `HeartbeatConsistencyChecks` | `bool?` | `null` | App-wide | `null` = StackExchange.Redis default; `true` enables heartbeat consistency checks. |
| `HeartbeatInterval` | `TimeSpan?` | `null` | App-wide | `null` = StackExchange.Redis default; TimeSpan override for the heartbeat period. |
| `PlannedMaintenanceEnabled` | `bool` | `true` | App-wide | Tolerate planned-maintenance disconnects gracefully instead of faulting. |
| `MaintenanceNotifications` | `RedisMaintenanceNotifications?` | `null` | App-wide | Ask the server for advance notice of maintenance. `null` leaves the client's own default, so provider enlistment applies as it lands upstream. `Auto` asks and connects normally if the server does not offer them. `Required` refuses a connection that will not deliver them — useful to prove the feature is live. Delivered as RESP3 push notifications by Redis Enterprise and Redis Cloud; Azure Managed Redis is recognised as that kind of provider but its servers do not emit them yet, so the opt-in is preparatory there. Azure Cache for Redis uses the `AzureRedisEvents` channel instead and needs no opt-in. On a server that does not emit them — Redis OSS, Valkey, AMR for now — `Auto` is refused and the connection carries on, while `Required` rejects it. One exception, and it is the client's: inside a multi-group (geo-redundant) connection the feature is not activated at all, so `Required` warns and connects rather than rejecting — failing there would leave a group with no way to opt in, and the restriction is expected to be lifted upstream. Requires RESP3, which is negotiated by default. |
| `MaintenanceRelaxedTimeout` | `TimeSpan?` | `null` | App-wide | How long the client keeps command timeouts relaxed while an announced maintenance window is open. `null` derives twice the effective async timeout; with neither a connection string nor a configured command timeout, the client's own default (10s) is left alone. Configured or derived, the value is rounded up into the whole seconds the option is expressed in and clamped to the 1-600s range the client parses, so a sub-second value becomes 1s rather than the `0` the client would otherwise read back. The two values the client derives from it move with it unless they are set themselves: `MaintenanceRelaxedWindowMax` (3x) and how long timeouts stay relaxed after a disruption completes (2x). |
| `MaintenanceRelaxedWindowMax` | `TimeSpan?` | `null` | App-wide | Caps a relaxed window however long the server announced the disruption would take -- the backstop for a closing notification that never arrives. `null` leaves the client deriving it as three times the effective relaxed timeout, which keeps the two coherent. Set, it is rounded up and clamped like the relaxed timeout above. Nothing checks it against the timeout it caps: set below that, every announced window collapses to this value. |
| `LogConnectionFailedEvents` | `bool` | `true` | App-wide | Log `ConnectionFailed` events from the multiplexer. |
| `LogConnectionRestoredEvents` | `bool` | `true` | App-wide | Log `ConnectionRestored` events from the multiplexer. |
| `EnableHangDetection` | `bool` | `true` | App-wide | Detect hung write/read channels and emit log warnings. |
| `LastWriteIntervalThresholdMilliseconds` | `int` | `15000` | App-wide | ms since the last write before the channel is declared hung. |
| `LastReadIntervalThresholdMilliseconds` | `int` | `15000` | App-wide | ms since the last read before the channel is declared hung. |
| `DefaultVersion` | `string?` | `"6.0"` | App-wide | Redis server version hint passed to StackExchange.Redis for command compatibility. |
| `HangDetectionDueTime` | `TimeSpan?` | `null` | App-wide | Delay before the first hang-detection check; `null` = 30 s library default. |
| `HangDetectionPeriod` | `TimeSpan?` | `null` | App-wide | Period between hang-detection checks; `null` = library default. |
| `EnableStaleEndpointDetection` | `bool` | `true` | App-wide | Rebuild the connection when a cluster node the multiplexer discovered has left the cluster but is still being retried (see [Redis connection self-healing](../how-to/resilience.md#redis-connection-self-healing)). Works under the default `allowAdmin=false`; emits one `Redis.StaleEndpointScanDisabled` event and stops when no refreshed node reports a cluster configuration. |
| `StaleEndpointThreshold` | `TimeSpan` | `00:01:00` | App-wide | How long a discovered endpoint must stay disconnected before its cluster membership is checked; non-positive falls back to the default. A reconfiguration the client reports checks it five seconds later without waiting this out. |
| `StaleEndpointScanInterval` | `TimeSpan` | `00:00:30` | App-wide | Period between stale-endpoint scans; non-positive falls back to the default. |
| `FailFastBacklogPolicy` | `bool?` | `true` | App-wide | Fail a command immediately when the connection is unavailable, rather than queuing it in the backlog until the connection's own timeout elapses. `null`, including a JSON `null`, fails fast like `true`; only `false` restores the client's queuing default. |
| `ProfilerEnabled` | `bool` | `false` | App-wide | Enable StackExchange.Redis command profiler. |
| `ProfilerHasDefaultSession` | `bool` | `true` | App-wide | Start a default profiling session automatically at startup. |
| `ProfilerFlushInterval` | `TimeSpan` | `00:00:01` | App-wide | How often profiling data is flushed to the sink. |
| `ProfilerSessionMaxLifespan` | `TimeSpan?` | `00:01:00` | App-wide | Maximum lifetime of a profiling session before it is auto-closed. |
| `ProfilerSessionMaxChecks` | `int?` | `100` | App-wide | Maximum commands captured per profiling session before it is closed. |
| `ProfilerTrackMetricEnabled` | `bool` | `true` | App-wide | Emit profiler metrics via the telemetry provider. |
| `ConnectionMultiplexerFactoryType` | `string?` | `null` | App-wide | Assembly-qualified type name of a custom `IConnectionMultiplexer` factory; `null` = built-in. See [recipes/opentelemetry-multiplexer-factory.md](../recipes/opentelemetry-multiplexer-factory.md). |
| `AbortOnConnectFail` | `bool` | `false` | App-wide | `false` = retry in background; `true` = throw on first connect failure. |
| `DedicatedThreads` | `bool` | `false` | App-wide | `true` = StackExchange.Redis reads and writes each interactive connection on threads it owns, as 2.x read on a dedicated thread, instead of the thread pool, so commands keep flowing when the pool is starved; costs a reader and a writer thread per connection. The pub/sub subscription connection stays on the thread pool. Sets the StackExchange.Redis `DedicatedThreads` feature flag before the cache connects; the flag is read when a socket opens, so it applies to every StackExchange.Redis socket the process opens afterwards, leaves sockets already open as they are until they reconnect, and is never reset. |

*Code-only seams:* `ConnectionFactory`, `ProfilingSessionFactory`.

Set client timeouts as positive whole milliseconds expressed as a `TimeSpan`, for example `"0:00:02.500"`. The maximum is 2,147,483,647 ms. A typed value overrides the corresponding setting in `ConnectionString` or `ConnectionStringExtraParams`. When the typed value is null, the client uses the connection-string setting if present and its default otherwise. Named stacks inherit and override each timeout individually.

The default provider applies the typed timeouts. A custom `IRedisConfigurationOptionsProvider` supplies its own effective client timeouts.

### Caching:Connections:{name} (named caching stacks)

The connection of a second, complete caching stack registered with `AddNamedCaching(name, …)`; see [recipes/second-redis-connection.md](../recipes/second-redis-connection.md). Same shape as `Connections:Redis` (any `RedisConnectionOptions` property), at least a `ConnectionString`; the section is bound *over* `Connections:Redis`, so a key left unset here keeps the primary connection's value. Registration fails when the section is empty. Everything else the stack uses (`Caching:*`, the provider and queue options) is the same section as the primary, unless `AddNamedCaching` is given another `sectionName`. The sample's second stack is named `SecondaryRedis`.

## Caching:AzureEntra (AzureEntraOptions)

Bound by `AddAzureEntraAuthentication()` from the `UiPath.Caching.Azure` package; see [recipes/azure-entra-authentication.md](../recipes/azure-entra-authentication.md).

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `ManagedIdentityClientId` | `string?` | `null` | App-wide | Client id of a user-assigned managed identity. With neither this nor `ManagedIdentityOptions` set, and no `Credential`, `DefaultAzureCredential` is used. |
| `ManagedIdentityOptions` | `ManagedIdentityCredentialOptions?` | `null` | App-wide | Options for the managed identity credential; wins over `ManagedIdentityClientId`. Binding sets tuning such as `AuthorityHost`, but not the target identity, which is fixed at construction, so a user-assigned identity with custom options is configured in code. |
| `RequireSsl` | `bool` | `true` | App-wide | Force TLS on the connection. |
| `RequireResp3` | `bool` | `true` | App-wide | Negotiate RESP3 so Entra pub/sub stays on the re-authenticated connection. |

*Code-only seams:* `Credential`.

---

## Caching:Broadcast:RedisStreams (RedisStreamsTopicOptions)

App-wide-only fields (per-topic `Topics[]` entries ignore these): `Enabled`, `StreamsUnsupported`, `UseStreamsOnQuirkServers`, `ConnectionMonitorEnabled`, `TrackStatistics`, `MaintainerEnabled`, `MaintainerCheckInterval`, `MaintainerTrimInterval`, `MaintainerQuarantineInterval`, `MaintainerSearchPattern`.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | App-wide only | Enable/disable the Redis Streams provider for the whole app; per-topic override is ignored. |
| `MaxLength` | `long?` | `32768` | App-wide / Per-topic | Max entries in a stream before approximate trimming (`MAXLEN ~`); `null` = unlimited. |
| `Limit` | `long?` | `1024` | App-wide / Per-topic | Not used by the stream reader or the publisher. |
| `PollBatchSize` | `int` | `1024` | App-wide / Per-topic | Entries one `XREADGROUP` asks for. |
| `AutoAck` | `bool` | `false` | App-wide / Per-topic | Reads with `NOACK` and sends no `XACK`, so no pending list grows. A read that fails after Redis may have delivered it is reported as missed events, which clears the local tier. |
| `FieldName` | `string` | `"event"` | App-wide / Per-topic | Stream entry field name used for the serialized event payload. |
| `PollInterval` | `TimeSpan` | `00:00:00.250` | App-wide / Per-topic | Time between poll cycles while the notify subscription is not live; also paces failure retries. Must be positive. Setting it, even to 250 ms, also makes it the live cadence unless `NotifiedPollInterval` is set. |
| `NotifiedPollInterval` | `TimeSpan?` | `null` | App-wide / Per-topic | Time between poll cycles while the notify subscription is live; `null` = 1 s, or `PollInterval` when that is set. Must be positive and at least `PollInterval`. |
| `IdlePollInterval` | `TimeSpan?` | `null` | App-wide / Per-topic | Longest time between poll cycles on a stream that stays idle while the notify subscription is live; `null` = 5 s when the live cadence is longer than `PollInterval`, otherwise no back-off. Each poll that finds no doorbell and no entry of another node doubles the next wait, from `NotifiedPollInterval` up to this value. A doorbell or an entry of another node brings the wait back. A value at or below `NotifiedPollInterval` keeps one cadence. The wait stays within half of `Redis:FormatNegotiation:LivenessWindow`, so the node list keeps seeing the reader. Must be positive. |
| `ConsumerCapacity` | `int` | `2048` | App-wide / Per-topic | Bounded-channel capacity for in-process event delivery; use `-1` for unbounded. |
| `FullMode` | `BoundedChannelFullMode` | `Wait` | App-wide / Per-topic | Policy when the channel is full: `Wait`, `DropNewest`, `DropOldest`, `DropWrite`. |
| `SlowObserverThreshold` | `TimeSpan` | `00:00:00.250` | App-wide / Per-topic | Log a warning when an observer takes longer than this to process an event. |
| `ConnectionMonitorEnabled` | `bool?` | `null` | App-wide only | `null` = inherit from `CacheOptions.ConnectionMonitorEnabled`. |
| `TrackStatistics` | `bool` | `false` | App-wide only | Emit stream-level statistics via the telemetry provider. |
| `MaintainerEnabled` | `bool` | `true` | App-wide only | Run the background health maintainer that trims and quarantines stale streams. |
| `MaintainerCheckInterval` | `TimeSpan` | `00:30:00` | App-wide only | How often the maintainer checks stream health. |
| `MaintainerTrimInterval` | `TimeSpan` | `01:00:00` | App-wide only | How often the maintainer trims old entries; should exceed `InMemoryRedis.LocalMaxExpiration` to avoid trimming live L1 entries. |
| `MaintainerQuarantineInterval` | `TimeSpan` | `01:00:00` | App-wide only | Idle time before the maintainer removes a consumer group with no active consumers. |
| `MaintainerSearchPattern` | `string?` | `null` | App-wide only | Redis key glob pattern for maintainer scan; `null` = use default prefix pattern. |
| `ProfilerEnabled` | `bool` | `false` | App-wide / Per-topic | Enable per-stream Redis command profiling. |
| `EmitStreamReceivedEvent` | `bool` | `false` | App-wide / Per-topic | Emit a telemetry event for each raw stream message received. |
| `NotifyEnabled` | `bool` | `true` | App-wide / Per-topic | Pub/sub doorbell — `PUBLISH` after `XADD` wakes the consumer immediately instead of waiting `PollInterval`; `false` polls only. |
| `NotifyMinInterval` | `TimeSpan?` | `null` | App-wide / Per-topic | Least time between two doorbells; `null` = zero. The first ring goes out at once; the rings during a doorbell fold into one more, sent as soon as the last one is answered, so one doorbell is in flight per topic and node and there are never more doorbells than writes. A positive value holds the next doorbell until it has passed since the last one, at the platform timer's resolution (about 15 ms on Windows). **Keep zero where a stale entry is wrong** (permissions, addresses that change often): a positive value lets other nodes serve the old value for up to that long. Raise it, per topic, only where writes are steady and a few milliseconds of staleness is acceptable; 5 ms then sends far fewer doorbells. Must be between zero and 1 s. See [broadcast.md#doorbell-spacing-notifymininterval](../how-to/broadcast.md#doorbell-spacing-notifymininterval). |
| `NotifyChannelName` | `string` | `"notify"` | App-wide / Per-topic | Channel suffix appended to the stream key; ignored when `NotifyChannelStrategy` is set in code. |
| `NotifyShardedPubSub` | `bool` | `false` | App-wide / Per-topic | `true` = use `SPUBLISH`/`SSUBSCRIBE` (Redis 7.0+); ignored when `NotifyChannelStrategy` is set in code. |
| `NotifySubscriberTimeout` | `TimeSpan?` | `null` | App-wide / Per-topic | Resubscribe interval when `Subscribe` fails; `null` or non-positive = multiplexer timeout (5 s until the connection is up). |
| `NotifySubscriberDueTime` | `TimeSpan?` | `null` | App-wide / Per-topic | Delay before the first subscribe attempt; `null` = half of resolved `NotifySubscriberTimeout`. |
| `StreamsUnsupported` | `StreamsUnsupportedAction` | `PubSub` | App-wide only | What happens when the server does not run Streams, found by a probe once per connection (an `XGROUP CREATE ... MKSTREAM` on a throwaway key, never `INFO`) or by a refused `XADD`, `XREADGROUP` or `XGROUP`. `PubSub` = broadcast over plain Pub/Sub with one warning, then off if Pub/Sub is refused too; `Disable` = broadcast off for the topic with one warning; `Fail` = host start fails when a probe within 2 s proves Streams missing, and after start the topics stay as they are with one error. Writes in the first milliseconds on a server without Streams can return `false`. Topic metrics carry a `Transport` tag (`streams`, `pubsub`, `off`), and each switch tracks one `Caching.Stats.TransportChanged` event with `TopicName`, `From`, `To` and `Reason`. Mixed server types in one fleet are unsupported; stream keys left behind are not removed. See [how-to/broadcast.md](../how-to/broadcast.md#when-the-server-has-no-streams). |
| `UseStreamsOnQuirkServers` | `bool` | `false` | App-wide only | `true` = skip the probe check that a deleted stream loses its consumer groups, which sends Kvrocks to Pub/Sub. A switch tells subscribers once that events were lost (`MissedEventsReason.Lost`), as a Kvrocks node sees at startup. |

Per-topic overrides: add entries to `Topics[]` under `Broadcast:RedisStreams`. Each entry is matched case-insensitively on `Name`; only present fields override app-wide values (delta overlay). See [how-to/broadcast.md#per-topic-overrides](../how-to/broadcast.md#per-topic-overrides).

*Code-only seams:* `RedisStreamKeyStrategy`, `NotifyChannelStrategy`.

---

## Caching:Broadcast:RedisPubSub (RedisPubSubTopicOptions)

App-wide-only fields (per-topic `Topics[]` entries ignore these): `Enabled`, `ConnectionMonitorEnabled`.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `false` | App-wide only | Enable/disable the Redis Pub/Sub provider for the whole app; per-topic override is ignored. Default is `false` — opt-in. |
| `ConsumerCapacity` | `int` | `2048` | App-wide / Per-topic | Bounded-channel capacity for in-process event delivery. |
| `FullMode` | `BoundedChannelFullMode` | `Wait` | App-wide / Per-topic | Policy when the channel is full: `Wait`, `DropNewest`, `DropOldest`, `DropWrite`. |
| `SlowObserverThreshold` | `TimeSpan` | `00:00:00.250` | App-wide / Per-topic | Log a warning when an observer takes longer than this to process an event. |
| `ConnectionMonitorEnabled` | `bool?` | `null` | App-wide only | `null` = inherit from `CacheOptions.ConnectionMonitorEnabled`. |
| `SubscriberTimeout` | `TimeSpan?` | `null` | App-wide / Per-topic | Resubscribe interval when `Subscribe` fails; `null` = multiplexer timeout. |
| `SubscriberDueTime` | `TimeSpan?` | `null` | App-wide / Per-topic | Delay before the first subscribe attempt; `null` = half of resolved `SubscriberTimeout`. |

Per-topic overrides: add entries to `Topics[]` under `Broadcast:RedisPubSub`. Each entry is matched case-insensitively on `Name`; only present fields override app-wide values (delta overlay). See [how-to/broadcast.md#per-topic-overrides](../how-to/broadcast.md#per-topic-overrides).

*Code-only seams:* `RedisChannelStrategy`.

---

## Caching:InMemoryRedis (InMemoryRedisCacheOptions)

> The 1.x aliases `PrimaryMaxExpiration`, `PrimaryMaxExpirationDisconnected` and `UsePrimaryOnlyWhenDisconnected` were removed in 2.0. A section that still carries one fails `AddInMemoryRedis` at startup; rename to the `Local*` keys below. See [Upgrading to 2.0](../upgrade-to-2.0.md#configuration-keys).

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enable/disable this two-tier (L1 in-memory + L2 Redis) cache provider. |
| `DefaultExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Default TTL when no per-call or per-policy expiration is set. `null` means *inherit*, which resolves to `CachePolicy.DefaultDistributedExpiration` (1 h) — it does **not** mean "never expire". For unbounded entries set `TimeSpan.MaxValue`. |
| `Timeout` | `TimeSpan` | `00:00:01` | Per-provider | Max wait for a cache operation before giving up and falling through. |
| `TrackStatistics` | `bool` | `false` | Per-provider | Emit hit/miss/eviction counters via the telemetry provider. |
| `StatisticsFlushInterval` | `TimeSpan` | `00:01:00` | Per-provider | How often statistics are flushed to the telemetry sink. |
| `BroadcastEnable` | `bool` | `true` | Per-provider | Publish/consume cross-node L1 invalidations for this provider. `false` keeps L1+L2 with no broadcast traffic. Can only narrow `CacheOptions.BroadcastEnabled`, never widen it. Note the default is the opposite of `InMemoryCacheOptions.BroadcastEnable`. |
| `Topic` | `string?` | `null` | Per-provider | Topic name for L1 invalidation broadcasts; `null` = use `CacheOptions.DefaultTopic`. |
| `LocalMaxExpiration` | `TimeSpan?` | `null` | Per-provider | Cap on the L1 (in-memory) TTL while L2 is connected; `null` = no cap beyond `DefaultExpiration`. A warning is logged once, when the provider is first created, if no cap is set here or in `DefaultCachePolicy.LocalExpiration` (`TimeSpan.MaxValue` counts as no cap; a named policy's own `LocalExpiration` bounds only the caches that use it). |
| `ConnectionMonitorEnabled` | `bool?` | `null` | Per-provider | `null` = inherit from `CacheOptions.ConnectionMonitorEnabled`. |
| `CacheNullValues` | `bool` | `false` | Per-provider | Persist `null`/empty factory returns as sentinels to suppress thundering-herd on missing keys. |
| `ConnectionMonitorPeriod` | `TimeSpan?` | `00:00:05` | Per-provider | How often the connection monitor probes Redis health. |
| `SizeLimit` | `long?` | `null` | Per-provider | Max bytes for the in-memory tier; `null` = unlimited. |
| `CompactionPercentage` | `double?` | `null` | Per-provider | Fraction of `SizeLimit` to free when the limit is hit; `null` = runtime default (0.05). |
| `UseLocalOnlyWhenDisconnected` | `bool?` | `null` | Per-provider | `null` = `true`: serve and keep L1-only while L2 is disconnected; `false` = drop the local entry and answer a miss. |
| `ClearLocalOnReconnect` | `bool?` | `null` | Per-provider | `null` = `true`: clear L1 when a `RedisPubSub` broadcast reconnects, since invalidations published while it was down never arrived. Inert over `RedisStreams`, which replay them and expire a topic's entries themselves when entries were lost. |
| `LocalMaxExpirationDisconnected` | `TimeSpan?` | `00:00:30` | Per-provider | L1 TTL cap while L2 is disconnected; limits the stale-read window. |
| `MaxBackgroundWrites` | `int` | `8192` | Per-provider | Background distributed writes (`BackgroundDistributedWrite`) in flight at once; a write that finds none free runs in the foreground. `0` turns them off. |
| `DisconnectedWriteReplayLimit` | `int` | `0` | Per-provider | How many keys the cache holds of the explicit sets and removals it made while L2 was down or a write failed, to send them again once L2 answers. `0` (or less) keeps none. Needs `RedisCacheOptions.WriteStamp`, and the cache throws at its first build without it. A replay is one script per key on the server: a set wins only when its stamp is more than 2 seconds above the stored stamp, or the key is gone, and a removal writes its tombstone when the stored stamp is not newer. A stored value with no stamp is never overwritten, so a peer's newer write or removal, and a node that stamps nothing, always win. A later set or removal of the key, one that reaches L2 included, replaces the note. Notes are taken only while the last node list showed every node leaving a stamped tombstone, and only while this node's last clock sample was within 1 second of the server's, however long ago it was taken, so a write made late in a long outage is kept. A node that joins without that drops every note. A note older than the `RemoveTombstone` grace less the command timeout is dropped, so that grace less the timeout is also the longest outage a replay survives. The drain waits for a node list read and a clock sample taken after L2 came back, and drops a note whose clock stepped since it was taken. A background write (`BackgroundDistributedWrite`) that fails after the call, and a write or delete of the layered cache's migration seam (`WriteAsync`, `DeleteAsync`) that the tier did not take, are noted with the stamp of the call, and a later write of the key replaces the note only if its call came later. The router's library path is kept through the router's own `Redis:DisconnectedWriteReplayLimit`, for a group that has cut over to MessagePack only (see [Router](../how-to/router.md#writes-made-while-redis-is-down)). A write or removal made in a batch takes its stamp when the batch is noted. Fills (`GetOrAdd`, generators), rehydration and hash caches make no note. An unchanged `SetIfChanged` writes nothing, so its key keeps its old stamp. The replay script runs with the limit above `0` even when `ReadScriptsEnabled` is off, and so do the one-step refresh and add that leave a tombstone alone; the read path keeps its plain commands. On the router, every node of the key space needs the limit, since a node without it does not read the tombstone a removal leaves. |
| `BatchChunkSize` | `int` | `500` | Per-provider | Keys of `RemoveManyAsync` / `SetManyAsync` put on the wire at once; the input is read in chunks of this size. |
| `BatchConcurrentChunks` | `int` | `2` | Per-provider | Chunks of a batch call in flight at once. |
| `BatchTopicInvalidationThreshold` | `int?` | `null` | Per-provider | Above this many keys (input of known size) a batch call publishes one topic-wide invalidation instead of one event per key. It drops the local tier of the topic for every cache sharing it; nodes on an older version ignore it. |
| `PeerFieldUpdates` | `bool` | `false` | Per-provider | A small `HashReplace` write tells the other nodes which fields it wrote, and a node whose local copy of the hash is exactly one write behind adds them to the copy instead of dropping it; any other copy is dropped as before. Every write of a hash then also counts the hash's writes in a reserved `_version_` field, in the write's own transaction. Turn it on once every node that writes the hashes runs this version. |
| `RepeatInvalidationAfter` | `TimeSpan?` | `null` | Per-provider | On Redis Active-Active, a node drops its local copy of a key again this long after another node invalidated it, as well as at once, so a copy refilled from a replica that had not yet received the write is dropped and read again. Set it above the replication lag, for example 1 s. It costs one extra Redis read per remote invalidation. Zero and negative values are rejected. |
| `PeerFieldUpdateMaxFields` | `int` | `16` | Per-provider | The most fields a write may carry to the other nodes; a write of more is dropped by them. |
| `PeerFieldUpdateMaxBytes` | `int` | `1024` | Per-provider | The most bytes the names and serialized values of a write's fields may add up to for the write to be carried to the other nodes. |
| `BackgroundWriteDrainTimeout` | `TimeSpan` | `00:00:05` | Per-provider | How long disposing the cache waits for background writes still running before it cancels them. `Timeout.InfiniteTimeSpan` (`-00:00:00.001` in configuration) waits for them all; any other negative value cancels them at once. |
| `LocalSingleFlightEnabled` | `bool?` | `true` | Per-provider | Callers of one process share one generator run per key: the first runs it and the rest join it. |
| `LocalSingleFlightTimeout` | `TimeSpan?` | `00:00:00.500` | Per-provider | How long `TryAddAsync` waits for a run that holds its key before it is told it lost; `GetOrAddAsync` callers join a run without waiting on it. |
| `DistributedLockEnabled` | `bool?` | `null` | Per-provider | Acquire a distributed (Redis) lock before calling the generator; `null` = not configured. |
| `DistributedLockTimeout` | `TimeSpan?` | `00:00:00.500` | Per-provider | Max wait to acquire the distributed lock. |
| `DistributedLockExpiry` | `TimeSpan?` | `00:00:05` | Per-provider | Redis key TTL for the distributed lock (safety expiry to prevent deadlocks). |
| `DistributedLockSkipReread` | `bool?` | `null` | Per-provider | `null` = `false`. On a local miss that just read Redis and missed, a lock free at the first attempt skips the second Redis read under it: one round trip less per locked miss, but a peer's write landing within that round trip can then be generated twice. |

*Code-only seams:* `EntryFactory`, `CacheKeyStrategy`, `TopicKeyStrategy`, `SizeProvider`, `LockKeyStrategy`. `EntryFactory` is not asked for a value read from a frame with a stale window: the library's own entry carries the bounds that keep that value within its key's life on the monotonic clock (see [Fail-safe](../how-to/resilience.md#fail-safe)).

---

## Caching:Redis (RedisCacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enable/disable the standalone Redis cache provider. |
| `DefaultExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Default TTL when no per-call or per-policy expiration is set. `null` means *inherit*, which resolves to `CachePolicy.DefaultDistributedExpiration` (1 h) — it does **not** mean "never expire". For unbounded entries set `TimeSpan.MaxValue`. |
| `KeyPrefix` | `string` | `""` | Per-provider | Fallback for the prefix your `IRedisConnector`'s `IDatabase` prepends to every key, typically via `WithKeyPrefix`. The library reads that prefix from the connector's database itself, through StackExchange.Redis's own wrapper or a one-off `ECHO`, and uses this value only when neither answers. A connector that hides the wrapper behind a decorator and cannot run `ECHO` (an ACL that denies it, for instance) must still mirror its prefix here. When the `ECHO` answers with no prefix and this value is set, this value is used, with a warning, since a decorator may send `ECHO` past its own prefixing. When the probe fails three times, this value is used until the process restarts, with a warning. A connector prefix that is not UTF-8 or holds a SCAN glob character (`*`, `?`, `[`, `]`, `\`) is skipped for stream discovery with a warning, and this value is used there instead. A value here holding one of those glob characters is skipped for discovery the same way, and no prefix is assumed there, since `*` or `?` would widen the maintainer's SCAN to other keyspaces. Multi-key calls group keys by slot with the skipped prefix all the same, since it is what the server receives. Each skipped prefix, and a value that disagrees with the connector's, is logged once. The prefix is what the stream maintainer scans for and strips from raw SCAN results, and what multi-key calls hash with to group keys by Redis Cluster slot, so a hash tag in it keeps a batch one command. The shipped `RedisConnector` prepends nothing. A tag in the prefix takes precedence over the per-key tag `ShardKeyEnabled` adds. |
| `ConnectionMonitorEnabled` | `bool?` | `null` | Per-provider | `null` = inherit from `CacheOptions.ConnectionMonitorEnabled`. |
| `CacheNullValues` | `bool` | `false` | Per-provider | Persist `null`/empty factory returns as sentinels to suppress thundering-herd on missing keys. |
| `KeyReadTelemetryEnabled` | `bool` | `false` | Per-provider | Opt-in per-key read attribution: each read emits a `Redis` dependency carrying the key in `data` (one per hash key for hash reads), with a `BatchId` shared across the operation. Off by default because raw keys are high-cardinality; the per-operation hit/miss metric is always emitted regardless. |
| `AwaitRefresh` | `bool` | `false` | Per-provider | Wait for the server to apply a refresh instead of sending `KEYEXPIRE`/`PERSIST` fire-and-forget. Off by default, keeping the round trip off the sliding-expiration path, which runs on every read of a sliding entry. While off, a refresh is unverifiable: `RefreshAsync` returns `false` whether it succeeded, failed or the key was absent; the reply is never seen, so a rejected command is neither logged nor retried by the resilience pipeline, and telemetry records every refresh as unsuccessful; and the new deadline is not yet in effect when the call returns. Turn it on where a lost refresh matters more than a round trip. `AddDistributedCache` sets it for its own provider. With `EntryMetadataEnabled` the refresh is a script, and the first one of a node, and the first after a pause, is awaited even with this off. |
| `RemoveUnreadable` | `bool` | `true` | Per-provider | Delete a string value whose format header no registered serializer owns, after counting it as unreadable. Off, the read is still a counted miss and the key is left in place until a write replaces it (a `GetOrAdd` runs its generator and writes over it). Off, `TryAddAsync` returns `false` and `ContainsAsync` returns `true` for such a key until it expires or a `Set` or `GetOrAdd` replaces it. Strings only: hash values are never removed. |
| `RemoveTombstone` | `TimeSpan?` | `null` | Per-provider | Off by default. When set, a remove writes a tombstone that lives this long (`SET key <tombstone> PX`, one command on the key's own slot) instead of deleting the key, and every read treats it as a miss: reads, snapshot and adopt reads, `ContainsAsync`, `TimeToLiveAsync`, `ExpireTimeAsync`, `RefreshAsync` (which returns `false` and neither persists nor extends it), `TryAddAsync` (which succeeds over it) and the format inventory. A fill after a generator does not write over a tombstone written after that generator started: the value is returned to the caller and kept nowhere. A tombstone older than the generator is replaced. The age is read on the server (the tombstone holds its own grace, and the age is that grace minus its remaining TTL), so no client clock is involved; a tombstone with no TTL, or a TTL past its grace, is of unknown age and refuses the fill, and the fill puts it back to its grace. Each tombstone carries a nonce. With `WriteStamp` off it is random. With it on it is the stamp and a counter that each cache instance keeps, so two removals by one instance never leave equal bytes, and two instances that remove in the same millisecond match once in 65,536 times. What is fenced: the value a generator makes, stored by the layered caches (including a late fail-safe store) and by the Redis-only string cache's `GetOrAdd` in every overload, where a value that was stored meanwhile is the answer. That covers replacing a stored value no serializer can read: the fill replaces only those exact bytes (a compare-and-set), and when a removal or write landed since it decides again, so a tombstone is never overwritten; after three such losses the generator's value is returned and stored nowhere. Not fenced: hash caches (still deleted), an explicit `Set`, `TryAdd` and `SetIfChanged`, which are the caller's own writes and treat a removed key as absent, and a generator that runs longer than the grace, because the tombstone is gone by then. Set it to the longest generator time (for example `00:00:30`); it must be positive and the same on every node that shares the keys. Cost: a removed key stays in Redis for this long, about thirty bytes, and a removal of many keys writes one tombstone each. The tombstone starts with the reserved header byte `0x0F`, which no value serializer may claim (see [format ids](format-ids.md)). Rollout: a node that does not set the option reads a tombstone as a miss, counts nothing and deletes nothing, but a fill on that node writes over it, so set the option on every node before relying on it. An eviction policy that evicts keys with a TTL (`volatile-*`, `allkeys-*`) can drop a tombstone, which then fences nothing, and so can a failover to a replica that had not yet received it. A refresh never persists, extends or shortens a tombstone: with scripts it is one script, and without them a transaction that commits only while the key still holds what the refresh inspected (a long value is checked by its length, so it is not read in full), so a removal in between is left as it was; a refresh that finds a tombstone without its grace puts it back, whether or not `AwaitRefresh` is on. A custom serializer proxy must not write a value that starts with `0x0F`. |
| `WriteStamp` | `bool` | `false` | Per-provider | Off by default. Writes the node's clock, in Unix milliseconds, into each string entry's frame (8 bytes, or 11 where no frame was needed) and into each removal's tombstone, so a later replay of a write that missed the shared tier can tell a newer write or removal from an older one. Needs `EntryMetadataEnabled`, `RemoveTombstone` and a `FormatNegotiation.Mode` other than `Force`, or the build throws. Stamps are written only while every node on the node list advertises `frame-stamp` and this node's clock is known to be within one second of the server's, taken from the server time the node list reads already return; otherwise the entry is written without one, which the node logs once. A set is stamped as it is stored, and a get-or-add or a fill when its generator started, the moment the value was read from its origin. The gate is asked again when the write is sent, so a stamp is dropped from a write that a node without the reader joined while it waited to be retried. A step of the clock after a sample counts against the one second, and stamping stops until the next sample. A node advertises `frame-stamp` whether or not the option is on. A batch asks the gate once. A copy that the instance move writes carries no stamp. With the option on every string value is a frame, so `MigrateOnRead` skips them. Every node that shares the keys must run this build or later: an older build reads a stamped entry as an unreadable value, which is a miss on every read and, with a serializer registry and `RemoveUnreadable`, a delete, so a rollback is a cold cache. To roll back, turn the option off, wait out the longest TTL, then roll back. |
| `EntryMetadataEnabled` | `bool` | `false` | Per-provider | Lets this node write entry frames and refresh through a server-side script. A value is framed under a policy with `FailSafeDistributedEnabled` or when it carries conditional refresh validators. With `FrameClock` set to `Client` every value without a stale window is framed too, with the key's deadline. Frames are written only while every node the transport shows advertises `frame1` and `UpgradeHold` has passed (see [Entry frames](../concepts.md#entry-frames)). Reading frames needs no option: every node from 3.2.0 unwraps them. With the option on, every `RefreshAsync` is one script, whatever `ReadScriptsEnabled` says, so the Redis user needs `EVAL` with `GETRANGE`, `STRLEN`, `SET`, `PEXPIRE` and `PERSIST`, and `SETRANGE` to refresh a value that carries its deadline. Without the `SETRANGE` grant a refresh still changes the TTL, the deadline stays old, and an entry read after that deadline costs a second round trip for one `PTTL`. A server that refuses the script makes `RefreshAsync` answer `false` for five minutes at a time, with one warning. The first refresh of a node, and the first after each pause, waits for the script's answer even with `AwaitRefresh` off, which costs its caller one round trip. A get-or-add with an explicit expiration reads one more timestamp, on a hit too; the limits of the write clock are in [Fail-safe from the Redis copy](../how-to/resilience.md#fail-safe-from-the-redis-copy). Turn it on only after the rollout steps there, and off only after the rollback steps. Refused on the router's stack. |
| `HashFieldBatchSize` | `int` | `1000` | Per-provider | Fields of one hash a single Redis command carries. Writes, subset reads, and `RemoveFieldsAsync` calls split larger requests across commands. A subset read counts the tag toward the limit. At a limit of 1, each subset read command carries two fields, the requested field and the tag. A hash with more than ten times the limit is read by `HSCAN` pages. |
| `ReadScriptsEnabled` | `bool` | `true` | Per-provider | On Redis 7 and later a value and its expiration are read with one `EVAL_RO` script (a batch read runs one script for all its keys), which allocates less and sends fewer commands than the pipelined `GET` and `PTTL` pair. The connection's user then needs `EVAL_RO`/`EVALSHA_RO` (ACL category `@scripting`). Set to `false` to read with that pair (one round trip, no transaction); the pair is not atomic, so a key that expires between the two reads as a value without a TTL. If the server replies to the first script with an error (a timeout, a lost connection or a transient reply such as `LOADING` does not count), or later refuses one (`NOPERM`, or a disabled or renamed command), reads switch to the `GET`/`PTTL` pair for good with one warning per cache instance, so a server or proxy that cannot run Lua never turns reads into misses. Before Redis 7 no read script is sent. A `GetOrAdd` miss fill is one script (`EVAL`/`EVALSHA`) per key, on Redis 6 too, and falls back to `SET NX` on the same refusal rule. Command statistics show `EVAL_RO` instead of `GET`/`PTTL`. A rewrite of a value read in another format (`Serializer.MigrateOnRead`) sends a script only when this is on, and a transaction otherwise; unlike a read, which needs Redis 7 and `EVAL_RO`, that script needs write-capable `EVAL` and `EVALSHA` and runs on Redis 6 too, and a refusal moves rewrites to the transaction for good. |
| `FrameClock` | `FrameClock` | `Server` | Per-provider | Whose clock judges an entry frame: a frame with a stale window when a value is read (`GetAsync`, `GetOrAddAsync`), and the key's deadline in the value when an entry is read. `Server` reads the key's TTL in the same step (a read script, or a transaction of `GET` and `PTTL`), so a frame ends at the earlier of its own expiration and the key's deadline less its window. `Client` sends one `GET` with no `PTTL` and judges the frame by its own expiration against this node's UTC clock. The frame's expiration was written by another node's clock, so skew moves the end of the frame: a reader behind the writer serves a value up to the skew past its expiration, and never past the key's TTL, which is at most the stale window later; a reader ahead misses that early. A `GET` answered just before the key ends can arrive after it, so a frame can be served for up to one round trip plus the skew after its key has expired, never past the frame's own expiration. A windowed frame whose expiration is the Never sentinel is a miss; one with a finite expiration on a key without a TTL (after `PERSIST`) is served until its own expiration, where `Server` misses it. A `Client` read goes to the primary only (`DemandMaster`), so it fails while the primary is unreachable and never reads a replica. With `ReadFrom` set to `Replica` the option is ignored, with one warning at startup, and the read keeps the server's clock. A get-or-add and a get-or-add result call of one key share one run under either clock, and a call that joins takes the verdict of the run's read. The router's stack refuses `Client`. `ContainsAsync`, the TTL commands and batch value reads keep the server's clock, and so does a single-key `GetAsync` under `FailSafeAllowStaleReads`, which reads the entry. A value read of a Redis-only cache is unchanged: it serves a value without a stale window while its key exists. Reads that return the expiration (`GetCacheEntryAsync`, `GetCacheEntriesAsync`, `GetOrAddResultAsync`) are entry reads, so they take the entry read below and report the deadline in the value. With `EntryMetadataEnabled` and an open frame write gate, `Client` stores the key's deadline in every value without a stale window. Each such value is 11 bytes larger. An entry read is then one `GET` (one `MGET` for a batch) with no `PTTL`, and so is the Redis read of a layered cache (`InMemoryRedis`) after a local miss. The entry's expiration is the deadline in the value, judged on the reading node's clock. A reader whose clock is behind the writer's keeps its local copy that much longer, but never longer than its own cap (`LocalExpirationOnRead`, else `LocalExpiration`, else `LocalMaxExpiration`). On an entry read, a reader ahead does not miss early: when the deadline in the value has passed on its clock, it asks the server with one `PTTL`, a second round trip after the `GET`. An entry read under a policy with a stale window, such as distributed fail-safe, keeps the anchored read under either clock, on a layered cache too. While the frame write gate is closed, an entry read stays `GET` and `PTTL`. After it opens, a value written before, or by a node on the server clock, costs a second round trip for its `PTTL` until it is written again. That cost stays for a value that is never written again: one with no TTL, a key that a key move copied, or one that nodes on the server clock keep writing. `RefreshAsync` rewrites the deadline in the value. A node with `EntryMetadataEnabled` off refreshes the TTL only, and the deadline in the value stays stale until the next write. `MigrateOnRead` leaves a framed value as it is, so under `Client` a value changes format when it is next written. See [Entry frames](../concepts.md#entry-frames). |
| `ReadFrom` | `RedisReadFrom` | `Master` | Per-provider | `Master` sends reads to the primary (`PreferMaster`); `Replica` sends them to a replica when one exists (`PreferReplica`). On Azure Redis 6 a replica round trip measured about 3 times the primary's (1.6 ms against 0.55 ms), and a replica can still hold a key the primary has already removed, so a read right after a write or an invalidation could return, or refill the entry with, stale data. With `Replica`, a key this node wrote or removed (counted from when the write completes), or heard an invalidation for through a live local entry, within `MasterReadWindow` still reads from the primary, as does every read for that window after a lost-events clear on a node holding local entries and, if more than 10,000 keys were touched within one window, every read until the window passes. A key with no local entry is not guarded against another node's write. Turn it on only to take read load off the primary. Writes and refreshes always go to the primary. |
| `MasterReadWindow` | `TimeSpan` | `00:00:01` | Per-provider | With `ReadFrom` set to `Replica`, how long a key this node wrote, removed or heard invalidated keeps reading from the master. Must be positive, and must exceed the expected replica lag: a replica that is further behind can still return the old value once the window ends. A fire-and-forget TTL write (`AwaitRefresh` off) starts the window when it is queued, not when the server applies it. Measured on a monotonic clock. Ignored with `Master`. |
| `FormatNegotiation:Mode` | `FormatNegotiationMode` | `Auto` | Per-provider | `Auto` decides which formats this node writes: a registered serializer, and events in a registered event format with `write: true` (`AddMessagePackEvents` or `AddEventFormat`), are written only while every node on the Streams or Pub/Sub transport is known to read them, whichever policy asks for a serializer (a registered policy or one built at the call site), and JSON otherwise. `Force` writes exactly what each policy configures, and the event format with `write: true`, with no node list and no decision. A node with a serializer or an event format registered advertises the formats it reads in either mode, so a `Force` node does not keep an `Auto` neighbour on JSON, unless the app has neither a Streams nor a Pub/Sub transport (see `AssumeAllNodesCanRead`), where a node neither advertises nor reads advertisements. A policy with `Write = "json"` is never affected, and neither is one on a custom `ISerializerProxy<byte[]>` (or a subclass of the default, or `RawByteSerializerProxy`): its bytes are not JSON, so there is nothing safe to fall back to, and it always writes the format the policy names, as `Force` does. See [choosing when a format is written](../concepts.md#choosing-when-a-format-is-written). For entry frames, `Force` writes them at once, with no node list. It is your word that no 3.1.x node reads the key space and that every node reads frames. |
| `FormatNegotiation:AdvertiseInterval` | `TimeSpan` | `00:00:15` | Per-provider | How often this node rewrites its advertisement (the formats it reads) in Redis, stamped with the server's clock. Every node judges the others' advertisements by its own settings, so set `AdvertiseInterval`, `ViewInterval` and `LivenessWindow` alike across the fleet. An advertisement counts for `LivenessWindow` plus two of these, so it outlives the consumer group of a node that crashed. Must be positive. |
| `FormatNegotiation:ViewInterval` | `TimeSpan` | `00:00:15` | Per-provider | How often this node reads the advertisements and the Streams consumer groups; it advertises first, on the same tick. Must be positive. |
| `FormatNegotiation:LivenessWindow` | `TimeSpan` | `00:02:00` | Per-provider | A consumer group no advertisement accounts for (a node before 3.2) counts as a live node, and blocks the switch, while its consumer read within this window. A group no consumer ever read from counts as nobody. An advertisement accounts for its group only if it is at least as fresh as the group's last read (within two `AdvertiseInterval`s), so a node restarted under the same id is not hidden by its previous run's advertisement. Must be positive. |
| `FormatNegotiation:UpgradeHold` | `TimeSpan` | `01:00:00` | Per-provider | How long every node must have been accounted for before a format is written, counted from the last time a node joined or restarted (a node that leaves never restarts it). Zero switches at once; negative is rejected. A shorter hold switches sooner, but if the app is rolled back after it, nodes that cannot read the format miss and rewrite values as JSON, never a wrong value. A longer one means an app rolled back within it never wrote the format, so the older nodes see no misses. A node that cannot read the format stops the writes at once, whatever the hold. A node list that fails to read (other than a group that vanished mid-read) restarts the hold. |
| `FormatNegotiation:MaxViewAge` | `TimeSpan` | `00:02:00` | Per-provider | While Redis cannot be read, the last decision stands for this long since the last good read, then values are written as JSON; a decision older than this is never used, even if a read hangs. After an outage shorter than this, the decision is also kept for two `AdvertiseInterval`s of successful ticks, so peers can advertise again, unless an advertisement says a node cannot read the format. Must be positive. |
| `FormatNegotiation:AssumeAllNodesCanRead` | `bool` | `false` | Per-provider | Attests that the nodes that say nothing read the desired formats: a live Streams consumer group with no advertisement, a Pub/Sub subscriber no advertisement accounts for (a pattern subscriber included, which `PUBSUB NUMPAT` counts for the whole server, other apps' too), a Pub/Sub deployment where `PUBSUB NUMSUB` is refused, and, for an app with `BroadcastEnabled` off, with neither a Streams nor a Pub/Sub topic, or with no Redis connection, the nodes it cannot see at all. For an app that can list its peers, an advertisement that lacks the format still stops the writes. Without a Streams or Pub/Sub transport the node neither advertises nor reads advertisements, so nothing can stop the switch once `UpgradeHold` has passed, counted from the first decision. Without the setting such an app writes JSON. For entry frames it covers only what the transport cannot show (an incomplete view, subscribers that cannot be counted, no transport); a node the transport shows that advertises nothing, such as a 3.1.x node, or advertises without `frame1`, keeps frames back whatever this says. The word means that every node reads frames. |

*Code-only seams:* `EntryFactory`, `CacheKeyStrategy`, `RedisKeyStrategyFactory`. `EntryFactory` is not asked for a value read from a frame with a stale window: the library's own entry carries the bounds that keep that value within its key's life on the monotonic clock (see [Fail-safe](../how-to/resilience.md#fail-safe)).

---

## Caching:InMemory (InMemoryCacheOptions)

> The 1.x aliases `PrimaryMaxExpiration`, `PrimaryMaxExpirationDisconnected` and `UsePrimaryOnlyWhenDisconnected` were removed in 2.0. A section that still carries one fails `AddMemory` at startup; rename to the `Local*` keys below. See [Upgrading to 2.0](../upgrade-to-2.0.md#configuration-keys).

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enable/disable the in-memory-only cache provider. |
| `DefaultExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Default TTL when no per-call or per-policy expiration is set. `null` means *inherit*, which resolves to `CachePolicy.DefaultDistributedExpiration` (1 h) — it does **not** mean "never expire". For unbounded entries set `TimeSpan.MaxValue`. |
| `Timeout` | `TimeSpan` | `00:00:01` | Per-provider | Max wait for a cache operation before giving up. |
| `TrackStatistics` | `bool` | `false` | Per-provider | Emit hit/miss/eviction counters via the telemetry provider. |
| `StatisticsFlushInterval` | `TimeSpan` | `00:01:00` | Per-provider | How often statistics are flushed to the telemetry sink. |
| `BroadcastEnable` | `bool` | `false` | Per-provider | Enable broadcast invalidation for this in-memory cache instance. |
| `Topic` | `string?` | `null` | Per-provider | Topic name for invalidation broadcasts; `null` = use `CacheOptions.DefaultTopic`. |
| `LocalMaxExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Cap on in-memory TTL; `null` = no cap (falls back to the resolved `DefaultExpiration`). |
| `ConnectionMonitorEnabled` | `bool?` | `null` | Per-provider | Applies only when broadcast runs over Redis: `null` = inherit from `CacheOptions.ConnectionMonitorEnabled`; off turns off `UseLocalOnlyWhenDisconnected` and `ClearLocalOnReconnect` too. Inert otherwise. |
| `CacheNullValues` | `bool` | `false` | Per-provider | Persist `null`/empty factory returns as sentinels. |
| `ConnectionMonitorPeriod` | `TimeSpan?` | `00:00:05` | Per-provider | Applies only when broadcast runs over Redis: how often the monitor polls the broadcast connection while it reads as down. Inert otherwise. |
| `SizeLimit` | `long?` | `null` | Per-provider | Max bytes for the in-memory store; `null` = unlimited. |
| `CompactionPercentage` | `double?` | `null` | Per-provider | Fraction of `SizeLimit` to free when the limit is hit; `null` = runtime default (0.05). |
| `UseLocalOnlyWhenDisconnected` | `bool?` | `null` | Per-provider | Applies only when broadcast runs over Redis: `null` = `true`, keep serving L1 while the broadcast connection is down. Inert otherwise. |
| `ClearLocalOnReconnect` | `bool?` | `null` | Per-provider | Applies only when broadcast runs over `RedisPubSub`: `null` = `true`, clear L1 once the broadcast connection recovers, since invalidations sent meanwhile were missed. Inert otherwise. |
| `LocalMaxExpirationDisconnected` | `TimeSpan?` | `00:00:30` | Per-provider | Applies only when broadcast runs over Redis: the L1 lifetime cap for values written while the broadcast connection is down. Inert otherwise. |
| `LocalSingleFlightEnabled` | `bool?` | `true` | Per-provider | Callers of one process share one generator run per key: the first runs it and the rest join it. |
| `LocalSingleFlightTimeout` | `TimeSpan?` | `00:00:00.500` | Per-provider | How long `TryAddAsync` waits for a run that holds its key before it is told it lost; `GetOrAddAsync` callers join a run without waiting on it. |
| `DistributedLockEnabled` | `bool?` | `null` | Per-provider | Inert for this provider; present to satisfy `IMultilayerCacheOptions`. Startup validation still applies. |
| `DistributedLockTimeout` | `TimeSpan?` | `null` | Per-provider | Inert for this provider; present to satisfy `IMultilayerCacheOptions`. |
| `DistributedLockExpiry` | `TimeSpan?` | `null` | Per-provider | Inert for this provider; present to satisfy `IMultilayerCacheOptions`. |
| `DistributedLockSkipReread` | `bool?` | `null` | Per-provider | Inert for this provider; present to satisfy `IMultilayerCacheOptions`. |

*Code-only seams:* `EntryFactory`, `CacheKeyStrategy`, `TopicKeyStrategy`, `SizeProvider`, `LockKeyStrategy`.

---

## Router key move

These settings belong under `KeyMove` in the section passed to `AddCachingRouter`; the `InstanceMove:` rows belong directly in that section. Use `TimeSpan` strings such as `00:00:30`. The router validates the settings at startup and reads changes on restart.

| Key | Default | Valid values and effect |
|---|---|---|
| `KeyMove:AckStableWindow` | `00:02:00` | Positive duration. Every node must acknowledge Preparing and the node view must stay unchanged for this window before the leader steps directly into Copying. |
| `KeyMove:CloseDelay` | Longest registered `MaxSourceTtl` in the group, capped at 7 days. Uses 7 days if a source TTL is unknown. | Positive duration. How long the group stays Copied before Close, giving old in-place values time to expire. |
| `KeyMove:ClockSkewBound` | `00:00:02` | Positive duration, or `-00:00:00.001` to turn the check off. How far a Redis server's clock may be from this node's. `start.server_preflight` blocks with `clock_skew` past it, and the node raises the same alert while a move runs. It applies to key moves and instance moves. |
| `KeyMove:CloseConfirm` | `00:02:00` | Positive duration. How long every node's flag view must stay at the closing stage or above before Close. |
| `KeyMove:EvictionPolicy` | Unset | The `maxmemory-policy` you attest for every Redis primary, such as `noeviction` or `volatile-lru`. `start.server_preflight` uses it only when Redis gives the policy through neither `CONFIG GET` nor `INFO`, on the application connection or on the leader's admin connection. A policy Redis reports that differs blocks the start (`eviction_policy_mismatch`). An attested `allkeys-*` policy blocks it too. |
| `InstanceMove:Destination:ExpectedReplicasPerMaster` | Unset: takes `KeyMove:ExpectedReplicasPerMaster` | Whole number, 0 or more. The replicas each primary of the destination of an instance move lists. A health check only: a server that hides its replicas, or refuses `ROLE`, needs no count. See [Replicas of an instance move](../how-to/key-move.md#replicas-of-an-instance-move). |
| `InstanceMove:Source:ExpectedReplicasPerMaster` | Unset: takes `KeyMove:ExpectedReplicasPerMaster` | Whole number, 0 or more. The replicas each primary of the source of an instance move lists. A health check only: a server that hides its replicas, or refuses `ROLE`, needs no count. See [Replicas of an instance move](../how-to/key-move.md#replicas-of-an-instance-move). |
| `KeyMove:ExpectedReplicasPerMaster` | Unset | Whole number, 0 or more. The replicas each Redis primary is configured with. A key move on a standalone Redis needs it, since only the configured number tells a dropped replica from none: unset, `start.server_preflight` blocks with `replicas_unknown`. On a cluster it replaces the count read from `CLUSTER NODES`. More connected replicas than it says block the start and each later forward step (`replicas_mismatch`). The check counts the replicas connected at that moment (`ROLE`), on a cluster too, not the ones `CLUSTER NODES` lists. A replica that is down during every check goes unseen, so set the real count. |
| `KeyMove:Leftovers:LogKeyNames` | `false` | Boolean. The `standard_keys_tolerated` alert lists the first 20 tolerated key names in sorted order, as a JSON array, in the alert raised at the commit only. Names may hold personal data. |
| `KeyMove:Leftovers:MaxStandardKeys` | `0` | Whole number, 0 to 100,000. The standard keys of registered caches a key move start accepts. The cap is the larger of this and `MaxStandardPercent`. |
| `KeyMove:Leftovers:MaxStandardPercent` | `0` | 0 to 100. The same cap as a percent of the in-place keys the dry run found to copy, rounded down. |
| `KeyMove:Leftovers:RequireExpiry` | `true` | Boolean. A standard key with no TTL blocks the start even inside the cap. See [Standard keys left before the start](../how-to/key-move.md#standard-keys-left-before-the-start). |
| `KeyMove:MoverPassInterval` | `00:00:30` | 1 ms through 4,294,967,294 ms. Minimum time between the starts of two mover passes of a unit. |
| `KeyMove:MoverPollInterval` | `00:00:02` | 1 ms through 4,294,967,294 ms. How often the mover host checks state and units. |
| `KeyMove:PromotionTimeout` | `00:00:20` | Positive duration. How long a read can spend promoting one key before giving up. |

### Router key move mover pace

These settings belong under `KeyMove:Mover` in the section passed to `AddCachingRouter`. Rates count per scan unit, one per Redis primary. An instance move's mover keeps the same rates and node caps, with each group as one unit. Without `allowAdmin=true` the health is read through a script; when the server refuses that too, either move stays at the start rates and does not pause on the refused `INFO` read (the `health_admin_unavailable` alert says so; see [the key move guide](../how-to/key-move.md#claim-and-timing-options)). The router validates them at startup and reads changes live. A reload the validator refuses leaves the last valid rates in use. Each dry run reads at the starting rate in force when it begins, never ramps up, and slows on an amber reading until it ends.

| Key | Default | Valid values and effect |
|---|---|---|
| `KeyMove:Mover:StartKeysPerSecond` | `1000` | At least `0.1`, from `MinKeysPerSecond` to `MaxKeysPerSecond`. The rate a unit starts at, and the rate of the dry run and its estimate. |
| `KeyMove:Mover:StartBytesPerSecond` | `10485760` | At least `1024`, from `MinBytesPerSecond` to `MaxBytesPerSecond`. The byte rate a unit starts at. |
| `KeyMove:Mover:MinKeysPerSecond` | `1` | At least `0.1`. The floor a unit backs off to. |
| `KeyMove:Mover:MinBytesPerSecond` | `16384` | At least `1024`. The byte floor a unit backs off to. |
| `KeyMove:Mover:MaxKeysPerSecond` | `10000` | At least `0.1`. The ceiling a unit ramps up to. |
| `KeyMove:Mover:MaxBytesPerSecond` | `268435456` | At least `1024`. The byte ceiling a unit ramps up to. |
| `KeyMove:Mover:IncreaseStep` | `0.1` | Finite, not negative. The fraction a unit's rate grows by at each increase. |
| `KeyMove:Mover:IncreaseInterval` | `00:00:10` | Positive, at most 1 hour. Time between two increases while the unit moves keys and Redis stays healthy. |
| `KeyMove:Mover:GlobalKeysPerSecond` | `0`, no cap | `0`, or at least `0.1`. A cap across all units of the process. |
| `KeyMove:Mover:GlobalBytesPerSecond` | `0`, no cap | `0`, or at least `1024`. A byte cap across all units of the process. |

The health limits that make a unit back off (CPU, memory, replication lag, mover latency and timeouts) and the move windows bind from the same section, under the property names of the mover options.

### Router instance move pause

These settings belong under `KeyMove:Pause` in the router section and apply to every group of an instance move. Changes apply live, on the leader's next pass. A value out of range fails the start, and on a reload it leaves the last valid settings in use.

| Key | Default | Valid values and effect |
|---|---|---|
| `KeyMove:Pause:FailureLimit` | `3` | 1 or more. The server failures within `FailureWindow` after which the group stays on hold until an operator resumes it. |
| `KeyMove:Pause:FailureWindow` | `01:00:00` | Positive duration. The window the failures are counted in. |
| `KeyMove:Pause:ResumeSoak` | `00:05:00` | 0 or more. The quiet time after the last failure and repair before an automatic hold lifts by itself. |
| `KeyMove:Pause:HoldAlertAfter` | `00:30:00` | Positive duration. The time on an automatic hold after which the leader raises an operator alert. |
| `KeyMove:Pause:MaxReadingAge` | `00:02:00` | Positive duration. The age after which a durability reading says nothing about its side. |

## Queue caches (`UiPath.Caching.Queue`)

The queue package's `AddQueueMemory` / `AddQueueRedis` / `AddQueueInMemoryRedis` bind from the **same sections as the core providers** by default — `Caching:InMemory`, `Caching:Redis`, `Caching:InMemoryRedis` — into their own options types. A key both types declare (`Enabled`, `DefaultExpiration`, `LocalMaxExpiration`, …) therefore configures both the core cache and the set cache of that backing; keys one type lacks are ignored by the binder. Pass a section name to any of the three to bind from elsewhere — `appsettings.all.json` lists them under a `Caching:Queue` section of their own for that reason, so each set of keys is visible separately from the core provider it would otherwise share a section with. The Redis tier of the multilayer set cache reuses `RedisCacheOptions` and `RedisSetCacheOptions`, but `AddQueueInMemoryRedis` binds neither: `RedisSetCacheOptions` is bound only by an `AddQueueRedis` call, so a layout that moves it to `Caching:Queue:Redis` needs `AddQueueRedis("Queue:Redis")` alongside the multilayer registration.

### Caching:InMemory (InMemoryQueueCacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enable/disable the in-memory set cache. |
| `DefaultExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Whole-set lifetime when neither the call nor the policy names one; every add re-applies it. `null` resolves to `CachePolicy.DefaultDistributedExpiration` (1 h); `TimeSpan.MaxValue` keeps a set forever. |
| `LocalMaxExpiration` | `TimeSpan?` | `null` | Per-provider | Cap on a stored set's lifetime. `null` by default: with no backing tier `DefaultExpiration` already bounds every set. |
| `ConnectionMonitorEnabled` | `bool` | `false` | Per-provider | Inert for this provider (no backing tier); present for parity with `InMemoryRedisQueueCacheOptions`. |
| `ConnectionMonitorPeriod` | `TimeSpan?` | `00:00:05` | Per-provider | Inert for this provider. |
| `UseLocalOnlyWhenDisconnected` | `bool` | `false` | Per-provider | Inert for this provider. |
| `LocalMaxExpirationDisconnected` | `TimeSpan?` | `00:00:30` | Per-provider | Inert for this provider. |
| `TrackStatistics` | `bool` | `false` | Per-provider | Emit hit/miss/eviction counters via the telemetry provider. |
| `StatisticsFlushInterval` | `TimeSpan` | `00:01:00` | Per-provider | How often statistics are flushed to the telemetry sink. |
| `SizeLimit` | `long?` | `null` | Per-provider | Max size for the in-memory store; `null` = unlimited. |
| `CompactionPercentage` | `double?` | `null` | Per-provider | Fraction of `SizeLimit` to free when the limit is hit; `null` = runtime default (0.05). |

*Code-only seams:* `SizeProvider`.

### Caching:Redis (RedisSetCacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enable/disable the Redis set cache. |
| `ResilienceKeyName` | `string?` | `null` | Per-provider | Name of the resilience pipeline applied to destructive reads (`SPOP`), resolved via `IResiliencePipelineProvider`; `null` or empty runs them with no pipeline. The built-in `read` pipeline is refused: it abandons a call at its timeout, and an abandoned `SPOP` loses what it popped. |

Lifetimes and the connection come from `RedisCacheOptions` (`DefaultExpiration`, `ConnectionMonitorEnabled`, …), which `AddRedis` binds (`Caching:Redis` by default) whatever section `AddQueueRedis` is given.

### Caching:InMemoryRedis (InMemoryRedisQueueCacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enable/disable the multilayer set cache. |
| `DefaultExpiration` | `TimeSpan?` | `null` | Per-provider | Whole-set lifetime when neither the call nor the policy names one. A value outranks the Redis tier's `RedisCacheOptions.DefaultExpiration` for sets written through this provider, as `InMemoryRedisCacheOptions.DefaultExpiration` does for the other caches; `null` inherits the tier's default. |
| `LocalMaxExpiration` | `TimeSpan?` | `00:01:00` | Per-provider | How long a locally cached set snapshot is served before it is re-fetched from Redis. Also bounds the staleness window for mutations made on other nodes — this tier does not subscribe to broadcast invalidation. `null` = no time bound (not recommended multi-node). |
| `ConnectionMonitorEnabled` | `bool` | `false` | Per-provider | Monitor the Redis connection. Required for `UseLocalOnlyWhenDisconnected`; enabled without it, snapshots are dropped rather than served while Redis is unreachable. |
| `ConnectionMonitorPeriod` | `TimeSpan?` | `00:00:05` | Per-provider | How often the connection monitor re-evaluates a failed connection. |
| `UseLocalOnlyWhenDisconnected` | `bool` | `false` | Per-provider | Serve reads and apply mutations on the local snapshot while Redis is unreachable. Requires `ConnectionMonitorEnabled`. |
| `LocalMaxExpirationDisconnected` | `TimeSpan?` | `00:00:30` | Per-provider | Lifetime cap on local set state written while Redis is unreachable, so it dies quickly once connectivity returns. |
| `TrackStatistics` | `bool` | `false` | Per-provider | Emit hit/miss/eviction counters via the telemetry provider. |
| `StatisticsFlushInterval` | `TimeSpan` | `00:01:00` | Per-provider | How often statistics are flushed to the telemetry sink. |
| `SizeLimit` | `long?` | `null` | Per-provider | Max size for the local snapshot store; `null` = unlimited. |
| `CompactionPercentage` | `double?` | `null` | Per-provider | Fraction of `SizeLimit` to free when the limit is hit; `null` = runtime default (0.05). |

*Code-only seams:* `SizeProvider`.

---

## Key masking

Masking is a registration, not a setting: `builder.AddKeyMasking(prefixes)` or `AddKeyMasking<TPolicy>()`. Without one,
the container resolves `NullKeyMaskingPolicy` and keys are logged verbatim. There is no per-provider switch, because a
policy is asked which tier is logging and can answer differently. See
[how-to/telemetry-and-strategies.md](../how-to/telemetry-and-strategies.md#masking-keys-in-logs).

## Caching:Distributed (UiPathDistributedCacheOptions)

Registered in code via `builder.AddDistributedCache(providerName)`; the backing tier is a required
argument (`Redis` recommended, `InMemoryRedis`, or `InMemory`). The options object is passed to the
extension rather than bound from configuration.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `CacheKeyStrategy` | `ICacheKeyStrategy?` | `null` | Per registration | Composes the stored key from the caller key. Null applies `PrefixCacheKeyStrategy` with `DefaultKeyPrefix` (`"d"`); pass `new PrefixCacheKeyStrategy("d:sess")` to sub-namespace while keeping that prefix, or `DefaultCacheKeyStrategy` to opt out of prefixing entirely. Code-only seam. |
| `RedisKeyDifferentiator` | `string?` | `null` | Per registration | Fills the slot after `KeyNamespace` that the application's caches fill with a `RedisKeyspaces` value. Null uses `DefaultRedisKeyDifferentiator` (`"dh"`). Inert on the `InMemory` tier. A value matching a keyspace any registered package reserved is rejected at registration, in whichever order the two were registered, from separate `AddCaching` calls, and even with `Enabled` false: the core's `RedisKeyspaces`, and `"se"` once `AddQueueRedis` / `AddQueueInMemoryRedis` is on the builder, enabled or not. Packages declare theirs with `IServiceCollection.ReserveRedisKeyspace`. |
| `RedisKeyStrategyFactory` | `IRedisKeyStrategyFactory?` | `null` | Per registration | Builds the Redis key, receiving `RedisKeyDifferentiator`. Null inherits the application's `RedisCacheOptions.RedisKeyStrategyFactory`, keeping its `KeyNamespace`, separator and sharding conventions. Code-only seam. |
| `PolicyName` | `string?` | `null` | Per registration | Named `CachePolicy` applied to the adapter's operations; an unregistered name fails fast at startup. |
| `DefaultEntryExpiration` | `TimeSpan?` | `null` | Per registration | Expiration used when the caller supplies none. `IDistributedCache` treats absent expiration as "until removed"; unless `AllowUnboundedEntries` is set that is mapped to this value, falling back to the backing tier's `DefaultExpiration` and then to `CachePolicy.DefaultDistributedExpiration`. |
| `AllowUnboundedEntries` | `bool` | `false` | Per registration | Honor "no expiration" literally. Off by default, and now the only way to reach an unbounded entry through this adapter without naming a lifetime — an unset default resolves to `CachePolicy.DefaultDistributedExpiration` rather than to "until removed". |

Entries are stored as a Redis hash (`data`, `absexp`, `sldexp`) in a keyspace disjoint from the
application's own caches, so `Refresh` reads only the expiration metadata. Keys are always
case-sensitive regardless of `CacheOptions.KeyCasing`.

**`IBufferDistributedCache`.** The registered `IDistributedCache` also implements
[`IBufferDistributedCache`][ibdc], the buffer-based half of the same contract, so a caller reads into an
`IBufferWriter<byte>` and writes from a `ReadOnlySequence<byte>` instead of trading a fresh array per
operation. Consumers find it the way the framework's own caches expose it — a type check on the resolved
`IDistributedCache`, which is what `HybridCache` does — so nothing extra is registered and no code
changes. Both halves share one read and write path: same keyspace, same expiration and sliding, same
stored fields, so entries written through either are readable through the other and by any other client
on the conventional layout. `TryGet` reports hit and payload separately, which is the one thing the array
half cannot express: an entry stored with an empty payload is a hit that writes no bytes, where
`Get` returns an empty array for that and for a miss alike. On a write, what happens to the caller's
buffer depends on the tier: `Redis` is handed a single-segment sequence as the caller's own memory — no
array in between, since the connection copies it as the command is written and the write is awaited to
completion (see [`IMemorySerializerProxy`](../how-to/extending.md#lending-memory-imemoryserializerproxy)) —
and flattens a segmented one into a rented buffer returned after the await; the memory tiers keep what
they are handed, so there the sequence is copied into an owned array. Either way a pooled buffer is safe
to reuse the moment the call returns.

[ibdc]: https://learn.microsoft.com/dotnet/api/microsoft.extensions.caching.distributed.ibufferdistributedcache

**Keyspace separation.** A full Redis key carries three independent segments, each answering a
different question:

```
app  :  dh  :  d:  <caller key>
└─┬─┘   └┬─┘   └┬┘
  │      │      └─ CacheKey level: CacheKeyStrategy ("d:" by default)
  │      └─ RedisKeyDifferentiator — separates this cache from the application's own
  └─ CacheOptions.KeyNamespace — separates applications sharing one Redis
```

`KeyNamespace` is required and app-wide, so it is never this registration's job. `CacheKeyStrategy`
prefixes the `CacheKey` itself, so a distributed entry cannot be reached through the application's own
`ICache`/`IHashCache` with the bare caller key, and the memory tiers' in-process keyspace (keyed by
provider name plus cache key) stays separate too — neither of which a Redis-key-level segment can do.
`RedisKeyDifferentiator` and `RedisKeyStrategyFactory` separate the physical Redis keyspace, taking the
slot the application's caches fill with a `RedisKeyspaces` value. A differentiator landing on a
keyspace some package reserved — the core's own, or `"se"` from `UiPath.Caching.Queue` — is rejected at
registration, in whichever order the two were registered and even from separate `AddCaching` calls.
Because a differentiator only separates anything if the factory honors it, a second check composes a
probe key both ways and fails when the distributed key matches what the application's caches or any
reserved keyspace would produce, so a factory landing on one is rejected instead of quietly sharing
the keyspace. That one runs when the Redis-backed cache is resolved, which is startup only if
something resolves `IDistributedCache` there. It renders each reserved keyspace through the
application's factory, so it is exact for the caches and approximate for keyspaces whose owner
composes keys elsewhere, such as broadcast streams.

The cache-key strategy is applied by the adapter rather than by the backing provider's own
`ICacheOptions.CacheKeyStrategy`, which `RedisHashCache` does not consult — routing it through the
provider would make the stored key depend on which tier is configured.

> **Keys are masked in logs, verbatim in Redis.** `IDistributedCache` keys are chosen by the consumer and can be
> secrets — under ASP.NET Core session the key is the session id — so this adapter and the private tiers it builds
> mask keys in every line they write, whatever the application registered, and independently of
> `AddKeyMasking`. That covers the adapter's own two messages (a failed write at `Warning`, a no-op remove at
> `Debug`) and the backing cache's diagnostics: `MultilayerHashCache` names the `CacheKey` in five
> `LogLevel.Warning` messages (raised on inner-cache exceptions) and in several Debug/Trace ones, and
> `RedisHashCache` names the physical key in `LogLargeValueDetected` (Warning) and `LogRefreshingKey` (Trace).
> Storage is a different matter: keys stored verbatim for parity with the conventional layout appear in
> `KEYS`/`SCAN` output and RDB snapshots, so treat Redis dumps for this provider as containing session
> identifiers even though the logs no longer do.

**`Refresh` waits for the server on this provider.** `AddDistributedCache` sets
`RedisCacheOptions.AwaitRefresh` on the private provider it builds, so `IDistributedCache.Refresh` — and the
sliding extension a `Get` performs — costs a round trip but is in effect when the call returns, a rejection
reaches the log and the resilience pipeline, and telemetry reflects the real outcome. Deliberate for a
session store: a silently dropped refresh shortens the session and fire-and-forget cannot report one. The
application's own caches keep the fire-and-forget default; see `AwaitRefresh` above.

**Backing-tier caveats.** `InMemoryRedis` carries a stale-read window until backplane invalidation
lands and requires `AddInMemoryRedis` for its broadcast wiring (enforced at startup). `InMemory`
stores entries only in memory, where `InMemoryCacheOptions.LocalMaxExpiration` (1 hour by default)
caps every entry regardless of the caller's requested expiration — use it for tests and single-node
scenarios, not for long-lived entries.

---

## Caching:ResiliencePolicies (ResiliencePoliciesOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | App-wide | Enable Polly circuit-breaker and retry policies for Redis operations. |
| `DurationOfBreak` | `TimeSpan` | `00:00:10` | App-wide | How long the circuit stays open after tripping. |
| `ExceptionsAllowedBeforeBreaking` | `int` | `200` | App-wide | Minimum number of calls in the 30 s sampling window before the circuit can open; it opens when 10% or more of them fail. |
| `RequestTimeout` | `TimeSpan?` | `00:00:01` | App-wide | Per-operation timeout enforced by the Polly pipeline. The strategy is cooperative: it bounds a callback that observes the token it arms, and on this library's Redis paths the client takes no cancellation token, so the read pipeline races the callback against it and returns at the timeout, leaving the call to finish underneath. Write and custom pipelines do not, since a write can carry memory the caller reclaims on return and a custom pipeline can guard a destructive read such as `SPOP`; there it bounds nothing. |
| `DisruptionRequestTimeout` | `TimeSpan?` | `null` | Per-pipeline | Replaces `RequestTimeout` while an announced window is open, so a window the client is deliberately relaxing timeouts for is not cut short by the app's own cap. Resolved per operation, so it follows a window that opens after startup. Left `null`, the tier's own suggestion applies instead: the Redis tier offers its effective `MaintenanceRelaxedTimeout`, which is what it is relaxing its command timeouts to, so the two stay coherent without being configured twice. The Azure probe route does not widen it, since that run lasts ten minutes whatever the maintenance did. Neither the configured value nor the suggestion can shorten `RequestTimeout`. With no `IDisruptionState` registered, one timeout applies throughout. |
| `RetryCount` | `int?` | `1` | App-wide | Number of immediate retries before propagating a failure. |
| `TelemetryEnabled` | `bool` | `true` | App-wide | Emit circuit-breaker state-change events via the telemetry provider. |
| `RethrowCircuitBreakerExceptions` | `bool` | `false` | App-wide | `true` = rethrow `BrokenCircuitException` to the caller instead of swallowing it. |

---

## Policies\[\<name\>\] (CachePolicy)

Entries are keyed by string under `Caching:Policies`. `ICache<T>` and `IHashCache<T>` bind by name at construction (default key = `typeof(T).FullName`). Unregistered names fall back to `DefaultCachePolicy`.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `LocalExpiration` | `TimeSpan?` | `null` | Per-policy | L1 (in-memory) TTL cap for this policy; `null` = inherit from provider `LocalMaxExpiration`. Effective L1 TTL is `min(entry.Expiration, LocalExpiration)`. |
| `LocalExpirationDisconnected` | `TimeSpan?` | `null` | Per-policy | L1 TTL cap when L2 is disconnected; `null` = inherit from provider `LocalMaxExpirationDisconnected`. |
| `LocalExpirationOnRead` | `TimeSpan?` | `null` | Per-policy | L1 cap for a copy kept from a read of L2 (a cold read, a `GetOrAdd` found in L2, a reread after a peer's write). The copy lives for the entry's remaining L2 life, capped by this, whatever `LocalExpiration` gives a write. `TimeSpan.MaxValue` leaves only the remaining life. While L2 is disconnected the smaller of `LocalExpirationDisconnected` and this applies; with no value here the cap is `LocalExpiration`, then the provider's `LocalMaxExpiration`, so a policy that sets only `LocalExpirationDisconnected` still keeps a read copy no longer than a connected one. `null` = `LocalExpiration`. |
| `LocalJitterMaxDuration` | `TimeSpan?` | `null` | Per-policy | Max random duration added to the L1 cap (uniform in `[0, LocalJitterMaxDuration)`) each time a copy is kept while L2 is connected, writes and reads alike. A copy never outlives its entry's expiration, a zero cap stays zero, and the disconnected cap is not jittered. `JitterMaxDuration` jitters L2 only. `null` or `00:00:00` disables it. |
| `DistributedExpiration` | `TimeSpan?` | `null` | Per-policy | L2 (Redis) entry lifetime; `null` = use provider `DefaultExpiration`, and under that `CachePolicy.DefaultDistributedExpiration` (1 h). Per-call expiration arguments still take precedence. Set `TimeSpan.MaxValue` for unbounded. |
| `FactoryTimeout` | `TimeSpan?` | `null` | Per-policy | Generator timeout. On Redis-only caches, it cancels the generator's token and waits for the generator to finish. `null` = no timeout. |
| `BackgroundDistributedWrite` | `bool?` | `null` | Per-policy | `true` = single-key `SetAsync` and the fill after a `GetOrAdd` miss return after the local write, and the distributed write (and a set's event) follows. See [Background distributed writes](../concepts.md#background-distributed-writes). `null` = inherit (default off). |
| `RefreshLocalOnPeerWrite` | `bool?` | `null` | Per-policy | Keep the L1 copy on a peer's write and refresh it in the background, when a local hit has read the copy since it was stored and within its local expiration (otherwise it is dropped, so a copy nobody has read is never kept); for a named policy `null` inherits the `Default` policy (on unless it says otherwise), but a `CachePolicy` object passed directly to a call with `null` means on. Turn off for read-after-peer-write data. |
| `RefreshLocalRetryWindow` | `TimeSpan?` | `null` | Per-policy | For this long after the first peer write a held L1 copy misses, a refresh that could not settle (a peer wrote the key again, a key sharing its stripe changed under the read, the read timed out or waited past the provider `Timeout`) is read again and the copy stays served, instead of being dropped so that the next call reads Redis. The copy is served stale for at most this plus two `Timeout`s. `null` = inherit (default 100 ms); zero drops after one re-read, as before. A failed read, a key gone from Redis and a peer's removal still drop at once; a negative value is rejected at startup. |
| `JitterMaxDuration` | `TimeSpan?` | `null` | Per-policy | Max random duration added to the L2 TTL at write time (uniform in `[0, JitterMaxDuration)`); `null` or `00:00:00` disables jitter. Caller-supplied expiration is honored exactly (no jitter). |
| `RehydrateEnabled` | `bool?` | `null` | Per-policy | Master switch for proactive background refresh; `null` = inherit (default off). |
| `Rehydrate` | `RehydrateOptions?` | `null` | Per-policy | Rehydrate tuning; replaced wholesale (no per-field merge) when overriding. See [Policies\[\<name\>\].Rehydrate (RehydrateOptions)](#policiesnamerehydrate-rehydrateoptions). |
| `Lock` | `LockProfile?` | `null` | Per-policy | Per-cache lock overrides; field-level merged against the default policy. See [Policies\[\<name\>\].Lock (LockProfile)](#policiesnamelock-lockprofile). |
| `Serializer` | `SerializerPolicy?` | `null` | Per-policy | Which value serializer the policy writes with and reads; `null` = JSON. Field-level merged against the default policy. See [Policies\[\<name\>\].Serializer (SerializerPolicy)](#policiesnameserializer-serializerpolicy). |
| `FailSafeEnabled` | `bool?` | `null` | Per-policy | On `InMemory` and `InMemoryRedis`, a single-key `GetOrAdd` can return its kept copy when the generator fails or passes `FailSafeTimeout`. On Redis-only, use it with `FailSafeDistributedEnabled` and `EntryMetadataEnabled` to return a kept Redis copy after a single-key generator fails. Batch `GetOrAdd` and hash caches ignore this option. See [Fail-safe](../how-to/resilience.md#fail-safe). `null` = inherit (default off). |
| `FailSafeAllowStaleReads` | `bool?` | `null` | Per-policy | Lets single-key `GetAsync` and `GetCacheEntryAsync` return a kept expired value. Requires `FailSafeEnabled`. Redis-backed caches also need `FailSafeDistributedEnabled` and `EntryMetadataEnabled`. A layered cache needs broadcast and the same `TimeProvider` as its Redis tier. `null` = inherit (default off). See [Stale values on plain reads](../how-to/resilience.md#stale-values-on-plain-reads). |
| `FailSafeMaxStaleAge` | `TimeSpan?` | `null` | Per-policy | Maximum age of a value returned by fail-safe, counted from local expiry for a local copy and from the frame's logical expiry for a Redis copy, including on Redis-only. The write policy bounds how long the copy is kept. Each caller applies its own limit. `null` = inherit (default 1 day). Negative is rejected at startup, and so is zero when `FailSafeDistributedEnabled` is on and `FailSafeDistributedMaxStaleAge` is unset, since it would set the Redis window. |
| `FailSafeCooldown` | `TimeSpan?` | `null` | Per-policy | On `InMemory` and `InMemoryRedis`, how long misses return the kept value after a fallback without reading Redis or running the generator. Redis-only runs the generator on each miss. `null` = inherit (default 30 s). |
| `FailSafeTimeout` | `TimeSpan?` | `null` | Per-policy | On `InMemory` and `InMemoryRedis`, a soft generator timeout. When a kept copy is available, the caller gets it after this long and the generator finishes in the background. On Redis-only, `FactoryTimeout` cancels the generator's token and the caller waits for the generator to finish. `null` or zero = wait. |
| `FailSafeDistributedReadTimeout` | `TimeSpan?` | `null` | Per-policy | On `InMemoryRedis`, a soft timeout for the Redis read of a single-key `GetOrAdd` miss. When a kept copy is available, the caller stops waiting after this long and runs the generator, bounded by `FailSafeTimeout`; the kept copy is served only if the generator fails or times out. The read finishes in the background (a late hit fills the local tier). A key with no kept copy waits for the read, and so does every call with the distributed lock on. Requires `FailSafeTimeout`: the read timeout saves time only together with it, and it adds generator load during a Redis latency spike. See [Fail-safe](../how-to/resilience.md#fail-safe). `null` or zero = wait. |
| `FailSafeDistributedEnabled` | `bool?` | `null` | Per-policy | With `FailSafeEnabled`, a write keeps the value in Redis for a stale window past its expiry, and a layered cache whose generator fails and that holds nothing of its own serves that copy. A Redis-only cache checks the primary after a single-key generator fails, using one read per caller that enables fallback. Needs `FailSafeEnabled` and `EntryMetadataEnabled` on the Redis provider, and broadcast on the `InMemoryRedis` provider (a topic that resolves to the null provider counts as off); a default or named policy without them fails validation, and a policy passed at a call site ignores the option, with one warning when the cache cannot use the copy. The initial read uses one script with `ReadScriptsEnabled` and Redis 7.0 or later. Otherwise it uses `MULTI`, `GET`, `PTTL`, `EXEC` on the primary (four commands, one round trip, also with `ReadFrom` set to `Replica`). With `FrameClock` set to `Client` a value read is one `GET` instead (see `FrameClock`). A layered miss that finds an expired copy confirms it with another read on the primary: one script with `ReadScriptsEnabled` and Redis 7.0 or later, otherwise the same transaction. Where scripts do not run, both that confirmation and the Redis-only failure check need `MULTI` and `EXEC`. With `EntryMetadataEnabled` on, `RefreshAsync` answers `false` for a value stored under it, and the application writes the value again to extend it. Redis holds each key for its lifetime plus the window. See [Fail-safe from the Redis copy](../how-to/resilience.md#fail-safe-from-the-redis-copy). `null` = inherit (default off). |
| `FailSafeDistributedMaxStaleAge` | `TimeSpan?` | `null` | Per-policy | The stale window in Redis: how long past its logical expiration a value stays, in whole seconds from 1 second to 4294967295 seconds (a value outside is clamped). `null` = inherit, then `FailSafeMaxStaleAge`, then 1 day. Zero or less is rejected at startup. Each policy that keeps a window logs it at startup. The level is Information when `FailSafeDistributedMaxStaleAge` is set and Warning when it is unset. The caller's `FailSafeMaxStaleAge` still bounds what a call is served. |

---

## Policies\[\<name\>\].Rehydrate (RehydrateOptions)

Nested under a `CachePolicy` entry. Replaced wholesale when a named policy overrides it — redeclare all fields you want to keep.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Threshold` | `double` | `0.75` | Per-policy | Soft-TTL trigger fraction in `(0, 1]`. Refresh fires once the **elapsed** lifetime reaches `Threshold × Duration` (i.e. at `0.75`, refresh fires after 75% of the TTL has elapsed — 25% remaining). |
| `BaseCooldown` | `TimeSpan` | `00:00:05` | Per-policy | Minimum cooldown between consecutive refresh attempts after the trigger fires. |
| `MaxCooldown` | `TimeSpan` | `00:05:00` | Per-policy | Upper bound on the exponential-backoff cooldown after repeated refresh failures. |
| `TimeoutFraction` | `double` | `0.5` | Per-policy | Background factory timeout as a fraction of the entry's `Duration`; floored at 1 s. |
| `Name` | `string?` | `null` | Per-policy | Profile label surfaced on telemetry as the `profile` dimension. |

---

## Policies\[\<name\>\].Lock (LockProfile)

Nested under a `CachePolicy` entry. Field-level merged against the default policy's `LockProfile` — set only the fields you want to override; `null` inherits.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `LocalSingleFlightEnabled` | `bool?` | `null` | Per-policy | `null` = inherit from provider options or default policy. |
| `DistributedLockEnabled` | `bool?` | `null` | Per-policy | `null` = inherit from provider options or default policy. |
| `LocalSingleFlightTimeout` | `TimeSpan?` | `null` | Per-policy | `null` = inherit from provider options or default policy. |
| `DistributedLockTimeout` | `TimeSpan?` | `null` | Per-policy | `null` = inherit from provider options or default policy. |
| `DistributedLockExpiry` | `TimeSpan?` | `null` | Per-policy | Redis key TTL for the distributed lock; `null` = inherit from provider options or default policy. |
| `DistributedLockSkipReread` | `bool?` | `null` | Per-policy | Skip the second Redis read under a lock free at the first attempt (see the provider option); `null` = inherit from provider options or default policy. |

---

## Policies\[\<name\>\].Serializer (SerializerPolicy)

Nested under a `CachePolicy` entry. Field-level merged against the default policy's `SerializerPolicy`: set only the fields you want to override; `null` inherits. A blank name, or one that is not registered with `AddValueSerializer` (and is not `json`), fails with an `OptionsValidationException` when the policy factory is first resolved, which is on first cache use rather than at host start. The merged policy must also read what it writes: `Read` may not be empty and must include `Write`. With `FormatNegotiation:Mode` at `Auto`, the default, `Read` must also include `json`, since the writer falls back to JSON until every node reads its format; under `Force` it may leave `json` out. `AddDistributedCache` ignores `Serializer`: its own policy always writes and reads JSON, so a default `Serializer` does not stop it.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Write` | `string?` | `null` | Per-policy | A registered serializer name, or `json`; blank is rejected; `null` = inherit, and under that `json`. |
| `Read` | `string[]?` | `null` | Per-policy | The formats the policy reads, each a registered name or `json`; never empty, and including `Write`; `null` = inherit, and under that every registered format. Checked when the policies are built; a policy made at the call site is not, so an unregistered name in its list throws on each read and an empty one reads only what the policy writes. A stored value in another format is a miss that keeps the key, a string or a hash alike, and is counted under `uipath.caching.serializer.unreadable` with the format as its tag (`headerless` for bytes with no header). For a string value, an id no serializer is registered under is still removed, as before; a hash field or metadata with such an id is left in place. A hash `GetOrAdd` with `HashReplace` that found a field or metadata it could not read writes with `KeyReplace`, so the unreadable field does not survive; that includes a registered serializer that throws on the stored bytes, which is not counted under `uipath.caching.serializer.unreadable`. The format the policy writes is always readable, and so is JSON on every policy while `Auto` can write it. Under `Auto`, `Read` must include `json`, except where there is no node list to ask (no Redis connection, or a custom `ISerializerProxy<byte[]>`); `Force` may leave it out, and then every node on the shared keys needs `Force` too, since a node in `Auto` writes JSON until every node reads the format, and a `Force` node logs a warning. `_version_` and the empty marker are not serialized values and are never checked. `GetMetadataAsync` takes no policy and reads every registered format. Arrays from layered configuration merge by index, see below. |
| `MigrateOnRead` | `bool?` | `null` | Per-policy | Rewrite a value read from Redis in another format the policy reads into its `Write` format, in the background; `null` = inherit, and under that off. Upward only: nothing is rewritten while the node list holds the format back (under `Force` it never does), a policy that writes `json` rewrites nothing, and a value outside `Read` is never rewritten. A rewrite is a compare-and-set that keeps the TTL and publishes no event, and it is skipped when the value would not come out the same. Offers are limited internally (a key, or a hash field, at most once a minute, 100 a second per process, 1024 queued and 32 MiB queued, nothing over 256 KiB); there are no options for them. It does nothing for `AddDistributedCache` or an app with no serializer registered. See [migrating stored values](../concepts.md#migrating-stored-values-to-the-new-format). |

### Counting stored formats

`RedisCacheProvider.CountFormatsAsync(keyPattern, token)` takes no setting. It counts the strings and hashes whose names match a glob, derived from the key strategy of each cache and looked for under the connector's `KeyPrefix`, by the format they are stored in (`json`, a registered serializer's name, or `CacheValueFormats.UnknownName`), on every primary, one after the other, 500 keys a SCAN page. A hash is counted under each format any of its first 256 user fields is in, and empty values and other key types are not counted. See [telling when the old format is gone](../concepts.md#telling-when-the-old-format-is-gone).

**`Read` and layered configuration.** A `Read` set in code replaces the default policy's list as a whole, but .NET configuration providers merge arrays by index. With a base layer of `"Read": ["a", "b"]` and an override layer of `"Read": ["json"]`, the bound list is `["json", "b"]`, not `["json"]`. An override of `"Read": []` binds as `null`, so it inherits and the policy reads every registered format. To override safely, set every index the base layer sets (or repeat the full list), or declare `Read` in one layer only.

---

## MessagePackValueSerializerOptions (`UiPath.Caching.MessagePack`)

Passed to `AddMessagePackSerializer(name, configure)` in code; not bound from configuration. A policy selects the serializer with `Serializer.Write` set to the registered name (default `messagepack`). See [MessagePack](../how-to/extending.md#messagepack).

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `CompressionThresholdBytes` | `int` | `1024` | Per-registration | A value whose MessagePack bytes reach this size is LZ4-compressed when that makes it smaller; otherwise stored plain. `0` tries every value, `int.MaxValue` compresses none, negative throws. Written as format id `0x03` when compressed, `0x02` when not. |
| `MaxDecompressedBytes` | `int` | `67108864` | Per-registration | A compressed value claiming more than this many bytes uncompressed (64 MiB by default) is rejected on read (also any claim above 255 times its compressed size); zero or negative throws. Deserializing can allocate several times the decompressed size (up to about 8x for typed collections, more for an `object[]` of nils), so size it to available memory. It replaces `MaximumDecompressedSize` on a supplied `MessagePackSecurity`. |
| `SerializerOptions` | `MessagePackSerializerOptions?` | contractless resolver, `MessagePackSecurity.UntrustedData` | Per-registration | Replaces the default options; compression set on it is ignored. `UntrustedData` adds hash-collision-resistant comparers (same depth limit as `TrustedData`); a supplied `MessagePackSecurity.TrustedData` is switched to `UntrustedData`, so pass a custom `MessagePackSecurity` to run trusted. A key type MessagePack has no resistant comparer for (`TimeSpan`, `decimal`, tuples, custom structs) uses the default comparer instead of failing the read. |
