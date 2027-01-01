# Settings reference

Every binding-visible property on every shipped options class, with its shipped default, scope and a short note. Options set only in code, with no configuration key, are not listed. The sample [`appsettings.all.json`](../../samples/UiPath.Caching.Sample/appsettings.all.json) shows the `AddCaching` settings in one file.

The Scope column reads as follows.

- `App-wide`: set under `Caching:<section>`, applies to the whole app.
- `Per-provider`: set under a provider section (`InMemoryRedis`, `Redis`, `InMemory`).
- `Per-topic`: set inside a `Topics[]` entry under `Broadcast:RedisStreams` or `Broadcast:RedisPubSub`.
- `Per-policy`: set inside an entry under `Policies`, keyed by `typeof(T).FullName`.

Properties whose type is a delegate (`Func<...>`), `System.Type` or a non-collection interface (`ICacheKeyStrategy`, `IRedisStreamKeyStrategy` and so on) cannot bind from JSON through `ConfigurationBinder`, so the tables do not list them. Each table ends with a *Code-only seams* footnote that names them. Set them in code through the `Action<CacheOptions>` and provider-options delegates passed to `AddCaching` and the `Add<Provider>` builder methods.

---

## Caching (CacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | App-wide | Master on/off switch for the caching subsystem. |
| `TelemetryEnabled` | `bool` | `true` | App-wide | `AddOpenTelemetry()` reads it from the caching section of the configuration, so an options delegate that sets it has no effect. In code, use `AddOpenTelemetry(false)`. With `true` the call registers the built-in OpenTelemetry adapter for the `ICachingTelemetryProvider` seam. With `false`, or when caching is disabled, it registers the null provider instead. A provider that you registered first stays in both cases. Without that call or a provider of your own, the null provider is used. Instruments that do not go through the seam, such as the router's meter in `UiPath.Caching.Migration`, are not affected. |
| `BroadcastEnabled` | `bool` | `true` | App-wide | Gates the `ITopicFactory` wiring. Set it to `false` to disable all invalidation broadcasts. |
| `ShardKeyEnabled` | `bool` | `false` | App-wide | Deprecated. Wraps a brace-free cache key in a `{...}` hash tag so the key alone picks its slot. It changes which keys share a slot, not how evenly keys spread, and it cannot make a multi-key batch single-slot. |
| `AuditEnabled` | `bool` | `true` | App-wide | Log writes whose serialized size exceeds `LargeValueThreshold` bytes. |
| `DefaultCache` | `string` | `"InMemoryRedis"` | App-wide | Provider used when no explicit provider is requested. The base providers are `InMemory`, `Redis` and `InMemoryRedis`; the per-transport flavors are listed in [Flavors](../how-to/broadcast.md#flavors-of-inmemoryredis-and-inmemory). |
| `DisabledProviderFallback` | `string?` | `null` | App-wide | Provider returned when a requested provider is known but disabled or not registered. `null` or blank turns the fallback off, and such a request gets `DefaultCache`. |
| `DefaultTopic` | `string` | `"RedisStreams"` | App-wide | Topic provider used when no explicit topic is requested; values: `RedisStreams`, `RedisPubSub`. |
| `SourceUri` | `Uri?` | `urn:<machine name, lowercased>` | App-wide | Machine or pod identity embedded in cross-node sync events. Use a placeholder such as `"urn:machine1"` in configuration and override it per environment. |
| `Separator` | `char` | `':'` | App-wide | Character used to join cache key segments. |
| `KeyNamespace` | `string` | _required_ | App-wide | Short application name prefixed to every Redis key. It is required: the first Redis key throws when it is blank. `AppShortName` still binds in 4.0.0 and is removed in 4.1.x, and setting both to different values fails at startup. |
| `KeyCasing` | `CacheKeyCasing` | `Insensitive` | App-wide | Case folding applied when a key is built without an explicit mode, including every implicit `string` to `CacheKey` conversion. `Insensitive` trims and lowercases, and `Sensitive` keeps the caller's casing. |
| `LargeValueThreshold` | `int` | `20000` | App-wide | Byte threshold for audit logging: a write whose payload exceeds it is logged when `AuditEnabled` is `true`. |
| `ConnectionMonitorEnabled` | `bool` | `true` | App-wide | Enables Redis health-check polling app-wide. The provider-level `ConnectionMonitorEnabled` inherits this when it is `null`. |
| `StartupWarmUp` | `StartupWarmUpMode` | `Background` | App-wide | Whether the warm-up of the first-request code paths runs at host start. `Background` runs it after host start without delaying it, `BeforeReady` makes host start wait for it (at most 10 seconds), and `Off` skips it. |
| `DistributedLockPollInterval` | `TimeSpan` | `00:00:00.050` | App-wide | Initial wait between distributed-lock acquire retries; doubles per attempt up to `DistributedLockMaxPollInterval`. |
| `DistributedLockMaxPollInterval` | `TimeSpan` | `00:00:00.500` | App-wide | Upper bound for the exponential-backoff retry interval used by the distributed lock. |
| `Policies` | `IDictionary<string, CachePolicy>` | `{}` | App-wide | Named per-cache policies; see [Policies\[\<name\>\] (CachePolicy)](#policiesname-cachepolicy). |
| `DefaultCachePolicy` | `CachePolicy?` | `null` | App-wide | Fills gaps in each cache instance's effective default policy. Provider options (`LocalMaxExpiration`, `DefaultExpiration`, the lock fields) win per field, and the fields here fill any the provider left `null`. It is also merged into every named policy when the factory is built. See [Policies\[\<name\>\] (CachePolicy)](#policiesname-cachepolicy). |

`ShardKeyEnabled`: a key that already carries a valid tag renders the same either way, and a key whose braces form no valid tag is refused while the flag is on. Redis hashes the first `{...}` in the key, so a hash tag in `KeyPrefix` wins over the tag this flag adds. Keep braces out of `KeyNamespace`, `Separator` and the differentiator, since braces there change which span Redis hashes. Changing the flag rewrites every brace-free key, so leave it as your deployment has it. To batch across keys on a cluster, give the keys a shared hash tag yourself.

`DisabledProviderFallback`: when it is set, `CreateCache(providerName)` and `CreateHashCache(providerName)` return this provider for a known name that is disabled or not registered, and `NullCache` if the fallback is disabled too. An unknown name throws. Set it to `InMemory` so that turning Redis off degrades to the local cache. A null or blank provider name gives `DefaultCache` either way. The fallback must be a registered provider or a `KnownCacheProviderNames` value, which is checked when the factory is built.

`KeyCasing`: changing it relocates every key whose normalized spelling changes (for example a key with upper-case letters), so existing entries for those keys become unreachable and are rewritten under the new spelling. Keys that are already normalized and keys built with `CacheKey.Verbatim` stay where they are. `Verbatim` is not valid here, because it is set per key with `CacheKey.Verbatim`, and options validation rejects it. The distributed cache always uses `Sensitive` and is unaffected. The scope is the process, not the container: `CacheKey` is a struct built without access to DI, so the setting is seeded into the static `CacheKey.DefaultCasing`. Two containers with different values in one process are unsupported, and the last `AddCaching` wins for both.

`StartupWarmUp`: the warm-up runs the miss, local hit and Redis miss paths once, on a layered cache and a hash cache of its own, on reserved keys under `uipath-caching-warmup-`, so the first request does not compile them. The Redis hit and write paths, and your own value types and serializers, are still compiled by the first request. It runs in the application container only, not in named caching stacks, and only where the host starts hosted services.

The warm-up opens the Redis connection at start (see `WarmUpOnStart`), sends at most four reads and writes nothing. It skips the Redis paths when the connection does not come up. The run stops after 10 seconds and on host stop, and a failure never fails the start. A Redis user limited to key patterns needs read access to `uipath-caching-warmup-*` under the app's key prefix. Set `Off` to skip the warm-up and keep the Redis connection lazy.

*Code-only seams:* the default `ICacheFactory` and `ICachePolicyFactory` registrations are swapped through the fluent `builder.UseCacheFactory<T>()` and `builder.UseCachePolicyFactory<T>()` extensions (instance and `Func<IServiceProvider, T>` overloads also exist). Neither binds from JSON, because `ConfigurationBinder` has no string to `Type` converter. See [how-to/extending.md](../how-to/extending.md#swapping-the-default-factories) for custom factory wiring.

*Startup precompile:* with `Enabled` on, `AddCaching` starts one background thread that compiles the methods a host runs before it is ready, so host start finds most of them compiled. The thread is not started on one core or on a runtime without a JIT. Turn it off with the AppContext switch `UiPath.Caching.DisableStartupPrecompile`, either as `<RuntimeHostConfigurationOption Include="UiPath.Caching.DisableStartupPrecompile" Value="true" />` in the project file or with `AppContext.SetSwitch` before `AddCaching`.

---

## Caching:Connections:Redis (RedisConnectionOptions)

> A section that still carries `ThreadPoolSocketManager` fails `AddRedisConnection` at startup; delete the key. See [Upgrading to 2.0](../upgrade-to-2.0.md#configuration-keys).

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `ConnectionString` | `string` | _required_ | App-wide | StackExchange.Redis connection string; apps fail at startup without a valid value. Use `"localhost:6379"` as a local placeholder. |
| `ConnectionStringExtraParams` | `string?` | `null` | App-wide | Appended verbatim to `ConnectionString`; useful for Azure Redis extra parameters. |
| `ConnectTimeout` | `TimeSpan?` | `null` | Per connection | Time allowed to establish a connection. |
| `SyncTimeout` | `TimeSpan?` | `null` | Per connection | Time allowed for a synchronous command. |
| `AsyncTimeout` | `TimeSpan?` | `null` | Per connection | Time allowed for an asynchronous command. The client follows the sync timeout when async is unset. |
| `WarmUpOnStart` | `bool` | `false` | App-wide | Opens the Redis connection at host start through a hosted service, best effort (it never fails startup). With `false` the connection opens on first cache use, unless `Caching:StartupWarmUp` (default `Background`) opens it at start; set that to `Off` too for a fully lazy connection. |
| `BackOffMilliseconds` | `int` | `1000` | App-wide | ms to wait before reconnecting after a connection failure. |
| `HeartbeatConsistencyChecks` | `bool?` | `null` | App-wide | `null` = StackExchange.Redis default; `true` enables heartbeat consistency checks. |
| `HeartbeatInterval` | `TimeSpan?` | `null` | App-wide | `null` = StackExchange.Redis default; TimeSpan override for the heartbeat period. |
| `PlannedMaintenanceEnabled` | `bool` | `true` | App-wide | Tolerate planned-maintenance disconnects gracefully instead of faulting. |
| `MaintenanceNotifications` | `RedisMaintenanceNotifications?` | `null` | App-wide | Asks the server for advance notice of maintenance. `null` leaves the client's own default, `Auto` asks and connects normally if the server does not offer notices, and `Required` refuses a connection that will not deliver them. |
| `MaintenanceRelaxedTimeout` | `TimeSpan?` | `null` | App-wide | How long the client keeps command timeouts relaxed while an announced maintenance window is open. `null` derives twice the effective async timeout, or keeps the client's own default (10 s) when no command timeout is configured. |
| `MaintenanceRelaxedWindowMax` | `TimeSpan?` | `null` | App-wide | Caps a relaxed window however long the server announced the disruption would take, as a backstop for a closing notice that never arrives. `null` derives three times the effective relaxed timeout. |
| `LogConnectionFailedEvents` | `bool` | `true` | App-wide | Log `ConnectionFailed` events from the multiplexer. |
| `LogConnectionRestoredEvents` | `bool` | `true` | App-wide | Log `ConnectionRestored` events from the multiplexer. |
| `EnableHangDetection` | `bool` | `true` | App-wide | Detect hung write/read channels and emit log warnings. |
| `LastWriteIntervalThresholdMilliseconds` | `int` | `15000` | App-wide | ms since the last write before the channel is declared hung. |
| `LastReadIntervalThresholdMilliseconds` | `int` | `15000` | App-wide | ms since the last read before the channel is declared hung. |
| `DefaultVersion` | `string?` | `"6.0"` | App-wide | Redis server version hint passed to StackExchange.Redis for command compatibility. |
| `HangDetectionDueTime` | `TimeSpan?` | `null` | App-wide | Delay before the first hang-detection check; `null` is the library default of 30 s. |
| `HangDetectionPeriod` | `TimeSpan?` | `null` | App-wide | Period between hang-detection checks; `null` = library default. |
| `EnableStaleEndpointDetection` | `bool` | `true` | App-wide | Rebuilds the connection when a cluster node the multiplexer discovered has left the cluster but is still being retried (see [Redis connection self-healing](../how-to/resilience.md#redis-connection-self-healing)). It works under the default `allowAdmin=false`, and stops scanning when no refreshed node reports a cluster configuration. |
| `StaleEndpointThreshold` | `TimeSpan` | `00:01:00` | App-wide | How long a discovered endpoint must stay disconnected before its cluster membership is checked. A reconfiguration the client reports checks it five seconds later instead. A non-positive value falls back to the default. |
| `StaleEndpointScanInterval` | `TimeSpan` | `00:00:30` | App-wide | Period between stale-endpoint scans; non-positive falls back to the default. |
| `FailFastBacklogPolicy` | `bool?` | `true` | App-wide | Fails a command immediately when the connection is unavailable, instead of queuing it in the backlog until the connection's own timeout elapses. `null`, including a JSON `null`, fails fast like `true`, and only `false` restores the client's queuing default. |
| `ProfilerEnabled` | `bool` | `false` | App-wide | Enable StackExchange.Redis command profiler. |
| `ProfilerHasDefaultSession` | `bool` | `true` | App-wide | Start a default profiling session automatically at startup. |
| `ProfilerFlushInterval` | `TimeSpan` | `00:00:01` | App-wide | How often profiling data is flushed to the sink. |
| `ProfilerSessionMaxLifespan` | `TimeSpan?` | `00:01:00` | App-wide | Maximum lifetime of a profiling session before it is auto-closed. |
| `ProfilerSessionMaxChecks` | `int?` | `100` | App-wide | Maximum commands captured per profiling session before it is closed. |
| `ProfilerTrackMetricEnabled` | `bool` | `true` | App-wide | Emit profiler metrics via the telemetry provider. |
| `ProfilerCommandDenyList` | `IReadOnlyList<string>` | `[]` | App-wide | Command names the profiler leaves out of telemetry, compared without regard to case. |
| `ConnectionMultiplexerFactoryType` | `string?` | `null` | App-wide | Assembly-qualified type name of a custom `IConnectionMultiplexer` factory; `null` uses the built-in one. See [recipes/opentelemetry-multiplexer-factory.md](../recipes/opentelemetry-multiplexer-factory.md). |
| `AbortOnConnectFail` | `bool` | `false` | App-wide | `false` = retry in background; `true` = throw on first connect failure. |
| `DedicatedThreads` | `bool` | `false` | App-wide | `true` makes StackExchange.Redis read and write each interactive connection on threads it owns instead of the thread pool, so commands keep flowing when the pool is starved. It costs a reader and a writer thread per connection, and the pub/sub subscription connection stays on the thread pool. |

`MaintenanceNotifications`: notices arrive as RESP3 push notifications from Redis Enterprise and Redis Cloud, so the option needs RESP3, which is negotiated by default. Azure Managed Redis is recognised as that kind of provider, but its servers do not emit them yet, so the opt-in has no effect there. Azure Cache for Redis uses the `AzureRedisEvents` channel instead and needs no opt-in. On a server that does not emit them (Redis OSS, Valkey, Azure Managed Redis for now), `Auto` carries on and `Required` rejects the connection. Inside a multi-group (geo-redundant) connection the client does not activate the feature, so `Required` warns and connects instead of rejecting.

`MaintenanceRelaxedTimeout`: the value is rounded up to whole seconds and clamped to 1 to 600 seconds, the range the client parses. `MaintenanceRelaxedWindowMax` (3 times the value) and the time timeouts stay relaxed after a disruption completes (2 times the value) follow it unless they are set themselves.

`MaintenanceRelaxedWindowMax`: a set value is rounded up and clamped like the relaxed timeout. Nothing checks it against the timeout it caps, so a value below that timeout makes every announced window collapse to it.

`DedicatedThreads`: the option sets the StackExchange.Redis `DedicatedThreads` feature flag before the cache connects. The client reads the flag when a socket opens, so it applies to every StackExchange.Redis socket the process opens afterwards, leaves sockets already open as they are until they reconnect, and is never reset.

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
| `PollInterval` | `TimeSpan` | `00:00:00.250` | App-wide / Per-topic | Longest time between poll cycles while the notify subscription is not live, and the time between failure retries; it must be positive. Each poll wait, also at the two intervals below, is a random 80 to 100% of its interval. Setting it also makes it the live cadence unless `NotifiedPollInterval` is set. |
| `NotifiedPollInterval` | `TimeSpan?` | `null` | App-wide / Per-topic | Time between poll cycles while the notify subscription is live. `null` is 1 s, or `PollInterval` when that is set. It must be positive and at least `PollInterval`. |
| `IdlePollInterval` | `TimeSpan?` | `null` | App-wide / Per-topic | Longest time between poll cycles on a stream that stays idle while the notify subscription is live. It must be positive. `null` is 5 s when the live cadence is longer than `PollInterval`, otherwise no back-off. |
| `MinReadInterval` | `TimeSpan?` | `null` | App-wide / Per-topic | Spacing from the start of one read of the stream to the next read a doorbell causes. Each wait is a random 80 to 100% of it. From zero to the live cadence (`NotifiedPollInterval`, or its default when unset). `null` or zero reads at once. See [broadcast.md#read-spacing-minreadinterval](../how-to/broadcast.md#read-spacing-minreadinterval). |
| `ConsumerCapacity` | `int` | `2048` | App-wide / Per-topic | Bounded-channel capacity for in-process event delivery; use `-1` for unbounded. |
| `FullMode` | `BoundedChannelFullMode` | `Wait` | App-wide / Per-topic | Policy when the channel is full: `Wait`, `DropNewest`, `DropOldest`, `DropWrite`. |
| `SlowObserverThreshold` | `TimeSpan` | `00:00:00.250` | App-wide / Per-topic | Log a warning when an observer takes longer than this to process an event. |
| `ConnectionMonitorEnabled` | `bool?` | `null` | App-wide only | `null` = inherit from `CacheOptions.ConnectionMonitorEnabled`. |
| `TrackStatistics` | `bool` | `false` | App-wide only | Emit stream-level statistics via the telemetry provider. |
| `MaintainerEnabled` | `bool` | `true` | App-wide only | Run the background health maintainer that trims and quarantines stale streams. |
| `MaintainerCheckInterval` | `TimeSpan` | `00:30:00` | App-wide only | How often the maintainer checks stream health. |
| `MaintainerTrimInterval` | `TimeSpan` | `01:00:00` | App-wide only | How often the maintainer trims old entries. It should exceed `InMemoryRedis.LocalMaxExpiration` to avoid trimming entries the local tier still holds. |
| `MaintainerQuarantineInterval` | `TimeSpan` | `01:00:00` | App-wide only | Idle time before the maintainer removes a consumer group with no active consumers. |
| `MaintainerSearchPattern` | `string?` | `null` | App-wide only | Redis key glob pattern for maintainer scan; `null` = use default prefix pattern. |
| `ProfilerEnabled` | `bool` | `false` | App-wide / Per-topic | Enable per-stream Redis command profiling. |
| `EmitStreamReceivedEvent` | `bool` | `false` | App-wide / Per-topic | Emit a telemetry event for each raw stream message received. |
| `NotifyEnabled` | `bool` | `true` | App-wide / Per-topic | Pub/Sub doorbell: a `PUBLISH` after `XADD` wakes the consumer at once instead of after `PollInterval`. `false` polls only. |
| `NotifyMinInterval` | `TimeSpan?` | `null` | App-wide / Per-topic | Least time between two doorbells, from zero to 1 s; `null` is zero. A positive value holds the next doorbell until that time has passed since the last one. See [broadcast.md#doorbell-spacing-notifymininterval](../how-to/broadcast.md#doorbell-spacing-notifymininterval). |
| `NotifyChannelName` | `string` | `"notify"` | App-wide / Per-topic | Channel suffix appended to the stream key; ignored when `NotifyChannelStrategy` is set in code. |
| `NotifyShardedPubSub` | `bool` | `false` | App-wide / Per-topic | `true` = use `SPUBLISH`/`SSUBSCRIBE` (Redis 7.0+); ignored when `NotifyChannelStrategy` is set in code. |
| `NotifySubscriberTimeout` | `TimeSpan?` | `null` | App-wide / Per-topic | Resubscribe interval when `Subscribe` fails; `null` or non-positive = multiplexer timeout (5 s until the connection is up). |
| `NotifySubscriberDueTime` | `TimeSpan?` | `null` | App-wide / Per-topic | Delay before the first subscribe attempt; `null` = half of resolved `NotifySubscriberTimeout`. |
| `StreamsUnsupported` | `StreamsUnsupportedAction` | `PubSub` | App-wide only | What happens when the server does not run Streams, found by a probe once per connection or by a refused `XADD`, `XREADGROUP` or `XGROUP`. `PubSub` broadcasts over plain Pub/Sub, `Disable` turns broadcast off for the topic, and `Fail` fails host start. See [how-to/broadcast.md](../how-to/broadcast.md#when-the-server-has-no-streams). |
| `UseStreamsOnQuirkServers` | `bool` | `false` | App-wide only | `true` skips the probe check that a deleted stream loses its consumer groups, which otherwise sends Kvrocks to Pub/Sub. A switch tells subscribers once that events were lost (`MissedEventsReason.Lost`). |

`NotifyMinInterval`: keep it at zero where a stale entry is wrong (permissions, addresses that change often), because a positive value lets other nodes serve the old value for up to that long. Raise it, per topic, only where writes are steady and a few milliseconds of staleness is acceptable. At 5 ms, for example, far fewer doorbells go out. At zero, one doorbell is in flight per topic and node, and there are never more doorbells than writes.

`IdlePollInterval`: each poll that finds no doorbell and no entry of another node doubles the next wait, from `NotifiedPollInterval` up to this value. A doorbell or an entry of another node brings the wait back. A value at or below `NotifiedPollInterval` keeps one cadence. The wait stays within half of `Redis:FormatNegotiation:LivenessWindow`, so the node list keeps seeing the reader. While the doorbell is live, it is also the least time between two timed checks of the consumer group's position (`XINFO GROUPS`), on a busy stream too; while it is not live, that time is `PollInterval`.

`MinReadInterval`: keep it unset where a stale entry is wrong (permissions, addresses that change often), because this node can serve the old value for up to that long. Set it where many nodes and streams with steady writes load the Redis server with reads. It delays only the reads a doorbell causes, and adds none.

`StreamsUnsupported`: `PubSub` logs one warning and broadcasts over plain Pub/Sub, then turns broadcast off if Pub/Sub is refused too. `Disable` turns broadcast off for the topic with one warning. `Fail` fails host start when a probe within 2 s proves Streams missing, and after start leaves the topics as they are with one error. The probe is an `XGROUP CREATE ... MKSTREAM` on a throwaway key, never `INFO`. Writes in the first milliseconds on a server without Streams can return `false`.

Topic metrics carry a `Transport` tag (`streams`, `pubsub`, `off`), and each switch tracks one `Caching.Stats.TransportChanged` event with `TopicName`, `From`, `To` and `Reason`. Mixed server types in one fleet are unsupported, and stream keys left behind are not removed.

Per-topic overrides: add entries to `Topics[]` under `Broadcast:RedisStreams`. Each entry is matched case-insensitively on `Name`; only present fields override app-wide values (delta overlay). See [how-to/broadcast.md#per-topic-overrides](../how-to/broadcast.md#per-topic-overrides).

*Code-only seams:* `RedisStreamKeyStrategy`, `NotifyChannelStrategy`.

---

## Caching:Broadcast:RedisPubSub (RedisPubSubTopicOptions)

App-wide-only fields (per-topic `Topics[]` entries ignore these): `Enabled`, `ConnectionMonitorEnabled`.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | App-wide only | Enables the Redis Pub/Sub provider for the whole app; a per-topic override is ignored. Streams stays the default transport (`CacheOptions.DefaultTopic`). |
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

> A section that still carries `PrimaryMaxExpiration`, `PrimaryMaxExpirationDisconnected` or `UsePrimaryOnlyWhenDisconnected` fails `AddInMemoryRedis` at startup; rename it to the `Local*` keys below. See [Upgrading to 2.0](../upgrade-to-2.0.md#configuration-keys).

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enables this two-tier cache provider (local in-memory tier plus distributed Redis tier). |
| `DefaultExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Default TTL when no per-call or per-policy expiration is set. `null` inherits `CachePolicy.DefaultDistributedExpiration` (1 h) and does not mean "never expire"; set `TimeSpan.MaxValue` for unbounded entries. |
| `Timeout` | `TimeSpan` | `00:00:01` | Per-provider | Max wait for a cache operation before giving up and falling through. |
| `TrackStatistics` | `bool` | `false` | Per-provider | Publishes the entry count, the estimated size, hits and misses of the in-memory cache through the telemetry provider, every `StatisticsFlushInterval`. |
| `StatisticsFlushInterval` | `TimeSpan` | `00:01:00` | Per-provider | How often the statistics are published to the telemetry sink. |
| `BroadcastEnable` | `bool` | `true` | Per-provider | Publishes and consumes cross-node invalidations of the local tier for this provider; `false` keeps both tiers with no broadcast traffic. It can only narrow `CacheOptions.BroadcastEnabled`, never widen it, and its default is the opposite of `InMemoryCacheOptions.BroadcastEnable`. |
| `Topic` | `string?` | `null` | Per-provider | Topic name for local-tier invalidation broadcasts; `null` uses `CacheOptions.DefaultTopic`. |
| `LocalMaxExpiration` | `TimeSpan?` | `null` | Per-provider | Cap on the local-tier TTL while the distributed tier is connected; `null` is no cap beyond `DefaultExpiration`. A warning is logged once, when the provider is first created, if no cap is set here or in `DefaultCachePolicy.LocalExpiration`. |
| `ConnectionMonitorEnabled` | `bool?` | `null` | Per-provider | `null` = inherit from `CacheOptions.ConnectionMonitorEnabled`. |
| `CacheNullValues` | `bool` | `false` | Per-provider | Persists `null` or empty factory returns as sentinels, so repeated generator calls (a thundering herd) on missing keys stop. |
| `ConnectionMonitorPeriod` | `TimeSpan?` | `00:00:05` | Per-provider | How often the connection monitor probes Redis health. |
| `SizeLimit` | `long?` | `null` | Per-provider | Max bytes for the in-memory tier; `null` = unlimited. |
| `CompactionPercentage` | `double?` | `null` | Per-provider | Fraction of `SizeLimit` to free when the limit is hit; `null` = runtime default (0.05). |
| `UseLocalOnlyWhenDisconnected` | `bool?` | `null` | Per-provider | `null` is `true`: serve and keep local-tier entries while the distributed tier is disconnected. `false` drops the local entry and answers a miss. |
| `ClearLocalOnReconnect` | `bool?` | `null` | Per-provider | `null` is `true`: clear the local tier when a `RedisPubSub` broadcast reconnects, since invalidations published while it was down never arrived. It has no effect over `RedisStreams`, which replays missed invalidations. |
| `LocalMaxExpirationDisconnected` | `TimeSpan?` | `00:00:30` | Per-provider | Local-tier TTL cap while the distributed tier is disconnected; it limits the stale-read window. |
| `MaxBackgroundWrites` | `int` | `8192` | Per-provider | Background distributed writes (`BackgroundDistributedWrite`) in flight at once; a write that finds none free runs in the foreground. `0` turns them off. |
| `DisconnectedWriteReplayLimit` | `int` | `0` | Per-provider | How many keys the cache remembers, from the explicit sets and removals it made while the distributed tier was down or a write failed, to send them again once it answers. `0` (or less) keeps none. |
| `BatchChunkSize` | `int` | `500` | Per-provider | Keys of `RemoveManyAsync` / `SetManyAsync` put on the wire at once; the input is read in chunks of this size. |
| `BatchConcurrentChunks` | `int` | `2` | Per-provider | Chunks of a batch call in flight at once. |
| `BatchTopicInvalidationThreshold` | `int?` | `null` | Per-provider | Above this many keys (input of known size) a batch call publishes one topic-wide invalidation instead of one event per key. It drops the local tier of the topic for every cache sharing it, and nodes on an older version ignore it. |
| `PeerFieldUpdates` | `bool` | `false` | Per-provider | A small `HashReplace` write tells the other nodes which fields it wrote, and a node whose local copy of the hash is exactly one write behind adds them instead of dropping the copy. Turn it on only when every node runs 4.0.0. |
| `RepeatInvalidationAfter` | `TimeSpan?` | `null` | Per-provider | On Redis Active-Active, a node drops its local copy of a key again this long after another node invalidated it, so a copy refilled from a lagging replica is read again. Set it above the replication lag, for example 1 s; it must be positive and costs one extra Redis read per remote invalidation. An invalidation of a key with no live local entry, such as one that has expired, may schedule no second drop. |
| `PeerFieldUpdateMaxFields` | `int` | `16` | Per-provider | The most fields a write may carry to the other nodes; a write of more is dropped by them. |
| `PeerFieldUpdateMaxBytes` | `int` | `1024` | Per-provider | The most bytes the names and serialized values of a write's fields may add up to for the write to be carried to the other nodes. |
| `BackgroundWriteDrainTimeout` | `TimeSpan` | `00:00:05` | Per-provider | How long disposing the cache waits for background writes still running before it cancels them. `Timeout.InfiniteTimeSpan` (`-00:00:00.001` in configuration) waits for them all, and any other negative value cancels them at once. |
| `LocalSingleFlightEnabled` | `bool?` | `true` | Per-provider | Callers of one process share one generator run per key: the first runs it and the rest join it. |
| `LocalSingleFlightTimeout` | `TimeSpan?` | `00:00:00.500` | Per-provider | How long `TryAddAsync` waits for a run that holds its key before it is told it lost; `GetOrAddAsync` callers join a run without waiting on it. |
| `DistributedLockEnabled` | `bool?` | `null` | Per-provider | Acquire a distributed (Redis) lock before calling the generator; `null` = not configured. |
| `DistributedLockTimeout` | `TimeSpan?` | `00:00:00.500` | Per-provider | Max wait to acquire the distributed lock. |
| `DistributedLockExpiry` | `TimeSpan?` | `00:00:05` | Per-provider | Redis key TTL for the distributed lock, as a safety expiry that prevents deadlocks. |
| `DistributedLockSkipReread` | `bool?` | `null` | Per-provider | `null` is `false`. On a local miss that just read Redis and missed, a lock that is free at the first attempt skips the second Redis read, which saves one round trip per locked miss; a peer's write landing within that round trip can then be generated twice. |

`LocalMaxExpiration`: `TimeSpan.MaxValue` counts as no cap for that warning, and a named policy's own `LocalExpiration` bounds only the caches that use it.

`DisconnectedWriteReplayLimit`: the option needs `RedisCacheOptions.WriteStamp`, and the cache throws at its first build without it. A replayed set wins only when its stamp is more than 2 seconds above the stored stamp, or the key is gone, and a replayed removal writes its tombstone when the stored stamp is not newer. A stored value with no stamp is never overwritten, so a peer's newer write or removal always wins.

A later set or removal of the key, one that reaches the distributed tier included, replaces the note. Notes are taken only while every node on the node list leaves a stamped tombstone. A note older than the `RemoveTombstone` grace less the command timeout is dropped, so that grace less the timeout is also the longest outage a replay survives.

A background write (`BackgroundDistributedWrite`) that fails after the call, and a write or delete of the layered cache's migration seam (`WriteAsync`, `DeleteAsync`) that the tier did not take, are noted too. Fills (`GetOrAdd`, generators), rehydration and hash caches make no note. The router's library path takes its limit from the router's own `Redis:DisconnectedWriteReplayLimit` (see [Router](../how-to/router.md#writes-made-while-redis-is-down)). On the router, every node of the key space needs the limit, since a node without it does not read the tombstone a removal leaves.

`PeerFieldUpdates`: with the option on, every write of a hash also counts the hash's writes in a reserved `_version_` field, in the write's own transaction. A write sent in chunks takes one more round trip for it. This applies only to a layered hash cache with a broadcast topic. A copy that is not exactly one write behind is dropped as usual. A removal of fields deletes the count, and so do a `HashReplace` sent in chunks and one by a 4.0.0 node with the option off, so the next counted write drops the copies once. Nodes of 4.0.0 therefore share the hashes with the option on or off, unless one with the option off has `PipelinedHashMerges` on. Turn it on only when every node runs 4.0.0. A node before 3.1.0 does not know the field: a read of the whole hash returns `_version_` as one of its fields, or misses when the value type cannot read a number. A 3.1 node with the option off leaves the count as it was: a node that misses the event of its `HashReplace` can keep the old field until the copy expires, and a hash it removes the last field from stays with only the count, so reads miss and no fill is stored until the key expires.

*Code-only seams:* `EntryFactory`, `CacheKeyStrategy`, `TopicKeyStrategy`, `SizeProvider`, `LockKeyStrategy`. `EntryFactory` is not asked for a value read from a frame with a stale window: the library's own entry carries the bounds that keep that value within its key's life on the monotonic clock (see [Fail-safe](../how-to/resilience.md#fail-safe)).

---

## Caching:Redis (RedisCacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enables the standalone Redis cache provider. |
| `DefaultExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Default TTL when no per-call or per-policy expiration is set. `null` inherits `CachePolicy.DefaultDistributedExpiration` (1 h) and does not mean "never expire"; set `TimeSpan.MaxValue` for unbounded entries. |
| `KeyPrefix` | `string` | `""` | Per-provider | Fallback for the prefix your `IRedisConnector`'s `IDatabase` prepends to every key, typically through `WithKeyPrefix`. The library reads that prefix from the connector itself and uses this value only when it cannot. |
| `ConnectionMonitorEnabled` | `bool?` | `null` | Per-provider | `null` = inherit from `CacheOptions.ConnectionMonitorEnabled`. |
| `CacheNullValues` | `bool` | `false` | Per-provider | Persists `null` or empty factory returns as sentinels, so repeated generator calls (a thundering herd) on missing keys stop. |
| `KeyReadTelemetryEnabled` | `bool` | `false` | Per-provider | Opt-in per-key read attribution: each read emits a `Redis` dependency carrying the key in `data` (one per hash key for hash reads), with a `BatchId` shared across the operation. It is off by default because raw keys are high-cardinality, and the per-operation hit/miss metric is always emitted. |
| `AwaitRefresh` | `bool` | `false` | Per-provider | Waits for the server to apply a refresh instead of sending the expire or persist command fire-and-forget, which keeps a round trip off the sliding-expiration path. Turn it on where a lost refresh matters more than a round trip; `AddDistributedCache` sets it for its own provider. |
| `RemoveUnreadable` | `bool` | `true` | Per-provider | Deletes a string value whose format header no registered serializer owns, after counting it as unreadable. It acts only when at least one serializer is registered. Hash values are never removed. |
| `RemoveTombstone` | `TimeSpan?` | `null` | Per-provider | Off when `null`. When set, a remove writes a tombstone that lives this long instead of deleting the key, and every read treats it as a miss. Set it to the longest generator time (for example `00:00:30`); it must be positive and the same on every node that shares the keys. |
| `WriteStamp` | `bool` | `false` | Per-provider | Writes the node's clock, in Unix milliseconds, into each string entry's frame and each removal's tombstone, so a later replay of a write that missed the distributed tier can tell a newer write or removal from an older one. It needs `EntryMetadataEnabled`, `RemoveTombstone` and a `FormatNegotiation:Mode` other than `Force`, or the build throws. |
| `EntryMetadataEnabled` | `bool` | `false` | Per-provider | Lets this node write entry frames and refresh through a server-side script. A value is framed under a policy with `FailSafeDistributedEnabled`, or when it carries conditional refresh validators. |
| `DisconnectedWriteReplayLimit` | `int` | `0` | Per-provider | How many keys the Redis-only cache remembers of the sets and removals the router's library path made while Redis was down, to send them again once it is back. `0` (or less) keeps none. |
| `HashFieldBatchSize` | `int` | `1000` | Per-provider | Fields of one hash that a single Redis command carries; larger writes, subset reads and `RemoveFieldsAsync` calls are split across commands. A subset read counts the tag toward the limit, and a removal counts `_version_`, so at a limit of 1 each of their commands carries two fields. A hash with more than ten times this limit is read by `HSCAN` pages from a node's second read of it on (Redis 7 and later, with `ReadScriptsEnabled`). |
| `PipelinedHashMerges` | `bool` | `false` | Per-provider | Sends a `HashReplace` write that carries an expiration as one `HSET` and one `PEXPIRE` in a pipeline, with no transaction around them: two commands in place of five. A layered cache that holds a copy of the hash sends one `EXISTS` ahead of them, as it does in the transaction. The commands are not atomic, and the write leaves the `_tags_` and `_version_` fields as they are, so keep it off for a hash cache that a router or a key move serves, and where another node counts the writes of the same hashes (`PeerFieldUpdates`). See [Pipelined merges](../how-to/hash-cache.md#pipelined-merges). |
| `ScriptedHashMerges` | `bool` | `false` | Per-provider | Sends a `HashReplace` write as one script in place of the transaction: the fields, the `_tags_` and `_version_` fields off and the expiry, applied together or not at all. One command in place of five. The connection's user needs `EVAL` and `EVALSHA` with `HSET`, `HDEL`, `PEXPIRE` and `PERSIST`; a server that refuses the script gets the transaction from then on, with one warning. A merge into a key of another type fails and changes nothing. See [Scripted merges](../how-to/hash-cache.md#scripted-merges). |
| `ReadScriptsEnabled` | `bool` | `true` | Per-provider | On Redis 7 and later, reads a value and its expiration with one `EVAL_RO` script (one for all keys of a batch read) instead of a pipelined `GET` and `PTTL` pair. A whole hash is read with a pipelined `PTTL` and `HGETALL`, and with a script only when it is too large for one command (see `HashFieldBatchSize`). The connection's user then needs `EVAL_RO` and `EVALSHA_RO` (ACL category `@scripting`). |
| `FrameClock` | `FrameClock` | `Server` | Per-provider | Whose clock judges an entry frame. `Server` reads the key's TTL in the same step as the value, and `Client` sends one `GET` and judges the frame by its own expiration against this node's UTC clock. |
| `ReadFrom` | `RedisReadFrom` | `Master` | Per-provider | `Master` sends reads to the primary, and `Replica` sends them to a replica when one exists. Writes and refreshes always go to the primary. Turn `Replica` on only to take read load off the primary. |
| `MasterReadWindow` | `TimeSpan` | `00:00:01` | Per-provider | With `ReadFrom` set to `Replica`, how long a key this node wrote, removed or heard invalidated through a live local entry keeps reading from the primary; it is ignored with `Master`. An invalidation of a key whose local entry has expired may not start it. It must be positive and exceed the expected replica lag, since a replica that is further behind can still return the old value once the window ends. |
| `FormatNegotiation:Mode` | `FormatNegotiationMode` | `Auto` | Per-provider | Decides which formats this node writes. `Auto` writes a registered serializer, or an event in a registered event format with `write: true`, only while every node on the transport is known to read it, and JSON otherwise. `Force` writes exactly what each policy configures, with no node list and no decision. |
| `FormatNegotiation:AdvertiseInterval` | `TimeSpan` | `00:00:15` | Per-provider | How often this node rewrites its advertisement (the formats it reads) in Redis, stamped with the server's clock. Set `AdvertiseInterval`, `ViewInterval` and `LivenessWindow` alike across the fleet, because every node judges the others' advertisements by its own settings. It must be positive. |
| `FormatNegotiation:ViewInterval` | `TimeSpan` | `00:00:15` | Per-provider | How often this node reads the advertisements and the Streams consumer groups; it advertises first, on the same tick. It must be positive. |
| `FormatNegotiation:LivenessWindow` | `TimeSpan` | `00:02:00` | Per-provider | How long a consumer group that no advertisement accounts for (a node before 4.0) counts as a live node, and blocks the switch, after its consumer last read. It must be positive. |
| `FormatNegotiation:UpgradeHold` | `TimeSpan` | `01:00:00` | Per-provider | How long every node must have been accounted for before a format is written, counted from the last time a node joined or restarted. Zero switches at once, and a negative value is rejected. |
| `FormatNegotiation:MaxViewAge` | `TimeSpan` | `00:02:00` | Per-provider | While Redis cannot be read, the last decision stands for this long since the last good read, and then values are written as JSON. It must be positive. |
| `FormatNegotiation:AssumeAllNodesCanRead` | `bool` | `false` | Per-provider | Attests that the nodes that say nothing, such as a Streams consumer group or a Pub/Sub subscriber with no advertisement, read the desired formats. For an app that can list its peers, an advertisement that lacks the format still stops the writes. |

`KeyPrefix`: set it only when the connector hides its prefixing wrapper behind a decorator and cannot run `ECHO` (an ACL that denies it, for instance), so that the value mirrors the connector's prefix. When the `ECHO` answers with no prefix and this value is set, this value is used, with a warning. When the probe fails three times, this value is used until the process restarts, with a warning. The shipped `RedisConnector` prepends nothing. A tag in the prefix takes precedence over the per-key tag `ShardKeyEnabled` adds.

The prefix is what the stream maintainer scans for and strips from raw `SCAN` results, and what multi-key calls hash with to group keys by Redis Cluster slot, so a hash tag in it keeps a batch to one command. A connector prefix that is not UTF-8 or holds a `SCAN` glob character (`*`, `?`, `[`, `]`, `\`) is skipped for stream discovery with a warning, and this value is used there instead.

A value here holding one of those characters is skipped for discovery the same way, with no prefix assumed, since `*` or `?` would widen the maintainer's `SCAN` to other keyspaces. Multi-key calls still group keys by slot with a skipped prefix, since it is what the server receives. Each skipped prefix, and a value that disagrees with the connector's, is logged once.

`AwaitRefresh`: while it is off, a refresh cannot be verified. `RefreshAsync` returns `false` whether the refresh succeeded, failed or the key was absent, a rejected command is neither logged nor retried by the resilience pipeline, telemetry records every refresh as unsuccessful, and the new deadline is not yet in effect when the call returns. With `EntryMetadataEnabled` the refresh is a script, and the first one of a node, and the first after a pause, is awaited even with this off.

`RemoveUnreadable`: off, the read is still a counted miss and the key stays in place until a write replaces it (a `GetOrAdd` runs its generator and writes over it). Also off, `TryAddAsync` returns `false` and `ContainsAsync` returns `true` for such a key until it expires or a `Set` or `GetOrAdd` replaces it.

`RemoveTombstone`: a tombstone keeps a slow generator from writing a value back over a key that was removed while it ran. A fill after a generator does not write over a tombstone written after that generator started: the value is returned to the caller and kept nowhere. This covers the values the layered caches store (a late fail-safe store included) and the Redis-only string cache's `GetOrAdd` in every overload. `RefreshAsync` returns `false` for a tombstone and neither persists nor extends it, and `TryAddAsync` succeeds over it.

The tombstone does not cover hash caches (still deleted), an explicit `Set`, `TryAdd` and `SetIfChanged`, which are the caller's own writes and treat a removed key as absent, or a generator that runs longer than the grace, because the tombstone is gone by then. A removed key stays in Redis for the grace, about thirty bytes, and a removal of many keys writes one tombstone each. An eviction policy that evicts keys with a TTL (`volatile-*`, `allkeys-*`) can drop a tombstone, which then fences nothing, and so can a failover to a replica that had not yet received it.

For the rollout, set the option on every node before relying on it: a node without it reads a tombstone as a miss, but a `GetOrAdd` on that node writes over it. Only what such a node stores when the key is absent is refused while the tombstone lives: `TryAddAsync`, and `TryFillAsync` and `GetOrAdd` through the router, which then runs its generator on every call and stores nothing. The tombstone starts with the reserved header byte `0x0F`, which no value serializer may claim (see [format ids](format-ids.md)), so a custom serializer proxy must not write a value that starts with `0x0F`.

`WriteStamp`: stamps are written only while every node on the node list advertises `frame-stamp` and this node's clock is known to be within one second of the server's. Otherwise the entry is written without one, and the node logs that once. With the option on every string value is a frame, so `MigrateOnRead` skips them.

Every node that shares the keys must run a version that reads stamped entries, because an older build reads one as an unreadable value, which is a miss on every read and, with a serializer registry and `RemoveUnreadable`, a delete. A rollback is then a cold cache. To roll back, turn the option off, wait out the longest TTL, then roll back.

`EntryMetadataEnabled`: frames are written only while every node the transport shows advertises `frame1` and `UpgradeHold` has passed (see [Entry frames](../concepts.md#entry-frames)). Reading frames needs no option, since every node from 4.0.0 unwraps them. With `FrameClock` set to `Client`, every value without a stale window is framed too, with the key's deadline. The router's stack refuses the option. Turn it on only after the rollout steps in [Fail-safe from the Redis copy](../how-to/resilience.md#fail-safe-from-the-redis-copy), and off only after the rollback steps there.

With the option on, every `RefreshAsync` is one script, whatever `ReadScriptsEnabled` says. The Redis user then needs `EVAL` with `GETRANGE`, `STRLEN`, `SET`, `PEXPIRE` and `PERSIST`, and `SETRANGE` to refresh a value that carries its deadline. Without the `SETRANGE` grant a refresh still changes the TTL, the deadline stays old, and an entry read after that deadline costs a second round trip. A server that refuses the script makes `RefreshAsync` answer `false` for five minutes at a time, with one warning. The first refresh of a node, and the first after each pause, waits for the script's answer even with `AwaitRefresh` off.

`ReadScriptsEnabled`: set it to `false` to read with the `GET` and `PTTL` pair, which is one round trip with no transaction. The pair is not atomic, so a key that expires between the two reads as a value without a TTL.

If the server replies to the first script with an error, or later refuses one (`NOPERM`, or a disabled or renamed command), reads switch to the pair for good with one warning per cache instance, so a server or proxy that cannot run Lua never turns reads into misses. A timeout, a lost connection or a transient reply such as `LOADING` does not count. Before Redis 7 no read script is sent.

A `GetOrAdd` miss fill sends a `SET NX` per key, a batch in one flush per cluster slot, and reads the value of a key that lost. A fill under a policy that keeps an expired copy in Redis (`FailSafeDistributedEnabled`) sends one script (`EVAL`/`EVALSHA`) per key instead, on Redis 6 too, since a refill there meets the expired copy and its `SET NX` would lose. It falls back to `SET NX` on the same refusal rule. A rewrite of a value read in another format (`Serializer.MigrateOnRead`) sends a script only when this option is on, and a transaction otherwise. That script needs write-capable `EVAL` and `EVALSHA`, runs on Redis 6 too, and a refusal moves rewrites to the transaction for good.

`FrameClock`: under `Server`, a frame ends at the earlier of its own expiration and the key's deadline less its stale window. Under `Client`, the frame's expiration was written by another node's clock, so skew moves the end of the frame. A reader behind the writer serves a value up to the skew past its expiration, and never past the key's TTL.

A reader ahead misses early on a value read, but not on an entry read, where it asks the server with one `PTTL` once the deadline in the value has passed on its clock. A `Client` read goes to the primary only, so it fails while the primary is unreachable and never reads a replica. With `ReadFrom` set to `Replica` the option is ignored, with one warning at startup, and the read keeps the server's clock. The router's stack refuses `Client`.

`ContainsAsync`, the TTL commands and batch value reads keep the server's clock.

With `EntryMetadataEnabled` and an open frame write gate, `Client` stores the key's deadline in every value without a stale window, which makes each such value 11 bytes larger. An entry read is then one `GET` (one `MGET` for a batch) with no `PTTL`, and so is the Redis read of a layered cache after a local miss. While the frame write gate is closed, an entry read stays `GET` and `PTTL`.

After it opens, a value written before that, or by a node on the server clock, costs a second round trip for its `PTTL` until it is written again, and keeps costing it if it is never written again (a key with no TTL, or one a key move copied). A node with `EntryMetadataEnabled` off refreshes the TTL only, so the deadline in the value stays stale until the next write. See [Entry frames](../concepts.md#entry-frames).

`ReadFrom`: a replica can still hold a key the primary has already removed, so a read right after a write or an invalidation could return, or refill the entry with, stale data. With `Replica`, a key this node wrote or removed, or heard an invalidation for through a live local entry, still reads from the primary for `MasterReadWindow`. So does every read for that window after a lost-events clear on a node holding local entries and, if more than 10,000 keys were touched within one window, every read until the window passes. A key with no local entry, or with one that has expired, is not guarded against another node's write.

`FormatNegotiation:Mode`: in either mode a node with a serializer or an event format registered advertises the formats it reads, so a `Force` node does not keep an `Auto` neighbour on JSON, unless the app has neither a Streams nor a Pub/Sub transport (see `AssumeAllNodesCanRead`). Such a node neither advertises nor reads advertisements.

A policy with `Write = "json"` is never affected, and neither is one on a custom `ISerializerProxy<byte[]>` (or a subclass of the default, or `RawByteSerializerProxy`): its bytes are not JSON, so there is nothing safe to fall back to, and it always writes the format the policy names, as `Force` does. For entry frames, `Force` writes them at once, with no node list, so it is your word that no node before 4.0 reads the key space and that every node reads frames.

See [choosing when a format is written](../how-to/extending.md#choosing-when-a-format-is-written).

`FormatNegotiation:LivenessWindow`: a consumer group no consumer ever read from counts as nobody. An advertisement accounts for its group only if it is at least as fresh as the group's last read (within two `AdvertiseInterval`s), so a node restarted under the same id is not hidden by its previous run's advertisement.

`FormatNegotiation:UpgradeHold`: a shorter hold switches sooner, but if the app is rolled back after the switch, nodes that cannot read the format miss and rewrite values as JSON. With the default JSON proxy they never return a wrong value. A longer hold means an app rolled back within it never wrote the format, so the older nodes see no misses. A node that cannot read the format stops the writes at once, whatever the hold. A node list that fails to read (other than a group that vanished mid-read) restarts the hold.

`FormatNegotiation:MaxViewAge`: a decision older than this is never used, even if a read hangs. After an outage shorter than this, the decision is also kept for two `AdvertiseInterval`s of successful ticks, so peers can advertise again, unless an advertisement says a node cannot read the format.

`FormatNegotiation:AssumeAllNodesCanRead`: the nodes that say nothing are a live Streams consumer group with no advertisement, a Pub/Sub subscriber no advertisement accounts for (a pattern subscriber included, which `PUBSUB NUMPAT` counts for the whole server, other apps' too), and a Pub/Sub deployment where `PUBSUB NUMSUB` is refused. For an app with `BroadcastEnabled` off, with neither a Streams nor a Pub/Sub topic, or with no Redis connection, they are the nodes it cannot see at all.

Without a Streams or Pub/Sub transport the node neither advertises nor reads advertisements, so nothing can stop the switch once `UpgradeHold` has passed, counted from the first decision. Without the setting such an app writes JSON. For entry frames the setting covers only what the transport cannot show (an incomplete view, subscribers that cannot be counted, no transport). A node the transport shows that advertises nothing (a node before 4.0), or that advertises without `frame1`, keeps frames back whatever this says, because for frames the setting means that every node reads frames.

*Code-only seams:* `EntryFactory`, `CacheKeyStrategy`, `RedisKeyStrategyFactory`, `KeyFormat` (a `RedisKeyFormat`, which has no public constructor). `EntryFactory` is not asked for a value read from a frame with a stale window: the library's own entry carries the bounds that keep that value within its key's life on the monotonic clock (see [Fail-safe](../how-to/resilience.md#fail-safe)).

---

## Caching:InMemory (InMemoryCacheOptions)

> A section that still carries `PrimaryMaxExpiration`, `PrimaryMaxExpirationDisconnected` or `UsePrimaryOnlyWhenDisconnected` fails `AddMemory` at startup; rename it to the `Local*` keys below. See [Upgrading to 2.0](../upgrade-to-2.0.md#configuration-keys).

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enables the in-memory-only cache provider. |
| `DefaultExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Default TTL when no per-call or per-policy expiration is set. `null` inherits `CachePolicy.DefaultDistributedExpiration` (1 h) and does not mean "never expire"; set `TimeSpan.MaxValue` for unbounded entries. |
| `Timeout` | `TimeSpan` | `00:00:01` | Per-provider | Max wait for a cache operation before giving up. |
| `TrackStatistics` | `bool` | `false` | Per-provider | Publishes the entry count, the estimated size, hits and misses of the in-memory cache through the telemetry provider, every `StatisticsFlushInterval`. |
| `StatisticsFlushInterval` | `TimeSpan` | `00:01:00` | Per-provider | How often the statistics are published to the telemetry sink. |
| `BroadcastEnable` | `bool` | `false` | Per-provider | Enables broadcast invalidation for this in-memory cache instance. |
| `Topic` | `string?` | `null` | Per-provider | Topic name for invalidation broadcasts; `null` = use `CacheOptions.DefaultTopic`. |
| `LocalMaxExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Cap on in-memory TTL; `null` = no cap (falls back to the resolved `DefaultExpiration`). |
| `ConnectionMonitorEnabled` | `bool?` | `null` | Per-provider | Applies only when broadcast runs over Redis: `null` = inherit from `CacheOptions.ConnectionMonitorEnabled`; off turns off `UseLocalOnlyWhenDisconnected` and `ClearLocalOnReconnect` too. Inert otherwise. |
| `CacheNullValues` | `bool` | `false` | Per-provider | Persists `null` or empty factory returns as sentinels. |
| `ConnectionMonitorPeriod` | `TimeSpan?` | `00:00:05` | Per-provider | Applies only when broadcast runs over Redis: how often the monitor polls the broadcast connection while it reads as down. Inert otherwise. |
| `SizeLimit` | `long?` | `null` | Per-provider | Max bytes for the in-memory store; `null` = unlimited. |
| `CompactionPercentage` | `double?` | `null` | Per-provider | Fraction of `SizeLimit` to free when the limit is hit; `null` = runtime default (0.05). |
| `UseLocalOnlyWhenDisconnected` | `bool?` | `null` | Per-provider | Applies only when broadcast runs over Redis: `null` is `true`, which keeps serving local entries while the broadcast connection is down. Inert otherwise. |
| `ClearLocalOnReconnect` | `bool?` | `null` | Per-provider | Applies only when broadcast runs over `RedisPubSub`: `null` is `true`, which clears the local entries once the broadcast connection recovers, since invalidations sent meanwhile were missed. Inert otherwise. |
| `LocalMaxExpirationDisconnected` | `TimeSpan?` | `00:00:30` | Per-provider | Applies only when broadcast runs over Redis: the lifetime cap for values written while the broadcast connection is down. Inert otherwise. |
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
| `KeyMove:EvictionPolicy` | Unset | The `maxmemory-policy` you attest for every Redis primary, such as `noeviction` or `volatile-lru`. `start.server_preflight` uses it only when Redis gives the policy through neither `CONFIG GET` nor `INFO`, on the application connection or on the leader's admin connection. A reported policy that differs blocks the start (`eviction_policy_mismatch`), and so does an attested `allkeys-*` policy. |
| `KeyMove:FailoverEvidence` | `Strong` | `Strong` or `Simple`. How a move notices that a Redis server failed over. `Strong` uses the replication id of the servers, and falls back to the simple mode when a server does not give it. `Simple` forces the simple mode, which keeps a mark on the servers instead. A running move keeps the mode it started in. It applies to key moves and instance moves. See [How a move notices a failover](../how-to/key-move.md#how-a-move-notices-a-failover). |
| `InstanceMove:Destination:ExpectedReplicasPerMaster` | Unset: takes `KeyMove:ExpectedReplicasPerMaster` | Whole number, 0 or more. The replicas each primary of the destination of an instance move lists. A health check only: a server that hides its replicas, or refuses `ROLE`, needs no count. See [Replicas of an instance move](../how-to/key-move.md#replicas-of-an-instance-move). |
| `InstanceMove:Source:ExpectedReplicasPerMaster` | Unset: takes `KeyMove:ExpectedReplicasPerMaster` | Whole number, 0 or more. The replicas each primary of the source of an instance move lists. A health check only: a server that hides its replicas, or refuses `ROLE`, needs no count. See [Replicas of an instance move](../how-to/key-move.md#replicas-of-an-instance-move). |
| `KeyMove:ExpectedReplicasPerMaster` | Unset | Whole number, 0 or more. The replicas each Redis primary is configured with. A key move on a standalone Redis needs it, because only the configured number tells a dropped replica from none: unset, `start.server_preflight` blocks with `replicas_unknown`. On a cluster it replaces the count read from `CLUSTER NODES`. More connected replicas than it says (`ROLE`) block the start and each later forward step (`replicas_mismatch`), so set the real count. |
| `KeyMove:Leftovers:LogKeyNames` | `false` | Boolean. The `standard_keys_tolerated` alert lists the first 20 tolerated key names in sorted order, as a JSON array, in the alert raised at the commit only. Names may hold personal data. |
| `KeyMove:Leftovers:MaxStandardKeys` | `0` | Whole number, 0 to 100,000. The standard keys of registered caches a key move start accepts. The cap is the larger of this and `MaxStandardPercent`. |
| `KeyMove:Leftovers:MaxStandardPercent` | `0` | 0 to 100. The same cap as a percent of the in-place keys the dry run found to copy, rounded down. |
| `KeyMove:Leftovers:RequireExpiry` | `true` | Boolean. A standard key with no TTL blocks the start even inside the cap. See [Standard keys left before the start](../how-to/key-move.md#standard-keys-left-before-the-start). |
| `KeyMove:MoverPassInterval` | `00:00:30` | 1 ms through 4,294,967,294 ms. Minimum time between the starts of two mover passes of a unit. |
| `KeyMove:MoverPollInterval` | `00:00:02` | 1 ms through 4,294,967,294 ms. How often the mover host checks state and units. |
| `KeyMove:NodeListStableWindow` | Twice the node list advertisement lifetime | Positive duration. How long the node view must stay unchanged before the move goes on. |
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

The health limits and move windows bind from the same `KeyMove:Mover` section. Each amber limit must not be above its red limit.

| Key | Default | Valid values and effect |
|---|---|---|
| `KeyMove:Mover:EvaluationInterval` | `00:00:10` | Positive, at most 1 hour. How often the health and memory rules are read. The rate is halved at most this often. |
| `KeyMove:Mover:HealthTimeout` | `00:00:05` | Positive, at most 1 hour. How long a health source or a memory reading may take before it reads red. |
| `KeyMove:Mover:CpuAmberPercent` | `70` | Above 0. CPU use of a Redis node, in percent of one core, at which the health turns amber. |
| `KeyMove:Mover:CpuRedPercent` | `90` | Above 0, at least `CpuAmberPercent`. CPU use at which the health turns red. |
| `KeyMove:Mover:ReplicationLagAmberBytes` | `1048576` | 0 or more. Bytes a replica is behind its primary at which the health turns amber. |
| `KeyMove:Mover:ReplicationLagRedBytes` | `33554432` | 0 or more, at least `ReplicationLagAmberBytes`. Replication lag at which the health turns red. |
| `KeyMove:Mover:MoverP99Amber` | `00:00:00.250` | 0 or more. The p99 of the mover's time to move one key at which the health turns amber. |
| `KeyMove:Mover:MoverP99Red` | `00:00:01` | 0 or more, at least `MoverP99Amber`. The p99 at which the health turns red. |
| `KeyMove:Mover:MoverP99Window` | `00:01:00` | Positive, at most 1 hour. The age after which a sample leaves the p99, so a pause that stops the samples still ends. |
| `KeyMove:Mover:TimeoutsAmber` | `1` | 0 or more. Timeouts the mover met since the last health reading at which the health turns amber. |
| `KeyMove:Mover:TimeoutsRed` | `5` | 0 or more, at least `TimeoutsAmber`. Timeouts at which the health turns red. |
| `KeyMove:Mover:MemoryCeilingFraction` | `0.95` | Above 0, at most 1. The share of `maxmemory` at which the mover pauses. A server whose `INFO` shows no `maxmemory` has no ceiling. |
| `KeyMove:Mover:MemoryGrowthWindow` | `00:01:00` | Positive, at most 1 hour, at least twice `EvaluationInterval`. The window of the memory growth rule. |
| `KeyMove:Mover:MaxMemoryGrowthBytesPerSecond` | `10485760` | Finite. The growth of `used_memory`, in bytes per second, above which the mover pauses. Zero or less turns the rule off. |
| `KeyMove:Mover:OomBackoff` | `00:05:00` | Positive, at most 1 day. How long every unit of the node stops after an out-of-memory reply to a publish. |
| `KeyMove:Mover:Windows` | None, always | A list of UTC windows in which the mover may run. Each has a `Start` and an `End` from `00:00` up to, not including, `24:00`, and an optional `Days` list (every day when empty). An end before the start wraps past midnight, and equal times mean the whole day. |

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

The queue package's `AddQueueMemory`, `AddQueueRedis` and `AddQueueInMemoryRedis` bind from the same sections as the core providers by default: `Caching:InMemory`, `Caching:Redis` and `Caching:InMemoryRedis`. Each binds into its own options type. A key that both types declare (`Enabled`, `DefaultExpiration`, `LocalMaxExpiration` and others) therefore configures both the core cache and the set cache of that backing, and a key that one type lacks is ignored by the binder.

Pass a section name to any of the three to bind from elsewhere. `appsettings.all.json` lists them under a `Caching:Queue` section of their own, so each set of keys is visible separately from the core provider it would otherwise share a section with. The Redis tier of the multilayer set cache reuses `RedisCacheOptions` and `RedisSetCacheOptions`, but `AddQueueInMemoryRedis` binds neither. `RedisSetCacheOptions` is bound only by an `AddQueueRedis` call, so a layout that moves it to `Caching:Queue:Redis` needs `AddQueueRedis("Queue:Redis")` alongside the multilayer registration.

### Caching:InMemory (InMemoryQueueCacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enables the in-memory set cache. |
| `DefaultExpiration` | `TimeSpan?` | `01:00:00` | Per-provider | Whole-set lifetime when neither the call nor the policy names one; every add re-applies it. `null` resolves to `CachePolicy.DefaultDistributedExpiration` (1 h); `TimeSpan.MaxValue` keeps a set forever. |
| `LocalMaxExpiration` | `TimeSpan?` | `null` | Per-provider | Cap on a stored set's lifetime. `null` by default: with no backing tier `DefaultExpiration` already bounds every set. |
| `ConnectionMonitorEnabled` | `bool` | `false` | Per-provider | Inert for this provider (no backing tier); present for parity with `InMemoryRedisQueueCacheOptions`. |
| `ConnectionMonitorPeriod` | `TimeSpan?` | `00:00:05` | Per-provider | Inert for this provider. |
| `UseLocalOnlyWhenDisconnected` | `bool` | `false` | Per-provider | Inert for this provider. |
| `LocalMaxExpirationDisconnected` | `TimeSpan?` | `00:00:30` | Per-provider | Inert for this provider. |
| `TrackStatistics` | `bool` | `false` | Per-provider | Turns on the counters of the in-memory store. The library publishes nothing from them. |
| `StatisticsFlushInterval` | `TimeSpan` | `00:01:00` | Per-provider | Has no effect. |
| `SizeLimit` | `long?` | `null` | Per-provider | Max size for the in-memory store; `null` = unlimited. |
| `CompactionPercentage` | `double?` | `null` | Per-provider | Fraction of `SizeLimit` to free when the limit is hit; `null` = runtime default (0.05). |

*Code-only seams:* `SizeProvider`.

### Caching:Redis (RedisSetCacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enables the Redis set cache. |
| `ResilienceKeyName` | `string?` | `null` | Per-provider | Name of the resilience pipeline applied to destructive reads (`SPOP`), resolved via `IResiliencePipelineProvider`; `null` or empty runs them with no pipeline. `write` of the Polly package repeats a pop after any failure, so do not use it here; the built-in `write` repeats only a pop that never ran. The `read` pipeline is refused: it abandons a call at its timeout, and an abandoned `SPOP` loses what it popped. |

Lifetimes and the connection come from `RedisCacheOptions` (`DefaultExpiration`, `ConnectionMonitorEnabled`, …), which `AddRedis` binds (`Caching:Redis` by default) whatever section `AddQueueRedis` is given.

### Caching:InMemoryRedis (InMemoryRedisQueueCacheOptions)

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | Per-provider | Enables the multilayer set cache. |
| `DefaultExpiration` | `TimeSpan?` | `null` | Per-provider | Whole-set lifetime when neither the call nor the policy names one. A value outranks the Redis tier's `RedisCacheOptions.DefaultExpiration` for sets written through this provider, as `InMemoryRedisCacheOptions.DefaultExpiration` does for the other caches; `null` inherits the tier's default. |
| `LocalMaxExpiration` | `TimeSpan?` | `00:01:00` | Per-provider | How long a locally cached set snapshot is served before it is re-fetched from Redis. It also bounds the staleness window for mutations made on other nodes, because this tier does not subscribe to broadcast invalidation. `null` is no time bound, which is not recommended with more than one node. |
| `ConnectionMonitorEnabled` | `bool` | `false` | Per-provider | Monitors the Redis connection. It is required for `UseLocalOnlyWhenDisconnected`; when it is on without that, snapshots are dropped rather than served while Redis is unreachable. |
| `ConnectionMonitorPeriod` | `TimeSpan?` | `00:00:05` | Per-provider | How often the connection monitor re-evaluates a failed connection. |
| `UseLocalOnlyWhenDisconnected` | `bool` | `false` | Per-provider | Serve reads and apply mutations on the local snapshot while Redis is unreachable. Requires `ConnectionMonitorEnabled`. |
| `LocalMaxExpirationDisconnected` | `TimeSpan?` | `00:00:30` | Per-provider | Lifetime cap on local set state written while Redis is unreachable, so it dies quickly once connectivity returns. |
| `TrackStatistics` | `bool` | `false` | Per-provider | Turns on the counters of the in-memory store. The library publishes nothing from them. |
| `StatisticsFlushInterval` | `TimeSpan` | `00:01:00` | Per-provider | Has no effect. |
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
| `CacheKeyStrategy` | `ICacheKeyStrategy?` | `null` | Per registration | Composes the stored key from the caller key. `null` applies `PrefixCacheKeyStrategy` with `DefaultKeyPrefix` (`"d"`); pass `new PrefixCacheKeyStrategy("d:sess")` to sub-namespace while keeping that prefix, or `DefaultCacheKeyStrategy` to opt out of prefixing. Code-only seam. |
| `RedisKeyDifferentiator` | `string?` | `null` | Per registration | Fills the slot after `KeyNamespace` that the application's caches fill with a `RedisKeyspaces` value. `null` uses `DefaultRedisKeyDifferentiator` (`"dh"`), and the option is inert on the `InMemory` tier. |
| `RedisKeyStrategyFactory` | `IRedisKeyStrategyFactory?` | `null` | Per registration | Builds the Redis key, receiving `RedisKeyDifferentiator`. Null inherits the application's `RedisCacheOptions.RedisKeyStrategyFactory`, keeping its `KeyNamespace`, separator and sharding conventions. Code-only seam. |
| `PolicyName` | `string?` | `null` | Per registration | Named `CachePolicy` applied to the adapter's operations; an unregistered name fails fast at startup. |
| `DefaultEntryExpiration` | `TimeSpan?` | `null` | Per registration | Expiration used when the caller supplies none. `IDistributedCache` treats absent expiration as "until removed"; unless `AllowUnboundedEntries` is set that is mapped to this value, falling back to the backing tier's `DefaultExpiration` and then to `CachePolicy.DefaultDistributedExpiration`. |
| `AllowUnboundedEntries` | `bool` | `false` | Per registration | Honors "no expiration" literally. It is off by default, and it is the only way to reach an unbounded entry through this adapter without naming a lifetime, since an unset default resolves to `CachePolicy.DefaultDistributedExpiration` rather than to "until removed". |

`RedisKeyDifferentiator`: a value matching a keyspace that any registered package reserved is rejected at registration, in whichever order the two were registered, from separate `AddCaching` calls, and even with `Enabled` false. The reserved keyspaces are the core's `RedisKeyspaces`, and `"se"` once `AddQueueRedis` or `AddQueueInMemoryRedis` is on the builder, enabled or not. Packages declare theirs with `IServiceCollection.ReserveRedisKeyspace`.

Entries are stored as a Redis hash (`data`, `absexp`, `sldexp`) in a keyspace disjoint from the
application's own caches, so `Refresh` reads only the expiration metadata. Keys are always
case-sensitive regardless of `CacheOptions.KeyCasing`.

`IBufferDistributedCache`: the registered `IDistributedCache` also implements [`IBufferDistributedCache`][ibdc], the buffer-based half of the same contract. A caller reads into an `IBufferWriter<byte>` and writes from a `ReadOnlySequence<byte>` instead of trading a fresh array per operation. Consumers find it the way the framework's own caches expose it, with a type check on the resolved `IDistributedCache`, which is what `HybridCache` does. Nothing extra is registered and no code changes.

Both halves share one read and write path: the same keyspace, expiration and sliding, and stored fields. Entries written through either are readable through the other and by any other client on the conventional layout. `TryGet` reports hit and payload separately, which the array half cannot express: an entry stored with an empty payload is a hit that writes no bytes, where `Get` returns an empty array for that and for a miss alike.

On a write, what happens to the caller's buffer depends on the tier. `Redis` is handed a single-segment sequence as the caller's own memory, with no array in between, since the connection copies it as the command is written and the write is awaited to completion (see [`IMemorySerializerProxy`](../how-to/extending.md#lending-memory-imemoryserializerproxy)). It flattens a segmented sequence into a rented buffer that is returned after the await. The memory tiers keep what they are handed, so there the sequence is copied into an owned array. Either way a pooled buffer is safe to reuse the moment the call returns.

[ibdc]: https://learn.microsoft.com/dotnet/api/microsoft.extensions.caching.distributed.ibufferdistributedcache

Keyspace separation: a full Redis key carries three independent segments, each answering a different question.

```
app  :  dh  :  d:  <caller key>
└─┬─┘   └┬─┘   └┬┘
  │      │      └─ CacheKey level: CacheKeyStrategy ("d:" by default)
  │      └─ RedisKeyDifferentiator: separates this cache from the application's own
  └─ CacheOptions.KeyNamespace: separates applications sharing one Redis
```

`KeyNamespace` is required and app-wide, so it is never this registration's job. `CacheKeyStrategy` prefixes the `CacheKey` itself. A distributed entry therefore cannot be reached through the application's own `ICache` or `IHashCache` with the bare caller key, and the memory tiers' in-process keyspace (keyed by provider name plus cache key) stays separate too. A Redis-key-level segment can do neither. `RedisKeyDifferentiator` and `RedisKeyStrategyFactory` separate the physical Redis keyspace, taking the slot the application's caches fill with a `RedisKeyspaces` value.

A differentiator only separates anything if the factory honors it, so a second check composes a probe key both ways. It fails when the distributed key matches what the application's caches or any reserved keyspace would produce, so a factory landing on one is rejected instead of quietly sharing the keyspace. That check runs when the Redis-backed cache is resolved, which is startup only if something resolves `IDistributedCache` there. It renders each reserved keyspace through the application's factory, so it is exact for the caches and approximate for keyspaces whose owner composes keys elsewhere, such as broadcast streams.

The cache-key strategy is applied by the adapter rather than by the backing provider's own `ICacheOptions.CacheKeyStrategy`, which `RedisHashCache` does not consult. Routing it through the provider would make the stored key depend on which tier is configured.

> Keys are masked in logs and stored verbatim in Redis. `IDistributedCache` keys are chosen by the consumer and can be secrets (under ASP.NET Core session the key is the session id). This adapter and the private tiers it builds therefore mask keys in every line they write, whatever the application registered, and independently of `AddKeyMasking`.
>
> That covers the adapter's own two messages (a failed write at `Warning`, a no-op remove at `Debug`) and the backing cache's diagnostics: `MultilayerHashCache` names the `CacheKey` in five `LogLevel.Warning` messages (raised on inner-cache exceptions) and in several Debug and Trace ones, and `RedisHashCache` names the physical key in `LogLargeValueDetected` (Warning) and `LogRefreshingKey` (Trace).
>
> Storage is a different matter: keys stored verbatim for parity with the conventional layout appear in `KEYS` and `SCAN` output and RDB snapshots, so treat Redis dumps for this provider as containing session identifiers even though the logs no longer do.

`Refresh` waits for the server on this provider: `AddDistributedCache` sets `RedisCacheOptions.AwaitRefresh` on the private provider it builds. `IDistributedCache.Refresh`, and the sliding extension a `Get` performs, therefore cost a round trip but are in effect when the call returns. A rejection reaches the log and the resilience pipeline, and telemetry reflects the real outcome. This suits a session store, where a silently dropped refresh shortens the session and fire-and-forget cannot report one. The application's own caches keep the fire-and-forget default; see `AwaitRefresh` above.

Backing-tier caveats: `InMemoryRedis` carries a stale-read window until backplane invalidation lands, and it requires `AddInMemoryRedis` for its broadcast wiring (enforced at startup). `InMemory` stores entries only in memory, where `InMemoryCacheOptions.LocalMaxExpiration` (1 hour by default) caps every entry regardless of the caller's requested expiration. Use it for tests and single-node scenarios, not for long-lived entries.

---

## Caching:ResiliencePolicies (ResilienceOptions, ResiliencePoliciesOptions)

The built-in pipeline binds this section to `ResilienceOptions`; with `AddResilienceStrategies` the `UiPath.Caching.Polly` package binds it to `ResiliencePoliciesOptions`. Property names and defaults are the same.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Enabled` | `bool` | `true` | App-wide | Enables the timeout, retry and circuit breaker around Redis operations. On with no package; `false` turns them off. |
| `DurationOfBreak` | `TimeSpan` | `00:00:10` | App-wide | How long the circuit stays open after tripping. Between 500 ms and 1 day; zero or less turns the breaker off. |
| `ExceptionsAllowedBeforeBreaking` | `int` | `200` | App-wide | Minimum number of calls in the 30 s sampling window before the circuit can open; it opens when 10% or more of them fail. |
| `RequestTimeout` | `TimeSpan?` | `00:00:01` | App-wide | Timeout of each attempt, as a cap on latency: the read pipeline returns at the timeout, while write and custom pipelines are not cut short. With the built-in pipeline a write also waits for the first connection past the timeout. Between 10 ms and 1 day; zero or less sets none. |
| `DisruptionRequestTimeout` | `TimeSpan?` | `null` | Per-pipeline | Replaces `RequestTimeout` while an announced maintenance window is open, so a window the client is deliberately relaxing timeouts for is not cut short by the app's own cap. `null` takes the tier's own suggestion, which for Redis is its effective `MaintenanceRelaxedTimeout`. |
| `RetryCount` | `int?` | `1` | App-wide | Number of retries before propagating a failure; the first follows at once. The built-in pipeline repeats a write only when it never ran, or after a lost connection when the write leaves the same value twice; the Polly package repeats it after any failure. See [Retries and non-idempotent operations](../how-to/resilience.md#retries-and-non-idempotent-operations). |
| `TelemetryEnabled` | `bool` | `true` | App-wide | Emit retry, timeout, circuit and fallback events via the telemetry provider. |
| `RethrowCircuitBreakerExceptions` | `bool` | `false` | App-wide | `true` = the pipeline throws `CircuitOpenException` (`BrokenCircuitException` with the Polly package) while the circuit is open, instead of answering with the default value. The caches catch it like any failed Redis call and return an empty result. |

An open write circuit drops the write of a value: it answers `false` and is not sent later. The built-in pipeline still sends deletes, and the Polly package drops them too, which leaves the old value until its TTL. See [What happens when the circuit is open](../how-to/resilience.md#what-happens-when-the-circuit-is-open).

A named caching stack takes the application's resolved values, those set in code included, under its own section and code. See [Named caching stacks](../how-to/resilience.md#named-caching-stacks).

`RequestTimeout`: the strategy is cooperative. On this library's Redis paths the client takes no cancellation token, so the read pipeline races the callback against the timeout and returns at the timeout, leaving the call to finish underneath. Write and custom pipelines do not, since a write can carry memory the caller reclaims on return and a custom pipeline can guard a destructive read such as `SPOP`. There the timeout bounds nothing.

`DisruptionRequestTimeout`: it is resolved per operation, so it follows a window that opens after startup. The Azure probe route does not widen it, since that run lasts ten minutes whatever the maintenance did. Neither the configured value nor the tier's suggestion can shorten `RequestTimeout`. With no `IDisruptionState` registered, one timeout applies throughout.

---

## Policies\[\<name\>\] (CachePolicy)

Entries are keyed by string under `Caching:Policies`. `ICache<T>` and `IHashCache<T>` bind by name at construction (default key = `typeof(T).FullName`). Unregistered names fall back to `DefaultCachePolicy`.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `LocalExpiration` | `TimeSpan?` | `null` | Per-policy | Local-tier TTL cap for this policy; `null` inherits the provider's `LocalMaxExpiration`. The effective local TTL is `min(entry.Expiration, LocalExpiration)`. |
| `LocalExpirationDisconnected` | `TimeSpan?` | `null` | Per-policy | Local-tier TTL cap while the distributed tier is disconnected; `null` inherits the provider's `LocalMaxExpirationDisconnected`. |
| `LocalExpirationOnRead` | `TimeSpan?` | `null` | Per-policy | Local-tier cap for a copy kept from a read of the distributed tier (a cold read, a `GetOrAdd` found there, a reread after a peer's write). The copy lives for the entry's remaining distributed life, capped by this, whatever `LocalExpiration` gives a write; `null` uses `LocalExpiration`. |
| `LocalJitterMaxDuration` | `TimeSpan?` | `null` | Per-policy | Max random duration added to the local-tier cap (uniform in `[0, LocalJitterMaxDuration)`) each time a copy is kept while the distributed tier is connected, writes and reads alike. `null` or `00:00:00` disables it; `JitterMaxDuration` jitters the distributed tier only. |
| `DistributedExpiration` | `TimeSpan?` | `null` | Per-policy | Distributed-tier (Redis) entry lifetime; `null` uses the provider's `DefaultExpiration`, and under that `CachePolicy.DefaultDistributedExpiration` (1 h). A per-call expiration still takes precedence, and `TimeSpan.MaxValue` is unbounded. |
| `FactoryTimeout` | `TimeSpan?` | `null` | Per-policy | Generator timeout. On Redis-only caches, it cancels the generator's token and waits for the generator to finish. `null` = no timeout. |
| `BackgroundDistributedWrite` | `bool?` | `null` | Per-policy | `true` = single-key `SetAsync` and the fill after a `GetOrAdd` miss return after the local write, and the distributed write (and a set's event) follows. See [Background distributed writes](../concepts.md#background-distributed-writes). `null` = inherit (default off). |
| `RefreshLocalOnPeerWrite` | `bool?` | `null` | Per-policy | Keeps the local copy on a peer's write and refreshes it in the background, when a local hit has read the copy since it was stored and within its local expiration; otherwise the copy is dropped. Turn it off for read-after-peer-write data. |
| `RefreshLocalRetryWindow` | `TimeSpan?` | `null` | Per-policy | For this long after the first peer write, a held local copy whose refresh could not settle is read again and still served, instead of being dropped so that the next call reads Redis. `null` inherits the default (100 ms), and zero drops after one re-read. |
| `JitterMaxDuration` | `TimeSpan?` | `null` | Per-policy | Max random duration added to the distributed-tier TTL at write time (uniform in `[0, JitterMaxDuration)`); `null` or `00:00:00` disables jitter. A caller-supplied expiration is honored exactly, with no jitter. |
| `RehydrateEnabled` | `bool?` | `null` | Per-policy | Master switch for proactive background refresh; `null` = inherit (default off). |
| `Rehydrate` | `RehydrateOptions?` | `null` | Per-policy | Rehydrate tuning; replaced wholesale (no per-field merge) when overriding. See [Policies\[\<name\>\].Rehydrate (RehydrateOptions)](#policiesnamerehydrate-rehydrateoptions). |
| `Lock` | `LockProfile?` | `null` | Per-policy | Per-cache lock overrides; field-level merged against the default policy. See [Policies\[\<name\>\].Lock (LockProfile)](#policiesnamelock-lockprofile). |
| `Serializer` | `SerializerPolicy?` | `null` | Per-policy | Which value serializer the policy writes with and reads; `null` = JSON. Field-level merged against the default policy. See [Policies\[\<name\>\].Serializer (SerializerPolicy)](#policiesnameserializer-serializerpolicy). |
| `FailSafeEnabled` | `bool?` | `null` | Per-policy | A single-key `GetOrAdd` returns its kept copy when the generator fails or passes `FailSafeTimeout`; on Redis-only it also needs `FailSafeDistributedEnabled` and `EntryMetadataEnabled`. Batch `GetOrAdd` and hash caches ignore it, and `null` inherits (default off). See [Fail-safe](../how-to/resilience.md#fail-safe). |
| `FailSafeAllowStaleReads` | `bool?` | `null` | Per-policy | Lets single-key `GetAsync` and `GetCacheEntryAsync` return a kept expired value. It requires `FailSafeEnabled`, and `null` inherits (default off). See [Stale values on plain reads](../how-to/resilience.md#stale-values-on-plain-reads). |
| `FailSafeMaxStaleAge` | `TimeSpan?` | `null` | Per-policy | Maximum age of a value returned by fail-safe, counted from local expiry for a local copy and from the frame's logical expiry for a Redis copy, on Redis-only too. `null` inherits (default 1 day). |
| `FailSafeCooldown` | `TimeSpan?` | `null` | Per-policy | On `InMemory` and `InMemoryRedis`, how long misses return the kept value after a fallback, without reading Redis or running the generator (Redis-only runs the generator on each miss). `null` inherits (default 30 s). |
| `FailSafeTimeout` | `TimeSpan?` | `null` | Per-policy | On `InMemory` and `InMemoryRedis`, a soft generator timeout: when a kept copy is available, the caller gets it after this long and the generator finishes in the background. `null` or zero waits; on Redis-only, `FactoryTimeout` cancels the generator's token and the caller waits for the generator to finish. |
| `FailSafeDistributedReadTimeout` | `TimeSpan?` | `null` | Per-policy | On `InMemoryRedis`, a soft timeout for the Redis read of a single-key `GetOrAdd` miss: when a kept copy is available, the caller stops waiting after this long and runs the generator. It requires `FailSafeTimeout`, and `null` or zero waits. See [Fail-safe](../how-to/resilience.md#fail-safe). |
| `FailSafeDistributedEnabled` | `bool?` | `null` | Per-policy | With `FailSafeEnabled`, a write keeps the value in Redis for a stale window past its expiry, and a layered cache whose generator fails and that holds nothing of its own serves that copy. A Redis-only cache checks the primary after a single-key generator fails, using one read per caller that enables fallback; `null` inherits (default off). See [Fail-safe from the Redis copy](../how-to/resilience.md#fail-safe-from-the-redis-copy). |
| `FailSafeDistributedMaxStaleAge` | `TimeSpan?` | `null` | Per-policy | The stale window in Redis: how long past its logical expiration a value stays, in whole seconds from 1 to 4294967295 (a value outside is clamped). `null` inherits, then `FailSafeMaxStaleAge`, then 1 day. |

`LocalExpirationOnRead`: `TimeSpan.MaxValue` leaves only the remaining life. While the distributed tier is disconnected, the smaller of `LocalExpirationDisconnected` and this value applies. With no value here the cap is `LocalExpiration`, then the provider's `LocalMaxExpiration`, so a policy that sets only `LocalExpirationDisconnected` still keeps a read copy no longer than a connected one.

`LocalJitterMaxDuration`: a copy never outlives its entry's expiration, a zero cap stays zero, and the disconnected cap is not jittered.

`RefreshLocalOnPeerWrite`: for a named policy, `null` inherits the `Default` policy (on unless it says otherwise), but a `CachePolicy` object passed directly to a call with `null` means on.

`RefreshLocalRetryWindow`: a refresh fails to settle when a peer wrote the key again, a key sharing its stripe changed under the read, or the read timed out or waited past the provider `Timeout`. The copy is served stale for at most this window plus two `Timeout`s. A failed read, a key gone from Redis and a peer's removal still drop the copy at once, and a negative value is rejected at startup.

`FailSafeAllowStaleReads`: Redis-backed caches also need `FailSafeDistributedEnabled` and `EntryMetadataEnabled`. A layered cache needs broadcast and the same `TimeProvider` as its Redis tier.

`FailSafeMaxStaleAge`: each caller applies its own limit, and the write policy bounds how long the copy is kept. A negative value is rejected at startup, and so is zero when `FailSafeDistributedEnabled` is on and `FailSafeDistributedMaxStaleAge` is unset, since it would set the Redis window.

`FailSafeDistributedReadTimeout`: the kept copy is served only if the generator fails or times out, and the generator is bounded by `FailSafeTimeout`. The read finishes in the background, and a late hit fills the local tier. A key with no kept copy waits for the read, and so does every call with the distributed lock on. The read timeout saves time only together with `FailSafeTimeout`, and it adds generator load during a Redis latency spike.

`FailSafeDistributedEnabled`: it needs `FailSafeEnabled` and `EntryMetadataEnabled` on the Redis provider, and broadcast on the `InMemoryRedis` provider (a topic that resolves to the null provider counts as off). A default or named policy without them fails validation, and a policy passed at a call site ignores the option, with one warning when the cache cannot use the copy. Redis holds each key for its lifetime plus the window. With `EntryMetadataEnabled` on, `RefreshAsync` answers `false` for a value stored under it, and the application writes the value again to extend it.

The initial read uses one script with `ReadScriptsEnabled` and Redis 7.0 or later. Otherwise it uses `MULTI`, `GET`, `PTTL`, `EXEC` on the primary (four commands, one round trip, also with `ReadFrom` set to `Replica`). With `FrameClock` set to `Client` a value read is one `GET` instead. A layered miss that finds an expired copy confirms it with another read on the primary: one script with `ReadScriptsEnabled` and Redis 7.0 or later, otherwise the same transaction. Where scripts do not run, both that confirmation and the Redis-only failure check need `MULTI` and `EXEC`.

`FailSafeDistributedMaxStaleAge`: zero or less is rejected at startup. Each policy that keeps a window logs it at startup, at Information level when this option is set and Warning when it is unset. The caller's `FailSafeMaxStaleAge` still bounds what a call is served.

---

## Policies\[\<name\>\].Rehydrate (RehydrateOptions)

Nested under a `CachePolicy` entry. It is replaced wholesale when a named policy overrides it, so redeclare all the fields you want to keep.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Threshold` | `double` | `0.75` | Per-policy | Soft-TTL trigger fraction in `(0, 1]`. Refresh fires once the elapsed lifetime reaches `Threshold` times `Duration`, so at `0.75` it fires after 75% of the TTL has elapsed, with 25% remaining. |
| `BaseCooldown` | `TimeSpan` | `00:00:05` | Per-policy | Minimum cooldown between consecutive refresh attempts after the trigger fires. |
| `MaxCooldown` | `TimeSpan` | `00:05:00` | Per-policy | Upper bound on the exponential-backoff cooldown after repeated refresh failures. |
| `TimeoutFraction` | `double` | `0.5` | Per-policy | Background factory timeout as a fraction of the entry's `Duration`; floored at 1 s. |
| `Name` | `string?` | `null` | Per-policy | Profile label surfaced on telemetry as the `profile` dimension. |

---

## Policies\[\<name\>\].Lock (LockProfile)

Nested under a `CachePolicy` entry. It is merged field by field against the default policy's `LockProfile`: set only the fields you want to override, and `null` inherits.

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

Nested under a `CachePolicy` entry. It is merged field by field against the default policy's `SerializerPolicy`: set only the fields you want to override, and `null` inherits.

A blank name, or one that is not registered with `AddValueSerializer` (and is not `json`), fails with an `OptionsValidationException` when the policy factory is first resolved. The start-up warm-up resolves it (see `StartupWarmUp`) and never fails the host start, and otherwise the first cache use resolves it. The merged policy must also read what it writes: `Read` may not be empty and must include `Write`. With `FormatNegotiation:Mode` at `Auto`, the default, `Read` must also include `json`, since the writer falls back to JSON until every node reads its format. Under `Force` it may leave `json` out.

`AddDistributedCache` ignores `Serializer`: its own policy always writes and reads JSON, so a default `Serializer` does not stop it.

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `Write` | `string?` | `null` | Per-policy | A registered serializer name, or `json`; blank is rejected; `null` = inherit, and under that `json`. |
| `Read` | `IReadOnlyList<string>?` | `null` | Per-policy | The formats the policy reads, each a registered name or `json`; never empty, and including `Write`. `null` inherits, and under that every registered format. |
| `MigrateOnRead` | `bool?` | `null` | Per-policy | Rewrites a value read from Redis in another format the policy reads into its `Write` format, in the background. `null` inherits, and under that off. See [migrating stored values](../how-to/extending.md#migrating-stored-values-to-the-new-format). |

`Read`: the list is checked when the policies are built, but not for a policy made at the call site, where an unregistered name in the list throws on each read and an empty list reads only what the policy writes. A stored value in another format is a miss that keeps the key, a string or a hash alike, and is counted under `uipath.caching.serializer.unreadable` with the format as its tag (`headerless` for bytes with no header).

A string value whose id no serializer is registered under is still removed, but a hash field or metadata with such an id is left in place. A hash `GetOrAdd` with `HashReplace` that found a field or metadata it could not read writes with `KeyReplace`, so the unreadable field does not survive. That includes a registered serializer that throws on the stored bytes, which is not counted under `uipath.caching.serializer.unreadable`.

The format the policy writes is always readable, and so is JSON on every policy while `Auto` can write it. Under `Auto`, `Read` must include `json`, except where there is no node list to ask (no Redis connection, or a custom `ISerializerProxy<byte[]>`). `Force` may leave it out, and then every node on the shared keys needs `Force` too, since a node in `Auto` writes JSON until every node reads the format, and a `Force` node logs a warning. `_version_` and the empty marker are not serialized values and are never checked. `GetMetadataAsync` takes no policy and reads every registered format. Arrays from layered configuration merge by index, see below.

`MigrateOnRead`: rewriting is upward only. Nothing is rewritten while the node list holds the format back (under `Force` it never does), a policy that writes `json` rewrites nothing, and a value outside `Read` is never rewritten. A rewrite is a compare-and-set that keeps the TTL and publishes no event, and it is skipped when the value would not come out the same. Offers are limited internally and have no options. The option does nothing for `AddDistributedCache` or an app with no serializer registered.

### Counting stored formats

`RedisCacheProvider.CountFormatsAsync(keyPattern, token)` takes no setting. It counts the strings and hashes whose names match a glob, by the format they are stored in (`json`, a registered serializer's name, or `CacheValueFormats.UnknownName`), on every primary. The glob is derived from the key strategy of each cache and looked for under the connector's `KeyPrefix`. A hash is counted under each format any of its first 256 user fields is in, and empty values and other key types are not counted. See [telling when the old format is gone](../how-to/extending.md#telling-when-the-old-format-is-gone).

`Read` and layered configuration: a `Read` set in code replaces the default policy's list as a whole, but .NET configuration providers merge arrays by index. With a base layer of `"Read": ["a", "b"]` and an override layer of `"Read": ["json"]`, the bound list is `["json", "b"]`, not `["json"]`. An override of `"Read": []` binds as `null`, so it inherits and the policy reads every registered format.

To override safely, set every index the base layer sets (or repeat the full list), or declare `Read` in one layer only.

---

## MessagePackValueSerializerOptions (`UiPath.Caching.MessagePack`)

Passed to `AddMessagePackSerializer(name, configure)` in code; not bound from configuration. A policy selects the serializer with `Serializer.Write` set to the registered name (default `messagepack`). See [MessagePack](../how-to/extending.md#messagepack).

| Property | Type | Default | Scope | Notes |
|---|---|---|---|---|
| `CompressionThresholdBytes` | `int` | `1024` | Per-registration | A value whose MessagePack bytes reach this size is LZ4-compressed when that makes it smaller, and stored plain otherwise (format id `0x03` compressed, `0x02` plain). `0` tries every value, `int.MaxValue` compresses none, and a negative value throws. |
| `MaxDecompressedBytes` | `int` | `67108864` | Per-registration | The largest uncompressed size a compressed value may claim (64 MiB by default): a larger claim is rejected on read, and so is any claim above 255 times its compressed size. A value above this size is written plain. Zero or negative throws. |
| `SerializerOptions` | `MessagePackSerializerOptions?` | MessagePack's defaults for untrusted data, plus contractless | Per-registration | Replaces the default options; compression and framing set on it are ignored. |

`MaxDecompressedBytes`: deserializing can allocate several times the decompressed size (up to about 8x for typed collections, more for an `object[]` of nils), so size it to available memory.

`SerializerOptions`: by default a value with a null in a member declared non-nullable cannot be written, and a stored value without a required member is a miss. `ValidateNullableAnnotations` and `ValidateRequiredMembers` on the resolver turn that off.
