# Broadcast

Cross-node cache sync (local-tier invalidation across hosts). Two transports:

- Redis Streams is durable, at-least-once, and has consumer groups and replay. It is the default.
- Redis Pub/Sub is fire-and-forget, with no replay. It is simpler but lossy.

Pick Streams unless you have a specific reason to drop durability.

The sections below cover the full lifecycle: enabling and disabling broadcast, choosing a transport, configuring options at the app-wide and per-topic levels, the notify doorbell for sub-poll-interval latency, and the stream maintainer that keeps Redis tidy in long-running deployments.

Each node in a multi-host deployment keeps its own in-process local tier. When node A writes or evicts a value, node B's local tier still holds the old one. The broadcast topic carries an invalidation event from the writing node to every other node, so they drop their stale local entry before the next read. Without broadcast, every node's local tier changes on its own and `InMemoryRedis` behaves like separate caches with no coordination. For the same reason, broadcast can be turned off for single-node deployments. Set `BroadcastEnabled: false` in configuration and the overhead disappears.

## Enabling and disabling broadcast

Broadcast is wired up by calling `AddBroadcast()` on the caching builder. The no-argument overload reads a `BroadcastEnabled` boolean from the root of the caching configuration section; if that key is absent it defaults to `true`.

```jsonc
// appsettings.json
"Caching": {
  "BroadcastEnabled": false   // disable broadcast for this service entirely
}
```

Disable broadcast from config, not from code. `AddInMemoryRedis()` calls `AddBroadcast()` internally, which reads `BroadcastEnabled` from configuration (defaulting to `true`). A code-only `AddBroadcast(enabled: false)` followed by `AddInMemoryRedis()` does not stick, because the subsequent internal call re-enables broadcast. Use the appsettings flag shown above. `AddMemory()` does not call `AddBroadcast()`, so the code-only path works for memory-only setups. Those setups need an explicit `BroadcastEnable: true` on `InMemoryCacheOptions` and an explicit `AddBroadcast()` to sync across nodes at all.

When broadcast is disabled via `BroadcastEnabled: false`, neither `RedisStreamsTopicProvider` nor `RedisPubSubTopicProvider` is registered. All `ITopic` resolutions fall through to the null implementation. Writes go to Redis and the local tier, but no invalidation messages are sent or received. This is safe for single-node deployments and for development environments where a second Redis connection for streams is undesirable.

The same key also exists as a runtime property, `CacheOptions.BroadcastEnabled`, settable from the `AddCaching` options lambda. Setting it to `false` makes `TopicFactory` resolve every topic to `NullTopicProvider`, so broadcast goes quiet even when the providers were already registered. Prefer the configuration key when you can: it skips the registration altogether rather than neutering it afterwards.

### Disabling broadcast for `InMemoryRedis` only

`InMemoryRedisCacheOptions.BroadcastEnable` turns broadcast off for that one provider while leaving it on for everything else:

```jsonc
"Caching": {
  "InMemoryRedis": {
    "BroadcastEnable": false   // local and distributed tiers, no cross-node invalidation
  }
}
```

Use it when a single provider should skip broadcast: a single-node deployment where cross-node invalidation buys nothing, or a Redis-compatible backend that has no Streams (Garnet, for example) and you would rather drop invalidation than fall back to Pub/Sub (see [When the server has no Streams](#when-the-server-has-no-streams)).

Two things to know:

- It defaults to `true`, the opposite of `InMemoryCacheOptions.BroadcastEnable`, which is opt-in. `InMemoryRedis` has always broadcast by default and continues to.
- It can only narrow the app-wide setting. The effective behavior is `CacheOptions.BroadcastEnabled` AND this flag, so when broadcast is off app-wide, setting this to `true` changes nothing.

## Choosing a transport

`AddBroadcast()` calls both `AddRedisStreams()` and `AddRedisPubSub()`. Which provider handles a topic depends on whether its `Enabled` flag is `true`. Both are enabled by default (`RedisStreamsTopicOptions.Enabled` and `RedisPubSubTopicOptions.Enabled` default to `true`). Set `Broadcast:RedisPubSub:Enabled: false` to register no Pub/Sub topic provider. The Streams doorbell still uses a Pub/Sub subscription unless `NotifyEnabled` is `false`.

| Transport | Durability | Replay | Consumer groups | Recommended |
| --- | --- | --- | --- | --- |
| Redis Streams | At-least-once | Yes (XREADGROUP) | Yes | Default |
| Redis Pub/Sub | None (fire-and-forget) | No | No | Single-node or read-mostly |

Switch the default to Pub/Sub by setting `DefaultTopic: "RedisPubSub"` at the root of the `Caching` section. Disabling Streams with `Broadcast:RedisStreams:Enabled: false` is optional. `TopicFactory.Get(name)` resolves topics by their configured provider name, not by "the first enabled provider", so both transports can stay enabled. If you disable Streams and leave `DefaultTopic` at its `RedisStreams` default, host start fails with an `OptionsValidationException` when a cache that broadcasts resolves to that default. The same happens when `DefaultTopic` names a provider that is disabled or not registered. The check runs only for caches that broadcast and use the default topic, and with `BroadcastEnabled: false` nothing is checked.

`AddInMemoryRedis()` calls `AddBroadcast()`, so it registers both transports. To keep one transport out of the app, set its `Enabled` flag to `false`:

```jsonc
"Caching": {
  "Broadcast": {
    "RedisPubSub": { "Enabled": false }   // Streams only
  }
}
```

When you do not use `AddBroadcast()` or `AddInMemoryRedis()`, call `AddRedisStreams()` or `AddRedisPubSub()` directly to register one transport.

Prefer Pub/Sub for services that already process events from an external Pub/Sub channel and want to reuse the same Redis connection without the overhead of stream consumer groups. It can also suit services that restart frequently (for example short-lived batch jobs), where creating and cleaning up consumer groups would add noise. Outside these cases, Streams is almost always the better choice. At-least-once delivery and consumer group replay mean that a pod restart does not miss invalidations that arrived while it was down.

## Flavors of `InMemoryRedis` and `InMemory`

`InMemoryRedisStreams` and `InMemoryRedisPubSub` are the memory plus Redis cache on one transport each, and `InMemoryStreams` and `InMemoryPubSub` are the memory-only cache on one transport each. A flavor is available only while broadcast is on for its cache and its transport is enabled. Both transports are on by default, so both `InMemoryRedis` flavors are, and an app picks one per cache. The `InMemory` flavors also need `InMemory:BroadcastEnable: true`, which is off by default.

`InMemoryRedis` and `InMemory` are aliases, not extra caches. Each resolves to the flavor of its own `Topic`, or of `DefaultTopic` when that is unset, so `CreateCache("InMemoryRedis")` returns the same instance as `CreateCache("InMemoryRedisStreams")` when Streams is the default. If that transport is disabled, host start fails. With broadcast off (the cache's `BroadcastEnable` or `BroadcastEnabled` set to `false`), the alias is one plain instance under its own name and its flavors are unavailable.

Each flavor reads its alias's section (`InMemoryRedis` or `InMemory`) as its base, and an optional section named for the flavor overrides it for that flavor. A flavor's `Topic` is fixed to its own transport, and a flavor section that names the other one fails host start. The section names are fixed: `InMemoryRedisStreams`, `InMemoryRedisPubSub`, `InMemoryStreams` and `InMemoryPubSub`. They bind in every overload, including `AddInMemoryRedis(Action<>)` and `AddMemory(Action<>)`, and a key removed from the options is rejected in them as it is in the base. Telemetry and logger names carry the flavor name, while key masking policies still see the base name (`InMemoryRedis` or `InMemory`).

A flavor's options are built in this order: the base `Configure` and `ConfigureAll`, the base `PostConfigure`, the flavor's named `Configure` and its section, the flavor's named `PostConfigure`, and last the `Topic` pin. A flavor can narrow the base `BroadcastEnable` to `false` but not widen a `false` base to `true`. `InMemory` with `BroadcastEnable: true` but no `AddBroadcast()` stays one plain local instance.

A flavor sees the base settings whether they came from configuration, `Configure` or `PostConfigure`, in any registration order. `CacheNullValues` must be the same on the base and on both `InMemoryRedis` flavors, since they share one Redis tier, and a flavor section that differs fails host start. If the selected flavor is off (its section sets `Enabled` or `BroadcastEnable` to `false`), the alias is off with it. If `Topic` names a provider that is neither `RedisStreams` nor `RedisPubSub`, the alias is one plain instance under its own name on that topic, as before the flavors. `CacheFactory.ProviderNames` lists an alias only while it serves its own instance, and otherwise lists the flavor.

Streams keeps the invalidations a node missed while it was disconnected and replays them when it reconnects. Pub/Sub is fire-and-forget. It has lower latency and stores no messages, so a node that is disconnected loses what was sent meanwhile. Use it for caches where a lost invalidation is acceptable, such as short local lifetimes or another refresh path.

The two flavors keep separate memory tiers and invalidate over different transports. Reading and writing the same keys with the same value type through both misses invalidations, so give each key to one flavor.

## When the server has no Streams

Streams is the default transport, and the library does not assume the server runs it. Each connection probes once, by behaviour and never by `INFO`: it creates a consumer group on a throwaway key under the streams prefix (`XGROUP CREATE ... MKSTREAM`), deletes the key, and checks that a stream deleted and written again answers `NOGROUP` to `XREADGROUP`. A server that refuses `XGROUP` (an unknown command, or `NOPERM` for a user that may not run it) has no usable Streams. A command the server refuses later (`XADD`, `XREADGROUP`, `XGROUP`) counts the same way. Timeouts, `LOADING` and `READONLY` decide nothing: the probe tries again with a growing delay.

What happens then is `RedisStreamsTopicOptions.StreamsUnsupported`, app-wide (a per-topic entry is ignored):

| Value | Behaviour |
| --- | --- |
| `PubSub` (default) | The Streams topics broadcast over plain Pub/Sub, with one warning. Pub/Sub does not have to be enabled: `AddRedisStreams` registers it as a standby the fallback uses, and `TopicFactory` still never picks it for a topic of its own. |
| `Disable` | Broadcast for the topic turns off, with one warning. This node neither sends nor receives invalidations. |
| `Fail` | Host start fails when a probe within 2 s proves Streams are missing. A server that is down at start never fails it. After start the topics stay as they are and log one error. |

The order is Streams, then Pub/Sub, then off. A server that refuses Pub/Sub as well (a user without `PUBLISH` and `SUBSCRIBE`) turns the topic off, with one error. An off topic publishes `true`, like `NullTopic`.

The doorbell switches too. A server that refuses `SPUBLISH`/`SSUBSCRIBE` moves the Streams doorbell (`NotifyShardedPubSub: true`) to plain `PUBLISH`/`SUBSCRIBE`, with one warning, and the topic goes on reading its stream.

Kvrocks accepts the Streams commands but keeps the consumer groups of a deleted stream, which the reader does not expect. The probe detects it and sends the topics to Pub/Sub. Set `UseStreamsOnQuirkServers: true` to skip that check and run Streams on such a server anyway.

What an app sees:

- Streams topics start on Streams without waiting for the probe, so on a normal Redis nothing changes. On a server without Streams, writes made in the first milliseconds, before the probe decides, can return `false`. The topic then moves and later writes go out over Pub/Sub.
- A topic that leaves a transport it had used tells its subscribers once that events were missed (`MissedEventsReason.Lost`), so the local tier clears. A Kvrocks node at startup sees this once.
- Telemetry. Topic metrics (`Caching.Stats.Topic.<name>.Write` and `.Read`) carry a `Transport` tag: `streams`, `pubsub` or `off`. Each switch tracks one `Caching.Stats.TransportChanged` event with `TopicName`, `From`, `To` and `Reason`.
- Mixed server types in one fleet are not supported. Nodes of one app must reach servers of one kind: a node on Streams does not hear a node that fell back to Pub/Sub, or the reverse.
- Entries already on streams stay in place. Nothing removes the stream keys of a topic that left Streams, so delete them by hand once no node uses them.

## App-wide options

See [reference/settings.md](../reference/settings.md) for the full set. The tables below list every field with its shipped default and whether a per-topic entry can override it.

### `RedisStreamsTopicOptions`

| Field | Default | Per-topic | Notes |
| --- | --- | --- | --- |
| `Enabled` | `true` | No | App-wide provider toggle. |
| `MaxLength` | `32768` | Yes | `XADD MAXLEN ~` cap (server-side trim); `null` never trims. |
| `Limit` | `1024` | Yes | Not used by the stream reader or the publisher. |
| `PollBatchSize` | `1024` | Yes | Entries one `XREADGROUP` asks for. |
| `FieldName` | `"event"` | Yes | Redis stream field name for the payload. |
| `AutoAck` | `false` | Yes | Reads with `NOACK` and sends no `XACK`, so no pending list grows. A read that fails after Redis may have delivered it is reported as missed events. |
| `PollInterval` | `250 ms` | Yes | `XREADGROUP` cadence while the doorbell is not live. |
| `NotifiedPollInterval` | `1 s`, or `PollInterval` when that is set | Yes | `XREADGROUP` cadence while the doorbell subscription is live; must be at least `PollInterval`. |
| `IdlePollInterval` | `5 s` when the live cadence is longer than `PollInterval`, otherwise the live cadence | Yes | Longest `XREADGROUP` wait on a stream that stays idle while the doorbell subscription is live. The wait doubles from `NotifiedPollInterval` up to this value, and a doorbell or an entry of another node brings it back. At or below `NotifiedPollInterval` it keeps one cadence. The wait stays within half of `Redis:FormatNegotiation:LivenessWindow`. |
| `MinReadInterval` | `null` | Yes | Spacing between two reads of the stream that a doorbell causes, a random 80 to 100% of the value each time; `null` or zero reads at once. See [Read spacing](#read-spacing-minreadinterval). |
| `RedisStreamKeyStrategy` | `null` | Yes | Code-only `IRedisStreamKeyStrategy`. |
| `ConsumerCapacity` | `2048` | Yes | Bounded channel capacity. |
| `FullMode` | `Wait` | Yes | `BoundedChannelFullMode` for backpressure. |
| `SlowObserverThreshold` | `250 ms` | Yes | Log threshold for slow observers. |
| `ConnectionMonitorEnabled` | `null` | No | Enables connection monitor at provider construction. |
| `TrackStatistics` | `false` | No | Emit telemetry metrics for streams and consumer groups. |
| `MaintainerEnabled` | `true` | No | Register `RedisStreamHealthMaintainer`. |
| `MaintainerCheckInterval` | `30 min` | No | Maintainer timer period; also caps the delay of the first pass. |
| `MaintainerTrimInterval` | `1 h` | No | Age threshold for entry trimming. |
| `MaintainerQuarantineInterval` | `1 h` | No | Quarantine window before consumer group deletion. |
| `MaintainerSearchPattern` | `null` | No | SCAN pattern to discover streams. |
| `ProfilerEnabled` | `false` | Yes | Enable Redis command profiling. |
| `EmitStreamReceivedEvent` | `false` | Yes | Emit a telemetry event per received stream entry. |
| `NotifyEnabled` | `true` | Yes | Notify doorbell via Pub/Sub; `false` polls only. |
| `StreamsUnsupported` | `PubSub` | No | What a server without Streams gets: `PubSub`, `Disable` or `Fail`. See [When the server has no Streams](#when-the-server-has-no-streams). |
| `UseStreamsOnQuirkServers` | `false` | No | Skip the probe check that sends a Kvrocks-like server to Pub/Sub. |
| `NotifyMinInterval` | zero | Yes | Least time between two doorbells. Keep zero where a stale entry is wrong. See [Doorbell spacing](#doorbell-spacing-notifymininterval). |
| `NotifyChannelStrategy` | `null` | Yes | Code-only `IRedisChannelStrategy` for the channel. |
| `NotifyChannelName` | `"notify"` | Yes | Channel suffix used by the default strategy. |
| `NotifyShardedPubSub` | `false` | Yes | Use sharded Pub/Sub (Redis 7.0+). |
| `NotifySubscriberTimeout` | multiplexer timeout | Yes | Resubscribe interval. |
| `NotifySubscriberDueTime` | half of timeout | Yes | First-subscribe delay. |

A consumer group is named for its node, so the maintainer also removes a group whose node has left, even when the group is caught up on a quiet stream. Once per pass, and only when a stream has a group with consumers, it reads the node list (one `TIME` and `HGETALL`). Only when every primary is connected and runs Redis 7.2 or later (where a consumer's idle time counts every read attempt, so a live owner that restarted is not mistaken for a gone one) does it judge a group at all. Before that, groups are kept unless they are stuck.

A group is departed when its node's entry says it left (`left=1`) or is older than the node list's gone window. A node whose entry was already pruned counts as departed only when the node list was read, some node in it is fresh, and every consumer of the group has been idle longer than the gone window and `MaintainerQuarantineInterval`; that costs one `XINFO CONSUMERS` per such group. Anything else is kept, including every group while the node list cannot be read.

A departed group is quarantined first. After `MaintainerQuarantineInterval` the maintainer checks that it still holds its lock and reads the node list again, then deletes the group in one script on the stream's server that refuses if any of its consumers read within the quarantine (or within the idle horizon, for a pruned owner), so an owner that came back keeps its group. When scripts are refused, an entry's age may come from another server's clock, so no entry counts as stale then; the metric `Caching.Stats.DepartedGroupDeleted` counts deletions by `Reason` (`left`, `stale`, `absent_idle`).

### `RedisPubSubTopicOptions`

| Field | Default | Per-topic | Notes |
| --- | --- | --- | --- |
| `Enabled` | `true` | No | App-wide provider toggle. Set `false` to register no Pub/Sub topic provider. |
| `RedisChannelStrategy` | `null` | Yes | Code-only `IRedisChannelStrategy`. |
| `ConsumerCapacity` | `2048` | Yes | Bounded channel capacity. |
| `FullMode` | `Wait` | Yes | `BoundedChannelFullMode` for backpressure. |
| `SlowObserverThreshold` | `250 ms` | Yes | Log threshold for slow observers. |
| `ConnectionMonitorEnabled` | `null` | No | Enables connection monitor at provider construction. |
| `SubscriberTimeout` | multiplexer timeout | Yes | Resubscribe interval. |
| `SubscriberDueTime` | half of timeout | Yes | First-subscribe delay. |

### `MaxLength` vs `PollBatchSize`

Both touch how many entries move through the consumer pipeline, but at different layers (`Limit` is not used):

- `MaxLength` (default 32768) is a server-side cap. `XADD MAXLEN ~` trims the stream to about this many entries. The trim is approximate, so Redis can let the stream exceed the value for a while. Tune it to bound Redis memory usage on the stream key. Entries trimmed before a node read them are reported as a loss (see [Troubleshooting](#troubleshooting)), so size it for the topic's burst traffic; a node's own entries are read at the poll, or every `MaxLength / 2` of its own publishes, whichever comes first.
- `Limit` (default 1024) is not used by the stream reader or the publisher.
- `PollBatchSize` (default 1024) is the `COUNT` of each `XREADGROUP`. A full batch is read again at once, so a smaller batch costs a round trip per batch while catching up, not throughput. Its reply travels on the connection the cache shares, and the commands behind it wait for it, so keep a full batch's reply well within the connection's timeout: at a few hundred bytes an entry, 1024 entries are a few hundred KiB. Lower it with a short `syncTimeout`/`asyncTimeout` on a small server.

For most services the defaults are fine. Tune `MaxLength` first if you see Redis memory pressure on stream keys, and `PollBatchSize` if `XREADGROUP` calls time out while a node catches up.

## Per-topic overrides

App-wide options under `Broadcast:RedisStreams` and `Broadcast:RedisPubSub` apply to every topic the app produces. To override individual fields for a specific topic, add entries under `Topics[]`:

```jsonc
"Caching": {
  "Broadcast": {
    "RedisStreams": {
      "MaxLength": 32768,
      "Topics": [
        { "Name": "ilist:simplefolder", "MaxLength": 131072, "PollInterval": "0:00:00.050" },
        { "Name": "orders",             "NotifyEnabled": true,  "ConsumerCapacity": 8192     }
      ]
    },
    "RedisPubSub": {
      "Topics": [
        { "Name": "orders", "SlowObserverThreshold": "0:00:00.100" }
      ]
    }
  }
}
```

Environment-variable form follows `IConfiguration`'s array indexing (useful in Kubernetes `env:` blocks or Azure App Service application settings):

```
Caching__Broadcast__RedisStreams__Topics__0__Name=ilist:simplefolder
Caching__Broadcast__RedisStreams__Topics__0__MaxLength=131072
Caching__Broadcast__RedisStreams__Topics__1__Name=orders
Caching__Broadcast__RedisStreams__Topics__1__NotifyEnabled=true
```

`Name` is matched case-insensitively against the resolved `TopicKey.Name`. When two entries share a name, the last one wins. This matches `IConfiguration` semantics, so a layered source like `appsettings.Production.json` overriding `appsettings.json` works without surprises. Entries with a missing or blank `Name` are skipped, and a Debug-level message is logged with the offending section path.

Topics are an array, not a dictionary, because topic names commonly contain `:` (for example `ilist:simplefolder`). Using the name as a dictionary key would conflict with `IConfiguration`'s `:` path separator, breaking any key strategy that uses colons.

## Code-side overrides

For overrides that cannot bind from JSON, such as strategy instances or values computed at startup, use the builder API:

```csharp
builder.Host.ConfigureCaching(x => x
    .AddRedisConnection()
    .AddBroadcast()
    .ConfigureRedisStreamsTopic("orders", opt =>
    {
        opt.MaxLength = 131_072;
        opt.RedisStreamKeyStrategy = new MyCustomStreamKeyStrategy();
    })
    .ConfigureRedisPubSubTopic("orders", opt =>
    {
        opt.RedisChannelStrategy = new MyCustomChannelStrategy();
    }));
```

Call `AddRedisStreams` (or `AddBroadcast`, which calls both) before any `ConfigureRedisStreamsTopic`. The registry binds to the configuration section that `AddRedis*` was given, so the order matters when a custom section name is used. Calling `ConfigureRedis*Topic` before the corresponding `AddRedis*` throws `InvalidOperationException`.

Multiple `ConfigureRedis*Topic` calls for the same topic name run in registration order against the same resolved options instance. For fields touched by more than one action, the last call wins, matching `services.Configure<T>` semantics. This lets a base library set defaults and a consuming app layer additional overrides on top without losing either.

For each topic the resolved options are computed in this order:

1. App-wide defaults from `Broadcast:RedisStreams` / `Broadcast:RedisPubSub`.
2. The last matching entry under `Topics[]` (bound via `IConfigurationSection.Bind`).
3. Every `ConfigureRedis*Topic` action in registration order (code wins on overlapping fields).

The result is snapshotted when the topic is first created. Per-topic configuration changes made after that point are not reapplied to existing topics.

## App-wide-only fields

Some options are read at provider construction or by singleton hosted services. Setting them in a `Topics[]` entry or in a `ConfigureRedis*Topic` action is accepted by the API but has no effect on the already-constructed provider or service.

These fields are app-wide on both `RedisStreamsTopicOptions` and `RedisPubSubTopicOptions`:

- `Enabled` controls whether the provider is registered at all. It is read once during `AddRedisStreams` / `AddRedisPubSub`.
- `ConnectionMonitorEnabled` wires the connection monitor at provider construction.

These fields are app-wide on `RedisStreamsTopicOptions` only:

- `TrackStatistics` enables telemetry tracking across all streams. It is read at maintainer construction.
- `MaintainerEnabled` gates `RedisStreamHealthMaintainer` registration. It is read during `AddRedisStreams`.
- `MaintainerCheckInterval` is the maintainer timer period and the cap on the delay of the first pass. It is checked at `StartAsync`, where a value of zero or less, or one over about 49 days, is refused. It is read when the maintainer starts its first pass.
- `MaintainerTrimInterval` is the age threshold for stream entry trimming. It is read per maintainer cycle.
- `MaintainerQuarantineInterval` is the quarantine window for empty consumer groups. It is read per maintainer cycle.
- `MaintainerSearchPattern` is the SCAN pattern used to discover streams. It is resolved once at `Initialize`.
- `StreamsUnsupported` is what a server without Streams gets. See [When the server has no Streams](#when-the-server-has-no-streams).
- `UseStreamsOnQuirkServers` skips the probe check that sends a Kvrocks-like server to Pub/Sub.

Everything else (`MaxLength`, `PollBatchSize`, `PollInterval`, `NotifiedPollInterval`, `ConsumerCapacity`, `FullMode`, `SlowObserverThreshold`, every `Notify*` field, etc.) is honored per-topic.

## Notify doorbell

`RedisStreamsTopic` polls at `PollInterval` (default 250 ms) until its doorbell subscription is live, and at `NotifiedPollInterval` while it is: 1 s by default, or `PollInterval` when `PollInterval` is set (a `PollInterval` key in configuration counts as set, even at 250 ms). `NotifyEnabled` (default `true`) adds a Pub/Sub channel that the publisher fires immediately after each `XADD`. The other nodes wake up and call `XREADGROUP` right away instead of waiting for the next poll tick, so an invalidation reaches them in a few network round trips rather than up to one poll interval later. The periodic poll continues in parallel as a safety net. Each poll wait lasts a random 80 to 100% of its interval, so readers that one event started together, such as a reconnect of every node, do not keep reading at the same moment. A notification that is lost while the subscription still looks live (a dropped `PUBLISH`) adds at most one poll interval of latency. Set `NotifyEnabled: false` to poll only, for example where the Pub/Sub subscription count matters (see below).

A read that fails, as every read does while Redis is down, is retried three times at `PollInterval` and then with a doubling back-off capped at 30 s; the connection coming back ends the back-off at once, whether or not the connection monitor is on.

What a broadcast costs on the server: the `XADD`, one fire-and-forget `PUBLISH`, and on every *other* node one read and one `XACK`. On Redis 7 or later the read is one script (`XINFO STREAM` and `XREADGROUP`, one round trip). Below 7 the `XINFO STREAM` is pipelined with a plain `XREADGROUP` on the same connection, also one round trip. The doorbell carries the publisher's consumer name, so the publishing node does not wake for its own ring. Its own entries are never dispatched. The poll, the next ring from another node, or every `MaxLength / 2` of its own publishes reads and acknowledges them.

Every read is checked for a trim past the group's position: a woken node compares the stream's oldest entry and counts (`XINFO STREAM`, O(1)) with the position it knows, while the check that also asks the server for the group's position (`XINFO GROUPS`, which grows with the number of nodes) runs less often: after a reconnect, after a full batch, and on the first read once `IdlePollInterval` has passed since the last one while the doorbell is live, and on every poll while it is not. On Redis 7 or later with scripts refused, every read asks for the position. A doorbell that arrives while a read is in flight is collapsed with any others into one more read.

If the server refuses the subscription (the connection user lacks `SUBSCRIBE` or the channel with `NOPERM`, or the command is disabled), the topic logs one warning and polls only. A connection error is retried at `NotifySubscriberTimeout`, warned about once per streak.

The long interval applies only while the subscription is confirmed live. Before the first subscribe, after a forced reconnect until the topic subscribes again, while a subscription connection is down (a failed command connection does not count), when the server refuses the subscription, and with `NotifyEnabled: false`, the loop polls at `PollInterval`. A connection failure also ends a wait in progress at the long interval. Failure retries stay on `PollInterval`. The `XINFO GROUPS` position check runs at most once per `IdlePollInterval` while the subscription is live, on a busy stream too, and on every poll otherwise. A poll whose wait ran out counts from 80% of these intervals, because its wait can be that short. An idle topic costs about 15 server-executed commands a second per process at 250 ms, 4 at 1 s and 0.8 at 5 s (measured on a single node: 3 topics, 44, 12 and 2.4); the saving levels off near 5 s. 

Set it lower (down to `PollInterval`) to shorten the window a dropped doorbell leaves, or higher to cut the idle cost further.

Only `AddRedisStreams(sectionName)` and the `Topics[]` entries keep an absent `PollInterval` key unset. An app that binds the options itself counts as having set `PollInterval`, because the configuration binder writes it back, so the live cadence stays at `PollInterval`. The ways to bind the options yourself are `AddRedisStreams(o => section.Bind(o))`, `services.Configure<RedisStreamsTopicOptions>(section)` and `ConfigureRedisStreamsTopic(name, o => section.Bind(o))`. Set `NotifiedPollInterval` explicitly there to get the long one.

A reader takes the long interval because its own subscription is live, not because the writers ring. Entries from a writer that does not ring the doorbell reach it up to `NotifiedPollInterval` late instead of `PollInterval`, or up to `IdlePollInterval` late when the stream had been idle. Such a writer has `NotifyEnabled: false`, is another app sharing the stream with other settings, or runs a library version from before the doorbell.

The reader notices this by itself. A wait that began with the doorbell live, ran its whole interval and then found another node's entry, with no doorbell in between, is an unannounced read; several entries found by one read count once. After two of them in a row the reader logs one warning, records the telemetry event `uipath.caching.topic.doorbell_missed` (tag `TopicName`), and polls at `PollInterval` again, as if the doorbell were off. It returns to `NotifiedPollInterval`, recording `uipath.caching.topic.doorbell_recovered`, once a doorbell arrives and no read has been unannounced for 12 notified intervals, or when the subscription is taken again. Any doorbell that arrives between two unannounced reads resets the count, so one doorbell that raced a poll changes nothing.

A stream where no writer rings therefore settles on `PollInterval` after two such reads. A stream that mixes ringing and silent writers may never reach two in a row, so there the silent writers' entries stay up to `NotifiedPollInterval` late, or `IdlePollInterval` on an idle stream: set `NotifiedPollInterval` to `PollInterval`, or keep `PollInterval` set, and leave `IdlePollInterval` unset.

On an idle stream every poll that times out with no doorbell and no entry of another node doubles the next wait, up to `IdlePollInterval`. An entry of another node or a doorbell brings the wait back to `NotifiedPollInterval`, but an empty poll after it doubles it again. So until the reader has seen two unannounced reads, each sparse entry of a silent writer can be up to `IdlePollInterval` late.

Do not raise `PollInterval` for this: it also paces the fallback, so a topic without a live doorbell would poll slowly too.

The notify feature uses one Pub/Sub subscription per topic per node. At modest topic counts (tens of topics, hundreds of nodes) the subscription count is negligible. At very high topic × node products (thousands of topics, thousands of nodes), consider whether the subscription fan-out pressure on the Redis Pub/Sub bus outweighs the polling savings. In those cases, `NotifyEnabled: false` with a `PollInterval` of 250 to 500 ms may produce fewer total round-trips.

On a Redis Cluster a plain `PUBLISH` is forwarded over the cluster bus to every node, whichever node the subscribers sit on. That is one small message per broadcast per node, and it is what the default does on a cluster too, because sharded Pub/Sub needs Redis 7.0 and a stream key whose hash tag the channel can share, neither of which the library can assume. Where both hold, `NotifyShardedPubSub: true` keeps the doorbell on the stream's shard (see below).

### Doorbell spacing (`NotifyMinInterval`)

> [!IMPORTANT]
> Keep `NotifyMinInterval` at zero, the default, for any cache where a stale entry is wrong: permissions and access rules, addresses or routes that change often, anything a security or correctness decision reads.
> A positive value holds back the doorbell, so every other node keeps serving the old value for up to that long after a write (about 15 ms at least on Windows, because of the timer's resolution).

At zero the first ring goes out at once, and the rings that arrive while a doorbell is in flight fold into one more, so there are never more doorbells than writes. A positive value also holds the next doorbell until that much time has passed since the last one. No entry is lost either way: a delayed doorbell wakes the other nodes, and they read every entry the stream holds.

Raise it only for a topic with a steady stream of writes where a few milliseconds of staleness is acceptable. There, 5 ms sends far fewer doorbells and uses less CPU on every node. Set it per topic in `Topics[]` so the caches that must stay at zero keep it.

### Read spacing (`MinReadInterval`)

> [!IMPORTANT]
> Leave `MinReadInterval` unset for any cache where a stale entry is wrong. With a value, this node keeps serving the old value for up to that long after another node's write.

A node reads a stream after each doorbell of another node. With many nodes, many streams and steady writes, these reads can load the Redis server far more than the writes do. `MinReadInterval` spaces them: from the start of one read of a stream to the start of the next passes 80 to 100% of the value. A doorbell that arrives sooner is not lost: the read runs when the time has passed, once, however many doorbells arrived. A doorbell that arrives later is answered at once. At 200 ms, for example, a node reads each busy stream about 5 to 6 times a second at most.

- It works on the reading node. `NotifyMinInterval` works on the writing node, and each writer spaces only its own doorbells, so many writers still wake a reader often.
- Each wait lasts a random 80 to 100% of the value. One event can start the readers of all nodes together, for example a reconnect after a failover. With equal waits they would all read at the same moment again and again, and each such burst holds up the other commands of the server.
- It delays only the reads a doorbell causes, and adds none. Without a doorbell the waits stay as described above.
- These reads do not wait for it: the read after a full batch (`PollBatchSize`), the first read, a retry after a failure, the read after a reconnect or after the doorbell subscription is lost or taken again, and the read this node makes so that a trim does not reach its own entries.
- It is at most the live cadence: `NotifiedPollInterval`, or 1 s when neither that nor `PollInterval` is set. An app that sets only `PollInterval`, or counts as having set it, can use at most `PollInterval`. A larger value is refused at startup or when the topic is made.
- While the reader waits at `PollInterval`, because the doorbell is not live or does not deliver, a doorbell is held for at most `PollInterval`.
- Keep `MaxLength` well above the number of entries all nodes write in that time. Otherwise a trim can remove entries before this node reads them, and it then reports missed events.

### Channel naming

By default the notify channel name is the stream's Redis key joined with `NotifyChannelName` (default `"notify"`) using `CacheOptions.Separator`. The separator and the name suffix are lowercased at construction time; the stream key itself is not modified by the channel strategy (its casing is controlled by the key strategy). For example, if the stream key is `app:st:topicA` and the separator is `:`, the channel is `app:st:topicA:notify`. Override the channel entirely by assigning a custom `IRedisChannelStrategy` to `NotifyChannelStrategy` (code-only; `IRedisChannelStrategy` instances are not JSON-bindable).

Changing `NotifyChannelName` to an empty or whitespace string falls back to `"notify"`. The strategy guards against blank names so the default always produces a valid channel.

### Sharded Pub/Sub (Redis 7+)

Set `NotifyShardedPubSub: true` to use `SPUBLISH`/`SSUBSCRIBE` so the doorbell message does not fan out across every cluster node. The default sharded strategy (`StreamSuffixShardedChannelStrategy`) ensures the channel and stream key hash to the same Redis Cluster slot:

- A stream key with a valid hash tag (for example `app:st:{topicA}`): the channel inherits it verbatim, `app:st:{topicA}:notify`. A valid hash tag is a non-empty string between the first `{` and the next `}`.
- A stream key with no `{` or `}` characters (for example `app:st:topicA`): the strategy wraps the entire key in braces, `{app:st:topicA}:notify`. CRC16 of the wrapped tag content equals CRC16 of the bare key, so channel and stream land on the same slot.

Stream keys that contain `{`/`}` but do not form a valid non-empty hash tag (e.g. `app:st:{}topicA` or `app:st:{topicA` with no closing brace) are rejected at topic construction with `InvalidOperationException`. No safe slot-preserving wrapping exists for these patterns. Either supply a custom `IRedisStreamKeyStrategy` that produces well-formed hash tags, or assign a custom `IRedisChannelStrategy` to `NotifyChannelStrategy` to take full control of channel naming.

### Notify options reference

| Option | Default | Notes |
| --- | --- | --- |
| `NotifyEnabled` | `true` | `false` polls only. |
| `NotifyMinInterval` | zero | Least time between two doorbells, at most 1 s. Keep zero where a stale entry is wrong. |
| `MinReadInterval` | `null` | Spacing between two reads that a doorbell causes (80 to 100% of the value), at most the live cadence. Leave it unset where a stale entry is wrong. |
| `NotifyChannelStrategy` | `null` | Code-only `IRedisChannelStrategy` override. When `null`, channel = stream key joined with `NotifyChannelName` via `CacheOptions.Separator`. |
| `NotifyChannelName` | `"notify"` | Suffix appended to the stream's Redis key by the default strategy. Empty/whitespace falls back to `"notify"`. Ignored when `NotifyChannelStrategy` is set. |
| `NotifyShardedPubSub` | `false` | When `true`, uses sharded Pub/Sub (`SPUBLISH`/`SSUBSCRIBE`; requires Redis 7.0+). Ignored when `NotifyChannelStrategy` is set. |
| `NotifySubscriberTimeout` | multiplexer timeout | Resubscribe interval if `Subscribe` fails (5 s until the connection is up). |
| `NotifySubscriberDueTime` | half of `NotifySubscriberTimeout` | First-attempt delay before the initial subscribe. |

## Stream maintainer

`RedisPubSubTopic<T>` and `RedisStreamsTopic<T>` implement `ITopicSubscriptionState`: `IsSubscribed` is true once the server confirmed the Pub/Sub subscription, or while a Streams topic's consumer group existed at its last read, its connector is connected, its reader runs and its last read succeeded. It is a point in time, not a loss signal (`IMissedEventsObserver` is), and a Streams topic replays what the stream retained after a reconnect. A group deleted on the server goes unnoticed until the next read, so `IsSubscribed` can stay true that long. A decorator of a topic must forward the interface. A Streams topic that fell back to Pub/Sub reports the Pub/Sub topic's state; one that is off reports `false`.

`RedisStreamHealthMaintainer` is a singleton hosted service. Its first pass runs 1 to 5 minutes after start, at a random point so nodes do not all start together, or after `MaintainerCheckInterval` when that is shorter. After that it wakes on a `PeriodicTimer` every `MaintainerCheckInterval` (default 30 min). On each cycle it acquires a distributed lock, so only one instance in the cluster does the work. Then it does three things:

1. It trims entries older than `MaintainerTrimInterval` (default 1 h) using `XTRIM MINID` on Redis 6.2+ or falls back to timestamp-based `XDEL` on older versions. Set `MaintainerTrimInterval` to a value greater than `InMemoryRedis.LocalMaxExpiration`; trimming entries before all consumer groups have read them can cause missed invalidations on slow consumers.
2. It quarantines consumer groups by recording them with a timestamp in a hash key, and permanently deletes them once they have been quarantined for longer than `MaintainerQuarantineInterval` (default 1 h). Two conditions quarantine a group: having no consumers at all, and having consumers whose last-delivered-id is older than `MaintainerTrimInterval`. Both serve the same interval, measured from the recorded timestamp rather than from the pass that observes it, so overlapping passes cannot shorten it. Groups that recover between cycles are removed from quarantine automatically.
3. It deletes streams with no consumer groups if the stream has not received a new entry within `MaintainerQuarantineInterval`.

### How streams are discovered

`SCAN` is server-scoped: its cursor walks the keyspace of the one server it is sent to, and it carries no key for the
client to route by. The maintainer therefore sends a scan to every connected primary, each on its own cursor, and
merges the results. On a Redis Cluster that is the only way to see a stream whose slot lives on another shard. The
scans run concurrently, so a pass costs the slowest shard rather than the sum of all of them, and a primary that
cannot be reached costs only its own streams for that cycle instead of aborting the pass. Everything after discovery
(`XINFO`, `XTRIM`, the quarantine hash, the deletes) is keyed, so the client already routes it to the owning shard.

Primaries come from `IRedisConnector.GetPrimaries()`. It is a defaulted interface member returning an empty sequence,
so for a custom `IRedisConnector` that does not override it the maintainer takes the connected primaries of
`Database.Multiplexer` instead. Each is scanned in the connector's database (`Database.Database`). Only when neither
source names a primary does it scan the routed server. That is correct on a single server, but on a cluster it reaches one
shard. The maintainer logs a warning whenever it takes that path, and an error naming the endpoint whenever a primary
cannot be scanned.

### Setting a custom search pattern

For services that use a non-default stream key strategy, set `MaintainerSearchPattern` to scope the SCAN to only the keys your app owns. Without it the maintainer derives a pattern from `RedisStreamKeyStrategy` (defaulting to `PrefixStrategy` with `RedisKeyspaces.Streams`), which covers the standard key layout but may pick up keys from other apps sharing the same Redis instance if the key prefix is not unique enough.

For example, a service using `PrefixStrategy` can derive the scan pattern at startup and stamp it onto the options before binding:

```csharp
void Configure(ICachingBuilder builder) => builder
    .AddRedisStreams(opt =>
    {
        var cacheOptions = new CacheOptions { KeyNamespace = appShortName };
        var keyFactory = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions);
        opt.MaintainerSearchPattern = keyFactory.GetRedisKey("*").ToString();
    });
```

An explicit pattern is used as written, so behind a connector whose database applies `WithKeyPrefix` it must start with
that prefix too: SCAN matches the keys as stored. The derived pattern adds the connector's prefix by itself.

### Operational considerations

The maintainer is enabled by default (`MaintainerEnabled: true`). Disable it (`MaintainerEnabled: false`) only when another process or operator is responsible for stream lifecycle management in your cluster, for example a centralized platform team running a dedicated maintenance job. Without trimming, streams grow unbounded and eventually exhaust Redis memory allocations. Without quarantine cleanup, abandoned consumer groups from decommissioned pod replicas accumulate and slow down `XREADGROUP` fan-out for every active reader on that stream.

When running with multiple replicas, the distributed lock (`MaintainerCheckInterval` as the lock TTL) ensures only one replica performs maintenance per cycle. A replica that fails to acquire the lock exits the cycle immediately and tries again on the next tick.

## Complete example

A service that uses Redis Streams with the notify doorbell enabled on a high-traffic topic and custom per-topic settings:

```jsonc
// appsettings.json
"Caching": {
  "KeyNamespace": "orders-svc",
  "BroadcastEnabled": true,
  "Broadcast": {
    "RedisStreams": {
      "Enabled": true,
      "MaxLength": 32768,
      "PollInterval": "0:00:00.250",
      "NotifiedPollInterval": "0:00:01.000",
      "MaintainerEnabled": true,
      "MaintainerCheckInterval": "0:30:00",
      "MaintainerTrimInterval": "1:00:00",
      "MaintainerQuarantineInterval": "1:00:00",
      "Topics": [
        {
          "Name": "orders",
          "MaxLength": 131072,
          "NotifyEnabled": true,
          "ConsumerCapacity": 8192
        }
      ]
    }
  }
}
```

```csharp
// Program.cs
builder.Host.ConfigureCaching(x => x
    .AddRedisConnection()
    .AddBroadcast()
    .AddRedis()
    .AddInMemoryRedis());
```

With this configuration:

- All topics poll every second while their doorbell is live (`NotifiedPollInterval`, because notify wakes consumers sooner) and every 250 ms otherwise.
- The `orders` topic has a larger stream cap (131072 entries) and a larger consumer channel (8192).
- The `orders` topic uses the notify doorbell. After every `XADD` a Pub/Sub message wakes consumers immediately, so the 1-second poll is only a fallback.
- The stream maintainer runs every 30 minutes, trims entries older than 1 hour, and quarantines empty consumer groups for up to 1 hour before deleting them.

## Troubleshooting

Local entries are stale after a write from another node. Check that `BroadcastEnabled` is `true` and that `RedisStreams:Enabled` is `true` (the default). Confirm that all nodes share the same `KeyNamespace`. Stream keys are prefixed with it, so nodes with different `KeyNamespace` values write to different streams and never receive each other's invalidations.

Also confirm that the consumer group for each node is active: run `XINFO GROUPS <stream-key>` and verify `consumers` > 0 and `lag` is not growing.

The consumer channel is full (`FullMode: Wait` blocks writes, `FullMode: DropOldest` drops entries). Raise `ConsumerCapacity` for the topic or increase the number of consumer threads. A full channel usually indicates a slow observer, so check `SlowObserverThreshold` warnings in the logs. The logged duration is the time the observer held the channel slot; values consistently above `PollInterval` mean the observer cannot keep up.

The notify doorbell is not waking consumers. Verify `NotifyEnabled` is not set to `false` for the topic. Check that the Redis connection multiplexer can subscribe. Subscribe failures are retried on `NotifySubscriberTimeout`; watch for subscribe-error log lines. For Redis Cluster, confirm that the stream key and notify channel fall on the same slot by inspecting `CLUSTER KEYSLOT <stream-key>` and `CLUSTER KEYSLOT <channel-name>`.

Sharded Pub/Sub fails at topic construction with `InvalidOperationException`. The stream key contains `{` or `}` but not a valid non-empty hash tag. Either fix the key strategy to produce a well-formed `{tag}`, or set `NotifyChannelStrategy` to a custom implementation that resolves the channel independently of the key.

The stream maintainer is not trimming old entries. Confirm `MaintainerEnabled: true` and that `StartAsync` was called (the service host calls it on startup). Check that `MaintainerTrimInterval` is set appropriately. The default is 1 hour, and entries must be older than this to be trimmed. On Redis < 6.2, `XTRIM MINID` is not available and trimming falls back to a less efficient path; consider upgrading Redis.

Some streams are trimmed and others are not, on the same cluster and the same options. Versions before the per-primary scan (2.0.0 and earlier) discovered streams with a single server-scoped `SCAN`, which
reached one primary only. On a Redis Cluster every stream whose slot lived on another shard was never trimmed, and
its consumer groups were never deleted and the stream itself never deleted; its size was held only by the `MAXLEN` each `XADD` carries, so it retained the last
`MaxLength` entries (32,768 by default) rather than `MaintainerTrimInterval`, on a key with no TTL. Which streams were
affected moved whenever the cluster was resized and slots were remapped. Upgrade to a version with the per-primary
scan; there is no configuration that works around it.

Consumer groups from decommissioned pods accumulate. These are cleaned up by the maintainer's quarantine logic. A group with no consumers is quarantined on the first cycle it is observed and deleted after `MaintainerQuarantineInterval` (default 1 h). If groups are accumulating faster than they are being cleaned up, lower `MaintainerCheckInterval` to run maintenance more frequently.

`ERR unknown command` from the fetch loop against a Redis-compatible backend. The server does not run Streams. Microsoft Garnet is the common case: it has no stream commands at all, neither writes nor reads. By default the library finds this by itself, logs one warning and moves the Streams topics to Pub/Sub (see [When the server has no Streams](#when-the-server-has-no-streams)). The error still shows when `StreamsUnsupported` is `Fail`: the fetch loop reports it once at `Critical` and retries every 30 s instead of once per `PollInterval`, so the log does not flood, and this node receives no invalidations over Streams.

To choose another outcome, set `StreamsUnsupported: Disable` to keep both tiers without invalidation, set `InMemoryRedis:BroadcastEnable: false`, or disable broadcast app-wide with `BroadcastEnabled: false`.

Note that `RedisStreams:Enabled: false` is worth setting alongside either of the last two, otherwise `RedisStreamHealthMaintainer` still starts. It skips its checks while the server is known not to run Streams.

The `MaintainerSearchPattern` warning says SCAN is matching keys outside this app. Set an explicit `MaintainerSearchPattern` scoped to your app's stream key prefix. Use `PrefixStrategy.GetRedisKey("*")` to derive the correct glob at startup, as shown in the [Setting a custom search pattern](#setting-a-custom-search-pattern) section above.

## Related

- [reference/settings.md](../reference/settings.md): full binding reference for every option above.
- [reference/interfaces.md](../reference/interfaces.md): `IRedisStreamKeyStrategy`, `IRedisChannelStrategy`, `ITopicProvider`.
- [concepts.md](../concepts.md): why the local tier exists and where broadcast fits in the multilayer architecture.
- [how-to/resilience.md](resilience.md): connection monitor and retry pipeline that broadcast providers inherit.
