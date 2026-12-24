# Telemetry and strategies

Two telemetry paths and five customization seams. The two telemetry paths are complementary. The OpenTelemetry adapter routes cache-semantic signals through `ICachingTelemetryProvider`. Redis-command instrumentation is layered on through the multiplexer-factory hook, and it is mutually exclusive with the StackExchange.Redis profiler.

## OpenTelemetry adapter

`.AddOpenTelemetry()` on the caching builder registers `UiPath.Caching.OpenTelemetry.CachingTelemetryProvider` as the `ICachingTelemetryProvider` implementation. The provider is backed by a `System.Diagnostics.ActivitySource` and a `Meter`, both named `UiPath.Caching`.

- `TrackDependency` starts an `Activity` on that source only while something listens to it.
- `TrackException` annotates the current activity, whichever source started it, but only when that activity requests all data (`IsAllDataRequested`).
- `TrackMetric`, `TrackEvent`, `TrackException` and the hit/miss counters record on instruments from that `Meter`, only while a listener is attached to the instrument.

Tag bags arrive as `TelemetryTags<T>` and are enumerated directly into the activity or measurement, so no allocation occurs on the hot path when there are no tags.

You collect these signals the same way you collect any other OTel source. Add the source and meter to your tracer and meter providers by name. In `Program.cs`:

```csharp
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using UiPath.Caching;
using UiPath.Caching.CloudEvents;
using UiPath.Caching.Config;
using UiPath.Caching.OpenTelemetry;
using UiPath.Caching.Polly;
using UiPath.Caching.Redis;

builder.Host.ConfigureCaching(b => b
    .AddRedisConnection()
    .AddBroadcast()
    .AddRedis()
    .AddInMemoryRedis()
    .AddMemory()
    .AddResilienceStrategies()
    .AddCloudEvents()
    .AddOpenTelemetry());                       // registers CachingTelemetryProvider (ActivitySource + Meter "UiPath.Caching")

builder.Services
    .AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddAspNetCoreInstrumentation()
        .AddHttpClientInstrumentation()
        .AddSource("UiPath.Caching"))           // collect the caching ActivitySource
    .WithMetrics(metrics => metrics
        .AddMeter("UiPath.Caching"));           // collect the caching Meter
```

The `AddSource("UiPath.Caching")` / `AddMeter("UiPath.Caching")` calls are what connect the provider's `ActivitySource` and `Meter` to your exporters. Omit them and the signals are emitted but never collected.

### When to bridge instead

If your service has its own platform telemetry surface and you want cache events on it directly, implement `ICachingTelemetryProvider` and register the implementation instead of calling `.AddOpenTelemetry()`. See [Custom `ICachingTelemetryProvider`](#custom-icachingtelemetryprovider) below and [recipes/custom-telemetry-provider.md](../recipes/custom-telemetry-provider.md).

## OpenTelemetry Redis instrumentation

The adapter above emits cache-semantic signals. To also capture raw Redis command spans (timing, command text, slot), add the upstream package `OpenTelemetry.Instrumentation.StackExchangeRedis`. It hooks into the `IConnectionMultiplexer` through `StackExchangeRedisInstrumentation.AddConnection`. The library creates the multiplexer through `IConnectionMultiplexerFactory`, which is the seam for that hook. Registering your own `IConnectionMultiplexerFactory` is the only caching-side change.

See [recipes/opentelemetry-multiplexer-factory.md](../recipes/opentelemetry-multiplexer-factory.md) for the factory implementation and for wiring it in code or with the `ConnectionMultiplexerFactoryType` setting. The sample app has a working copy in `samples/UiPath.Caching.Sample/OpenTelemetryConnectionMultiplexerFactory.cs`.

Two points are easy to miss:

- Redis command instrumentation uses the StackExchange.Redis profiler callback, and a multiplexer takes only one profiling hook. `ProfilerEnabled` in `RedisConnectionOptions` is `false` by default. Leave it off when you use OTel Redis instrumentation, so the two do not contend for the callback.
- `AddRedisInstrumentation` must run before the multiplexer is created. The start-up warm-up creates it at host start (on first cache use when `Caching:StartupWarmUp` is `Off`), after the host has built its service provider. If the instrumentation is registered later, `serviceProvider.GetService<StackExchangeRedisInstrumentation>()` in your factory returns `null` and no spans are emitted.

The type named by `ConnectionMultiplexerFactoryType` must implement `IConnectionMultiplexerFactory`, and the container must be able to construct it. If the setting is blank, or the type cannot be resolved, the library uses the default `ConnectionMultiplexerFactory`. A misformatted assembly-qualified name (for example one missing the `, AssemblyName` suffix) makes `Type.GetType` return `null`, so the library falls back to the default factory with no log warning. After a change, check that OTel Redis spans appear in your tracing backend.

## Custom `ICachingTelemetryProvider`

Reach for this when your service has its own telemetry surface, such as a structured logging pipeline, an internal metrics bus, or a backend you address directly rather than through OpenTelemetry, and you want cache events routed through it. Implement `ICachingTelemetryProvider` directly and register the implementation:

```csharp
services.AddSingleton<ICachingTelemetryProvider, MyBridge>();
```

Skip `.AddOpenTelemetry()` on the caching builder, because the two are mutually exclusive registrations of `ICachingTelemetryProvider`. See [recipes/custom-telemetry-provider.md](../recipes/custom-telemetry-provider.md) for a full implementation skeleton.

### Interface

```csharp
public interface ICachingTelemetryProvider
{
    void TrackDependency(string type, string target, string name, string data,
        DateTimeOffset startTime, TimeSpan duration, string resultCode, bool success,
        TelemetryTags<string> properties = default,
        TelemetryTags<double> metrics = default);

    void TrackEvent(string eventName,
        TelemetryTags<string> properties = default,
        TelemetryTags<double> metrics = default);

    void TrackException(Exception ex,
        TelemetryTags<string> properties = default,
        TelemetryTags<double> metrics = default);

    void TrackMetric(string name, double value,
        TelemetryTags<string> properties = default);
}
```

All four tracking methods accept tag bags as `TelemetryTags<string>` and `TelemetryTags<double>`. The type is a struct that holds up to nine pairs inline and more in one array. Build it from a collection expression such as `[new("key", value)]`, a span or an array. `NullTelemetryProvider` (the default when no `ICachingTelemetryProvider` is registered) is a no-op, and the Redis-tier operation timer and the topic metrics skip their work for it.

The methods have no default bodies, so an implementation writes all four, with an empty body for a signal it drops. The tags are a struct rather than a `ReadOnlySpan` because a proxy generator emits invalid IL for a method that takes a span, and the struct keeps the interface mockable. `TelemetryTags<T>` compares by value, so a mock matches the tags a test expects.

A provider can also implement `ITelemetryListening`. Its `IsListening` property is true when any signal the provider records would be recorded, and false only when none would. The library reads it on every operation, so it must be cheap, thread-safe and never cached. The library skips the Redis-tier operation timer and the topic metrics only when it is false, and it never skips `TrackException`. A provider that does not implement the interface is treated as listening. Per-key read telemetry, stream events and the Redis profiler do not check it. See [recipes/custom-telemetry-provider.md](../recipes/custom-telemetry-provider.md) for the full contract.

### Materializing tags in bridge implementations

When a bridge forwards to a downstream API that expects `IDictionary<string, string>`, use `TelemetryTags.ToDictionaryOrNull` (in `UiPath.Caching.Telemetry`) to materialize the tags. The helper returns `null` (no allocation) for empty tags, and allocates a `Dictionary<TKey, TValue>` only when there are entries:

```csharp
sink.Emit(eventName,
    TelemetryTags.ToDictionaryOrNull(properties),
    TelemetryTags.ToDictionaryOrNull(metrics));
```

The recipe linked above has a complete bridge.

### What the lib emits

The library times each cache operation with a `TelemetryScope`, a struct that reads the cache's `TimeProvider` timestamps, so timing allocates nothing. The operation emits a metric named `Caching.Stats.Hits.<provider>.<method>.<type>` (on a hit) or `Caching.Stats.Misses.<provider>.<method>.<type>` (on a miss), with the elapsed time as the value. The metric is emitted once per operation, and a multi-key read is a hit when any key hit. It carries a `Keys` dimension holding the key count as one of five buckets: `0`, `1`, `2-10`, `11-100` and `>100`.

These hit and miss metrics are one category of signal the library emits through `ICachingTelemetryProvider`. The runtime also calls `TrackEvent` and `TrackException` directly for rehydration outcomes, distributed-lock acquire and release, Redis connection-monitor state changes, and stream receipt events. Redis command telemetry (timing, command text, slot) is captured by the OTel Redis instrumentation through the multiplexer-factory hook, not by `ICachingTelemetryProvider`.

With the OpenTelemetry adapter, the three entry points land on three instruments of the `UiPath.Caching` meter. `TrackMetric` records on the histogram `uipath.caching.metric`, with the metric name as a tag. `TrackEvent` counts on `uipath.caching.event`. `TrackException` counts on `uipath.caching.exception`.

When `RedisCacheOptions.KeyReadTelemetryEnabled` is set, read paths also emit a per-key `Redis` dependency (key in `data`, hit or miss in `resultCode`, a `BatchId` shared across the operation). This keeps per-key read attribution available even though a batched read is a single script or a pipelined pair, which does not surface the individual keys on the wire. It is opt-in because raw keys are high-cardinality. Hash reads emit one dependency per hash key, never per field.

## Masking keys in logs

A cache key is chosen by the caller, so it can be a secret: a session id, a token, an email. The library names keys in
log lines throughout. That makes the lines useful, and it also puts the key in your log store. Masking
decides, per key, whether the line shows it.

Nothing is masked until you say so. Until then the container resolves `NullKeyMaskingPolicy` and every line reads as
it always did.

```csharp
builder.Services.AddCaching(builder.Configuration, b => b
    .AddRedisConnection().AddRedis().AddInMemoryRedis()
    .AddKeyMasking("session:", "user:"));   // these prefixes are secrets
```

`AddKeyMasking()` with no prefix masks every key the built-in policy does not read as a plain identifier. A number or a
GUID stays readable either way, so only `AddKeyMasking(AlwaysMaskKeyMaskingPolicy.Instance)` masks literally every key. A masked
key keeps its first three characters, enough to correlate
two lines about the same entry and not enough to replay it. A key of three characters or fewer keeps none, since
there would be nothing left to hide:

```
Cache missed. generating new myapp:s:session:cos****
```

The prefixes are matched against the key as the caller spelled it, before the `IRedisKeyStrategy` composes the physical
key around it. `ICacheKeyStrategy` is the exception, because it rewrites the key itself rather than the layout around
it. A multilayer cache hands the tier below the key its strategy produced, so with `PrefixCacheKeyStrategy("v2")` the
Redis provider's own lines are judged on `v2:session:...`. The default `DefaultCacheKeyStrategy` returns the key
unchanged, so this only applies if you install one that rewrites. When you do, configure the prefixes as the strategy
spells them (`AddKeyMasking("v2:session:")`), or register a policy of your own that recognizes both.

Two things are deliberately left readable. Everything the key strategy composed around your key stays, so the line
still tells you which application and which keyspace it came from. And a key that is plainly an identifier, a number
or a GUID, stays whole, because a row id in a log line is not a secret and removing it makes the line useless.

### Your own policy

A prefix is not always what separates a secret from an id. Decide it in code instead:

```csharp
public sealed class ByValueTypeMasking : IKeyMaskingPolicy
{
    public bool ShouldMask(in MaskingContext context) => context.ValueType == typeof(SessionData);
}

b.AddKeyMasking<ByValueTypeMasking>();
```

The context carries the caller's key, what the cache holds when the call site knows it, and which provider is logging,
so one policy can answer differently per tier. It returns a bool rather than a string. Rendering stays with the
library, so a policy cannot leak the value it was asked to judge. A policy that throws masks the key rather than taking
the log call down with it.

### What it costs

Nothing on a disabled log level. The generated log methods take a wrapper that renders in `ToString`, so a `Trace`
line that is not written never consults the policy, never masks, and never converts a Redis key to text.

### Where it reaches

Every component that names a key: both caches on every tier, the multilayer local setter, the rehydration
coordinator, the broadcast change token, and the cache event publisher.

`AddDistributedCache` is not subject to your policy. `IDistributedCache` keys belong to the consumer, so the adapter
and the private tiers it configures always mask, whatever the application registered.

## Cache key strategies

### Final key shape on Redis

Three segments are stitched together by the default `IRedisKeyStrategyFactory` before a key hits Redis:

```
<KeyNamespace>:<RedisKeyspace>:<your key after ICacheKeyStrategy>
```

`<RedisKeyspace>` is a short literal from `UiPath.Caching.Redis.RedisKeyspaces` that identifies the Redis data type the key holds:

| Constant | Value | Used for |
|---|---|---|
| `RedisKeyspaces.String` | `s` | `ICache` / `ICache<T>` (Redis STRING via `SET`/`GET`) |
| `RedisKeyspaces.Hash` | `h` | `IHashCache` / `IHashCache<T>` (Redis HASH via `HSET`/`HGET`) |
| `RedisKeyspaces.Streams` | `st` | Redis Streams topic keys (`XADD` / `XREADGROUP`) |
| `RedisKeyspaces.PubSub` | `ps` | Pub/Sub channel names |

Worked example. With `KeyNamespace: "my-service"`, separator `:`, and a typed cache for `User` created with `PrefixCacheKeyStrategy("user")`, the call `cache.SetAsync("42", user, ...)` produces the Redis key `my-service:s:user:42`. The corresponding `IHashCache<UserField>` produces `my-service:h:user:42`. The two cannot collide. The same logical key in code resolves to a different Redis key per cache type, so an `ICache<T>` write (STRING) and an `IHashCache<T>` write (HASH) never produce a `WRONGTYPE` error against the same Redis key. Stream keys (`my-service:st:<topic>`) and Pub/Sub channels (`my-service:ps:<channel>`) live in their own segments for the same reason.

The keyspace segment is inserted by `DefaultRedisKeyStrategyFactory` based on whether the registered cache implements `ICache` or `IHashCache`. Overriding `RedisCacheOptions.RedisKeyStrategyFactory` lets you replace this behavior wholesale. The default is the right call for almost every consumer, so opt out only when you have a legacy Redis layout you must match.

### The `ICacheKeyStrategy` seam

`ICacheKeyStrategy` rewrites the logical key (the third segment above) before the Redis key factory adds the keyspace and app-prefix segments. Two built-ins are provided:

- `DefaultCacheKeyStrategy` is a pass-through. The key reaches the store unmodified, apart from any `KeyNamespace` or `KeyPrefix` prepended by the provider. Typed caches use it unless you pass another strategy.
- `PrefixCacheKeyStrategy(prefix, separator)` prepends `prefix + separator` to every key.

The most direct way to give one type a prefix is to pass the strategy when you create the typed cache:

```csharp
ICache<User> users = factory.CreateCache<User>(
    KnownCacheProviderNames.InMemoryRedis,
    new PrefixCacheKeyStrategy("user", CacheOptions.KeySeparator));
```

For a default strategy on every cache of one provider, set `CacheKeyStrategy` on that provider's options. The layered providers read it: `InMemoryRedisCacheOptions` and `InMemoryCacheOptions`. The Redis-only `RedisCacheOptions.CacheKeyStrategy` is not read by any cache.

```csharp
builder.Host.ConfigureCaching(b => b
    .AddRedisConnection()
    .AddRedis()
    .AddInMemoryRedis(opt => opt.CacheKeyStrategy = new PrefixCacheKeyStrategy("v2", CacheOptions.KeySeparator)));
```

The library does not honor a single global key-strategy factory, so set the option on each provider you use.

Both built-ins also implement `ISpanCacheKeyStrategy.TryGetCacheKey<T>`, the span form of the composition behind the interpolated-key reads and behind a typed cache's `CacheKey` reads. A custom strategy implements it to keep a local hit allocation-free on either. A strategy that does not implement it still works, and its reads build the key. The text arrives normalized and the library normalizes the result again, so the span body only has to produce the characters `GetCacheKey` would, casing aside:

```csharp
public sealed class TenantKeyStrategy(string tenant) : ICacheKeyStrategy, ISpanCacheKeyStrategy
{
    private readonly string _prefix = tenant.ToLowerInvariant() + CacheOptions.KeySeparator;

    // The text as the key holds it: a key name is lowercased by default.
    public KeyLayout Layout { get; } = new(CacheOptions.KeySeparator, KeyPlacement.Prefix, tenant.ToLowerInvariant());

    public CacheKey GetCacheKey<T>(CacheKey key) => key.WithName(_prefix + key.Name);

    public bool TryGetCacheKey<T>(ReadOnlySpan<char> key, Span<char> destination, out int written)
    {
        written = _prefix.Length + key.Length;
        if (written > destination.Length)
        {
            written = 0;
            return false;
        }

        _prefix.CopyTo(destination);
        key.CopyTo(destination[_prefix.Length..]);
        return true;
    }
}
```

A strategy that returns `CacheKey.Verbatim` keys must not implement `ISpanCacheKeyStrategy`, or must return `false` from `TryGetCacheKey`: the span path normalizes the key, so a verbatim key would be stored under one spelling and probed under another. The `IDistributedCache` adapter trims the caller's key before its strategy runs, so a strategy returning `CacheKey.Verbatim` can add text but cannot restore the caller's whitespace.

### App-version prefix

A `PrefixCacheKeyStrategy` that bakes the assembly version into the prefix gives you deploy invalidation for free. Old keys cannot collide with new keys, because the version segment changes with every deploy. A new deploy writes to `users:1.2.0:...` while the prior deploy's `users:1.1.0:...` keys age out via TTL.

`PrefixCacheKeyStrategy` takes a `char?` separator (not a `string`), and `CacheOptions.KeySeparator` is a `const char ':'`. The constructor lowercases the prefix.

Every deploy starts with a cold cache. Caches that must survive deploys, such as session caches keyed by an external session ID, must not use this pattern. See [recipes/app-version-prefix.md](../recipes/app-version-prefix.md) for the code, the trade-offs and when not to use it.

### Reporting a key layout

Every key strategy (`ICacheKeyStrategy`, `IRedisKeyStrategy`, `IRedisStreamKeyStrategy`, `ITopicKeyStrategy` and `IDistributedLockKeyStrategy`) extends `IKeyLayoutSource` and must implement its one member, `KeyLayout Layout { get; }`. The layout tells the library how the strategy's names are put together, so a key move can tell which keys belong to a cache without guessing:

```csharp
// app:orders:<name>, lowercased, no hash tag
public KeyLayout Layout => new(':', KeyPlacement.Prefix, "app:orders");

// <name>:lck
public KeyLayout Layout => new(':', KeyPlacement.Suffix, "lck");
```

- `separator` is the character between the cache part and the name as it is written in the key, and `cachePart` is the cache part as it is written, without a separator. `KeyPlacement.Prefix` puts the cache part ahead of the name, `KeyPlacement.Suffix` behind it. Pass `shardKey: true` when the strategy wraps a name that has no hash tag in one.
- `KeyLayout.Verbatim` is for a strategy that adds no cache part, such as `DefaultCacheKeyStrategy`.
- `KeyLayout.Opaque` is for a strategy whose names cannot be described this way, such as one that hashes or reorders them. Nothing is guessed from its keys: a key move that needs the layout refuses to start with a message that names the strategy.
- A key move needs one layout across everything it moves. The string caches, hash caches and sets of a move, including sets built from a factory with options of their own, must report the same placement and separator. Each kind keeps its own affix, such as `app:s:` for strings, `app:h:` for hashes and `app:se:` for sets. A move that mixes placements or separators, such as suffix string caches with prefix sets, is refused when the router is created, and the message names each kind with its layout. Mixed layouts are not supported.
- A class that derives from a built-in strategy and overrides how it builds keys, such as `PrefixRedisKeyStrategy.GetRedisKey`, must override `Layout` as well, or report `KeyLayout.Opaque`. The inherited layout would describe keys the class no longer builds.

## Redis-side strategies

Four code-only seams shape how the library names things on Redis. None bind from JSON config. All are set through builder options or directly on options objects in code.

| Seam | Interface | Purpose | Set on |
|---|---|---|---|
| Redis key factory | `IRedisKeyStrategyFactory` | Builds the function combining `KeyNamespace + differentiator + cache key` into the final Redis key string. Default handles `ICache` (the string keyspace) and `IHashCache` (the hash keyspace), with optional shard-key support. | `RedisCacheOptions.RedisKeyStrategyFactory` |
| Streams key | `IRedisStreamKeyStrategy` | Builds the Redis key for a Streams topic (the key of the stream itself). | `RedisStreamsTopicOptions.RedisStreamKeyStrategy` |
| Pub/Sub channel | `IRedisChannelStrategy` | Builds the channel name for a Pub/Sub topic or the streams notify doorbell. | `RedisPubSubTopicOptions.RedisChannelStrategy` / `RedisStreamsTopicOptions.NotifyChannelStrategy` |
| Distributed lock key | `IDistributedLockKeyStrategy` | Builds the lock key for `RedisDistributedLock`. Default appends `":lck"` (separator + `"lck"`) to `CacheKey.Name`. | `IMultilayerCacheOptions.LockKeyStrategy` |

Register on the relevant builder method, for example:

```csharp
builder.Host.ConfigureCaching(b => b
    .AddRedisStreams(opt => opt.RedisStreamKeyStrategy = new MyStreamKeyStrategy())
    .AddRedisPubSub(opt => opt.RedisChannelStrategy = new MyChannelStrategy()));
```

### Sharded Pub/Sub constraint

When `NotifyShardedPubSub` is `true` on `RedisStreamsTopicOptions`, the stream key and the doorbell channel must share a Redis Cluster hash tag so they hash to the same slot. If you supply a custom `IRedisStreamKeyStrategy` whose keys contain `{` or `}` but do not form a valid hash tag (for example `app:st:{}topicA`), topic construction throws `InvalidOperationException`. Either produce well-formed hash-tagged keys, or supply a matching `NotifyChannelStrategy` that derives the channel name from the same hash tag. See [how-to/broadcast.md](broadcast.md#sharded-pubsub-redis-7) for the full ruleset.

### When to reach for these seams

Most consumers never override any of these seams. The built-in `DefaultRedisKeyStrategyFactory` covers `ICache` and `IHashCache`, and `RedisSetCache` and the distributed adapter through its string-differentiator overload. It leaves a key that already carries a valid hash tag alone. (`CacheOptions.ShardKeyEnabled` is deprecated; see [reference/settings.md](../reference/settings.md).) Reasons to override:

- Tenant or region shard routing: you want Redis keys to encode tenant or region info as a Redis Cluster hash tag (`{tag}`), so related keys cluster to the same slot and cross-slot multi-key commands work correctly.
- Legacy key layout compatibility: you share a Redis instance with an existing system that has a fixed key schema you must match. Overriding the factory lets you produce matching keys without changing the cache call sites.
- Test isolation: a strategy that prepends a per-test-run GUID prefix keeps parallel integration test runs from sharing state or interfering with each other's keys.

Overriding `IRedisKeyStrategyFactory` changes the key layout for all caches on that provider. When you do this, the streams maintainer's `MaintainerSearchPattern` (a Redis glob) must be updated to match your custom key format. Otherwise the maintainer will either miss topics or sweep unrelated keys. Set `RedisStreamsTopicOptions.MaintainerSearchPattern` explicitly after overriding the factory. See [how-to/broadcast.md](broadcast.md) for details on the maintainer.

Similarly, overriding `IDistributedLockKeyStrategy` while keeping the default `ICacheKeyStrategy` (or the reverse) can cause lock keys to diverge from the cache keys they protect. If your `ICacheKeyStrategy` adds a prefix, supply a matching `IDistributedLockKeyStrategy` that adds the same prefix, so lock and value keys are co-located in the keyspace. The default lock strategy does not apply your `ICacheKeyStrategy` prefix. It appends `:lck` directly to `CacheKey.Name`.
