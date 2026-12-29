# Extending the library

Most consumers configure the library through `appsettings.json` and the `ConfigureCaching` chain and never extend it. This page covers the cases beyond configuration: a new storage backend, a new broadcast transport, a different serialization format or a custom telemetry sink.

## When to extend vs. configure

Triage what you actually need before reaching for the seams below.

| You want to … | Use … |
|---|---|
| Change how keys look on Redis (prefixing, sharding, namespacing) | `ICacheKeyStrategy`. See [telemetry-and-strategies.md](telemetry-and-strategies.md#cache-key-strategies). |
| Use a different Redis instance, custom multiplexer, or OTel hookup | `IConnectionMultiplexerFactory`. See [recipes/opentelemetry-multiplexer-factory.md](../recipes/opentelemetry-multiplexer-factory.md). |
| Route telemetry events to a non-OTel surface | `ICachingTelemetryProvider`. See [recipes/custom-telemetry-provider.md](../recipes/custom-telemetry-provider.md). |
| Change how cache values are serialized to Redis | `ISerializerProxy<byte[]>`. See [Serializers](#custom-serializer) below. |
| Add a brand-new storage backend (Memcached, S3, local file, in-memory test fake) | `ICacheProvider`. See [Cache providers](#custom-cache-provider) below. |
| Add a brand-new cross-node broadcast transport (Kafka, NATS, RabbitMQ) | `ITopicProvider`. See [Topic providers](#custom-topic-provider) below. |
| Override the lock backend for cross-node single-flight | `IDistributedLock`. Register a custom implementation with `services.AddSingleton<IDistributedLock, MyLock>()`. |
| Override how a `CachePolicy` resolves at construction | `ICachePolicyFactory`. Implement it, then wire it with `builder.UseCachePolicyFactory<T>()`. See [Swapping the default factories](#swapping-the-default-factories) below. |
| Replace the entire `ICacheFactory` (custom storage routing, multi-tenant fan-out) | Implement `ICacheFactory`, then wire it with `builder.UseCacheFactory<T>()`. See [Swapping the default factories](#swapping-the-default-factories) below. |

The seams in the bottom half of the table take more work than the ones at the top. If a top-half seam fits your need, use it first.

## Custom cache provider

`ICacheProvider` is the contract for a storage backend. Implement it to add a backend the library does not ship, such as a Memcached cache, a file-backed cache for offline scenarios or an in-memory fake for integration tests that need deterministic eviction.

### Interface

```csharp
namespace UiPath.Caching;

public interface ICacheProvider : IDisposable
{
    string Name { get; }
    bool Enabled { get; }
    ICache CreateCache();
    IHashCache CreateHashCache();
}
```

`Name` is the string consumers pass to `CacheOptions.DefaultCache` (or to `ICacheFactory.CreateCache(providerName)`) to select this provider. `Enabled` lets the provider opt out at runtime (for example when its configuration is missing) without throwing at startup. `CreateCache` and `CreateHashCache` return the cache instances. They are typically singletons resolved through a `Lazy<>`, so consumers can call the factory many times without re-creating the cache.

### Skeleton implementation

```csharp
using UiPath.Caching;

public sealed class MemcachedCacheProvider(IMemcachedClient client, IOptions<MemcachedCacheOptions> options)
    : ICacheProvider
{
    private readonly Lazy<ICache> _cache = new(() => new MemcachedCache(client, options.Value));
    private readonly Lazy<IHashCache> _hashCache = new(() => new MemcachedHashCache(client, options.Value));

    public string Name => "Memcached";
    public bool Enabled => options.Value.Enabled;

    public ICache CreateCache() => _cache.Value;
    public IHashCache CreateHashCache() => _hashCache.Value;

    public void Dispose()
    {
        if (_cache.IsValueCreated) _cache.Value.Dispose();
        if (_hashCache.IsValueCreated) _hashCache.Value.Dispose();
    }
}
```

`MemcachedCache` and `MemcachedHashCache` implement `ICache` and `IHashCache` against the underlying client. `RedisCache` and `RedisHashCache` in `UiPath.Caching` are production-grade examples of every method.

### Registration

The factory picks up every `ICacheProvider` registered in DI, so the builder extension only has to register the provider:

```csharp
using UiPath.Caching;
using UiPath.Caching.Config;

public static class MemcachedCachingBuilderExtensions
{
    public static ICachingBuilder AddMemcached(this ICachingBuilder builder)
    {
        // Register the provider as a singleton AND in the IEnumerable<ICacheProvider> that
        // CacheFactory injects to discover providers. TryAddEnumerable de-dupes by impl type,
        // so this is safe to call multiple times.
        builder.Services.TryAddSingleton<MemcachedCacheProvider>();
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<ICacheProvider, MemcachedCacheProvider>(
                sp => sp.GetRequiredService<MemcachedCacheProvider>()));
        return builder;
    }
}
```

Consumers wire it like any other provider:

```csharp
services.AddCaching(section, b => b.AddRedisConnection().AddRedis().AddMemcached().AddInMemoryRedis(), o => { section.Bind(o); o.KeyNamespace = "my-service"; });
```

And select it by name in `appsettings.json`:

```json
{
  "Caching": {
    "DefaultCache": "Memcached"
  }
}
```

### Lifecycle and contract notes

- Providers live on the `ICacheFactory`, which is a singleton. Implement `IDisposable` carefully, because the provider lives for the application's lifetime and its caches must outlive any consumer.
- Both `CreateCache` and `CreateHashCache` may be called concurrently, so cache the inner instances behind `Lazy<>` (as above) or another lock-free pattern.
- `Enabled` is a hard gate at the factory. `CacheFactory.GetProvider(name)` returns `null` for any registered provider whose `Enabled` is `false`. `CreateCache(name)` then falls back to the `DefaultCache` provider, and to `NullCache.Instance` if that one is also disabled. With `CacheOptions.DisabledProviderFallback` set, it uses that provider first, then `NullCache.Instance` if that one is disabled too. Your `CreateCache()` and `CreateHashCache()` are not called when `Enabled` is `false`, so there is no graceful no-op path to write inside the provider.
- A provider that joins cross-node invalidation of the local tier must consume an `ITopic<ICacheEvent>` and broadcast cache events on writes. `InMemoryRedisCacheProvider` in `UiPath.Caching` shows how. A provider that wants single-flight should accept `IDistributedLock` in its constructor and route `GetOrAddAsync` through it.

## Custom topic provider

`ITopicProvider` is the contract for a broadcast transport. Implement it to add a transport the library does not ship, such as Kafka, NATS, RabbitMQ or an in-memory transport for tests.

### Interface

```csharp
namespace UiPath.Caching.Broadcast;

public interface ITopicProvider : IDisposable
{
    string Name { get; }
    bool Enabled { get; }
    ICollection<TopicKey> Keys { get; }
    ITopic<ICacheEvent> Create(TopicKey topicKey);
    void Remove(TopicKey topicKey);
}
```

`Name` is the string consumers pass to `CacheOptions.DefaultTopic` (or `ITopicFactory.Get(providerName)`) to select this provider. `Keys` lets the factory list the topics this provider has produced so far. `Create` returns an `ITopic<ICacheEvent>` for a `TopicKey` and is typically idempotent: repeated calls with the same key return the same instance. `Remove` tears a topic down.

### Skeleton implementation

```csharp
using UiPath.Caching.Broadcast;

public sealed class KafkaTopicProvider(IKafkaClient kafka, IOptions<KafkaTopicOptions> options)
    : ITopicProvider
{
    private readonly ConcurrentDictionary<TopicKey, ITopic<ICacheEvent>> _topics = new();

    public string Name => "Kafka";
    public bool Enabled => options.Value.Enabled;
    public ICollection<TopicKey> Keys => _topics.Keys.ToList();

    public ITopic<ICacheEvent> Create(TopicKey topicKey) =>
        _topics.GetOrAdd(topicKey, k => new KafkaTopic(kafka, k, options.Value));

    public void Remove(TopicKey topicKey)
    {
        if (_topics.TryRemove(topicKey, out var topic))
        {
            topic.Dispose();
        }
    }

    public void Dispose()
    {
        foreach (var topic in _topics.Values)
        {
            topic.Dispose();
        }
        _topics.Clear();
    }
}
```

`KafkaTopic` implements `ITopic<ICacheEvent>`. `RedisStreamsTopic` and `RedisPubSubTopic` in `src/UiPath.Caching/Broadcast/Redis/` are production-grade examples. The main obligations are to serialize the `ICacheEvent` payload on publish, deserialize it on receive and dispatch to registered observers through a bounded channel for back-pressure.

### Registration

```csharp
public static class KafkaTopicBuilderExtensions
{
    public static ICachingBuilder AddKafka(this ICachingBuilder builder)
    {
        builder.Services.TryAddSingleton<KafkaTopicProvider>();
        builder.Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<ITopicProvider, KafkaTopicProvider>(
                sp => sp.GetRequiredService<KafkaTopicProvider>()));
        return builder;
    }
}
```

Select via configuration:

```json
{
  "Caching": {
    "DefaultTopic": "Kafka"
  }
}
```

### Lifecycle and contract notes

- `Create` must be idempotent. Several parts of the library (cache providers, application code) may call `Create` for the same `TopicKey` concurrently. Cache the result and do not produce a new `ITopic` per call.
- `Remove` must be safe to call on an unknown key. The stream maintainer and consumer code may call `Remove` for keys the provider never produced, so return without error.
- Back-pressure belongs to the topic, not the provider. Wrap delivery in a `System.Threading.Channels` channel with the configured `ConsumerCapacity` and `FullMode`, as `RedisStreamsTopic` does.
- There is no cross-provider routing. A `TopicKey` resolves through one provider, the one selected by `DefaultTopic` or by an explicit `Get(providerName)` call. Topics do not fan out across providers.

## Custom serializer

`ISerializerProxy<byte[]>` is the seam for cache-value serialization. One seam serves every cache the library creates, including the `IDistributedCache` adapter. Consumers swap it to use MessagePack, ProtoBuf, MemoryPack or another format.

The seam lives in `UiPath.Caching.Abstractions` and names no Redis type, so a custom serializer needs
no dependency on StackExchange.Redis.

Two implementations ship in `UiPath.Caching`:

| | Byte payloads | Everything else | Used by |
|---|---|---|---|
| `SystemJsonByteSerializerProxy` (default) | base64 inside a JSON string | UTF-8 JSON | every cache, unless you replace it |
| `RawByteSerializerProxy` | stored verbatim | UTF-8 JSON | the provider `AddDistributedCache` builds |

The default writes UTF-8 JSON, and a `byte[]` payload is base64 inside a JSON string. A null value serializes to the four-byte JSON `null` literal. `RawByteSerializerProxy` exists because an `IDistributedCache` payload is caller bytes that the caller has already serialized. Base64-encoding them would add a third to their size for no benefit, and a consumer who swaps in MessagePack should not have their session bytes re-encoded. Neither implementation inspects the payload. The requested type argument decides. A format that is not JSON belongs in a [value serializer](#value-serializers), which tags what it writes.

You can register `RawByteSerializerProxy` app-wide to get raw byte storage everywhere. That is a wire-format change: it returns stored bytes as they are instead of base64-decoding them, so an entry written by the default proxy comes back as its base64 ASCII, without throwing. Nothing degrades it to a cache miss. Relocate the keyspace (a version segment in `KeyNamespace` or in the cache-key strategy) so reads cannot land on entries written the other way.

### Lending memory: `IMemorySerializerProxy`

`IMemorySerializerProxy` refines `ISerializerProxy<byte[]>` with two members:

```csharp
ReadOnlyMemory<byte> SerializeToMemory<T>(T? value);
T? DeserializeFromMemory<T>(ReadOnlyMemory<byte> value);
```

`SerializeToMemory` exists for a serializer that can hand back memory without materializing an array, above all a caller's own `ReadOnlyMemory<byte>` returned as it is. `RedisCache` and `RedisHashCache` call it instead of `Serialize` when the configured serializer offers it, which is how a buffer handed to the `IDistributedCache` adapter reaches the wire with no array in between. Both shipped serializers implement it. `SystemJsonByteSerializerProxy` returns its array output wrapped (a byte payload is still base64 inside JSON, so the wire format does not depend on which member a tier calls). `RawByteSerializerProxy` passes `ReadOnlyMemory<byte>` and `Memory<byte>` through untouched. The member is generic so that a struct value is not boxed on the way in.

`DeserializeFromMemory` reads a value without an array of its own. A value stored behind an entry head, as every string value is with `FrameClock.Client`, is a part of the reply, and `Deserialize` needs a copy of that part on each read from Redis. The method is optional: its default makes the copy and calls `Deserialize`. Implement it when your format can read memory or a span:

```csharp
public T? DeserializeFromMemory<T>(ReadOnlyMemory<byte> value) => JsonSerializer.Deserialize<T>(value.Span, _options);
```

`RedisCache` calls it only for a value that does not fill its own array. Any other value goes to `Deserialize`, so both must read the same format. The memory is borrowed and valid only until the call returns, so the result must not keep it. `SystemJsonByteSerializerProxy` reads it in place. A subclass of it gets `Deserialize` with a copy unless it overrides this method too.

Implementing the interface is optional. A serializer that implements only `ISerializerProxy<byte[]>` keeps the array path everywhere. If you do implement it, the memory you return from `SerializeToMemory` is borrowed: it may alias the input, and the caller reclaims it as soon as the operation completes. The Redis provider never retains it. The connection copies the value into its own buffer as the command is written, and the write is awaited to completion before the caller is told it is done. That await is also a contract on `IResiliencePipeline`: `ExecuteAsync` must not complete before its callback has, so a timeout has to be cooperative. The Polly pipeline this library ships is cooperative. A custom pipeline that returned around a callback still in flight would let the connection send a buffer that has since been reused.

`ReadOnlyMemory<byte>` is itself a cacheable value type, for the same reason the raw serializer can pass it through. Its default is empty memory, which the tiers already read as absent, so an empty value is indistinguishable from a miss, as a zero-length payload is. The memory tiers keep whatever value they are handed, as they keep a `byte[]`, so a caller writing a pooled buffer to one of them copies it first. The adapter does.

### Interface

```csharp
namespace UiPath.Caching;

public interface ISerializerProxy<T1>
{
    T1? Serialize(object? value);
    T? Deserialize<T>(T1? value);
    bool TryDeserialize<T>(string? value, out T? result);
    bool TryDeserialize<T>(object? value, out T? result);
}
```

The two `TryDeserialize` overloads let callers attempt a deserialization without throwing on malformed input. That helps with cache-poisoning recovery: drop the bad entry and rehydrate.

`TryDeserialize(object)` does not see the cache event properties that the built-in event formatters decode. They read `_version_`, the expirations, the metadata and the peer fields as typed values. Only a custom event formatter that leaves them as `JsonElement` still reaches it, and so does the CloudEvents proxy's stock decode when the fast path declines an event (an extra, missing or duplicate attribute).

### Skeleton implementation

Most binary serializers natively produce `byte[]`, so an implementation is mostly delegation:

```csharp
using MessagePack;
using UiPath.Caching;

public sealed class MessagePackByteSerializerProxy(MessagePackSerializerOptions? options = null)
    : ISerializerProxy<byte[]>
{
    private static readonly byte[] Nil = [0xC0]; // MessagePack's null

    private readonly MessagePackSerializerOptions _options = options ?? MessagePackSerializerOptions.Default;

    public byte[]? Serialize(object? value) =>
        value is null ? Nil : MessagePackSerializer.Serialize(value.GetType(), value, _options);

    public T? Deserialize<T>(byte[]? value) =>
        value is null or [] or [0xC0] ? default : MessagePackSerializer.Deserialize<T>(value, _options);

    public bool TryDeserialize<T>(string? value, out T? result)
    {
        result = default;
        if (string.IsNullOrWhiteSpace(value))
        {
            return false;
        }
        try
        {
            result = MessagePackSerializer.Deserialize<T>(Convert.FromBase64String(value), _options);
            return true;
        }
        catch
        {
            return false;
        }
    }

    public bool TryDeserialize<T>(object? value, out T? result)
    {
        result = default;
        try
        {
            if (value is byte[] bytes)
            {
                result = MessagePackSerializer.Deserialize<T>(bytes, _options);
                return true;
            }
            return TryDeserialize(value?.ToString(), out result);
        }
        catch
        {
            return false;
        }
    }
}
```

### Registration

```csharp
services.AddSingleton<ISerializerProxy<byte[]>>(new MessagePackByteSerializerProxy());
```

That single registration replaces the default JSON serializer for the caches the library resolves from DI: `ICache`, `IHashCache` and `ISetCache`. It does not reach the `IDistributedCache` adapter, which constructs its own `RawByteSerializerProxy`. See the contract notes below.

### Contract notes

- `Serialize(null)` must return a non-null payload. A null return reaches StackExchange.Redis as `RedisValue.Null`, which throws `ArgumentException` on `SADD` and on the multi-field `HSET`, and silently stores nothing on the single-value paths. Encode null as a sentinel your own `Deserialize` maps back to `default`. The default proxy uses JSON's four-byte `null` literal. `Deserialize` should also return `default` for a null or empty buffer. The exception is a raw type argument that makes the empty buffer meaningful: `RawByteSerializerProxy.Deserialize<byte[]>` returns the empty array, because an empty payload is a legitimate value there.
- The library does not version cached payloads, so schema evolution is your job. If your serializer cannot deserialize an older payload after a deploy, `TryDeserialize` should return `false` and the cache treats that as a miss. The generator runs and writes a fresh entry. `Deserialize` is the hot path for reads, and a throw there is caught by the caches and reported as a miss. A payload your serializer misreads without throwing is returned to the caller as it is.
- Round-trip `byte[]` symmetrically, and decide deliberately. Passthrough avoids a per-entry encoding layer. Base64, which the default does, matches what the default proxy stores. Either works, but the two are mutually unreadable and neither can detect the other. A serializer swap that changes this needs a keyspace relocation, not a compatibility shim.
- Replace the default only globally. `AddDistributedCache` gives its own provider `RawByteSerializerProxy` explicitly instead of resolving one from DI, so replacing the app-wide registration does not change what the `IDistributedCache` adapter stores in its `data` field. That is deliberate, because those bytes belong to the caller.
- Set members are compared by their serialized bytes. The local tier of `ISetCache` keys its snapshot on `Serialize` output using structural byte equality, so a serializer must be deterministic. Two equal values must serialize identically, or set membership and de-duplication disagree between the memory and Redis tiers.

### Named value serializers: `ICacheValueSerializer`

`AddValueSerializer(name, formatIds, factory)` registers an `ICacheValueSerializer` that a policy selects with
`Serializer.Write` (see [Policies\[\<name\>\].Serializer](../reference/settings.md#policiesnameserializer-serializerpolicy)).
The library writes and strips the format header; the serializer only produces and reads the payload.

```csharp
builder.AddValueSerializer("fast", [0x10], _ => new MyValueSerializer());
```

`formatIds` are the ids the serializer writes and reads, checked at the call: each is `0x01`-`0x0C` (except `0x09` and `0x0A`), `0x10`-`0x1E` or
`0x100`-`0x1FF`, all of one header length, none used twice or claimed by another serializer. A call that fails registers nothing. The serializer's own
`FormatIds` must equal them as a set, which is checked when the registry is built. Use an allocated id only if it has a row in
[format ids](../reference/format-ids.md). An application's own serializer takes `0x10`-`0x1E` or `0x100`-`0x1FF`.
The library reserves `0x0E` for the entry frame and `0x0F` for a remove tombstone.

The registry owns whatever the factory returns and disposes it with the container, through `DisposeAsync` when
the serializer has one and `Dispose` otherwise. So the factory must return a new instance, not one resolved from
DI, which the container would dispose a second time. The factory runs when the registry is built, on first cache
use; a build that throws disposes what it created, and the next use runs the factory again.

### Event formats: `AddEventFormat`

`AddEventFormat(name, formatId, factory, write)` registers an `IEventFormatterProxy<ICacheEvent>` for events whose body starts with the one byte
`formatId`. The library keeps the JSON decoder, so a node reads JSON and every registered format, picked by the first byte, and writes at most one
format, the one registered with `write: true`.

```csharp
builder.AddEventFormat("fast", 0x11, _ => new MyEventFormatter(), write: true);
```

`formatId` is `0x01`-`0x0F` (except `0x09`, `0x0A`, `0x0D`) or `0x10-0x1E`; the ids `0x01`-`0x0F` are allocated by [format ids](../reference/format-ids.md).
Value ids and event ids are separate, so one number may be both. Everything is checked at the call and a failing call registers nothing: a name or an id
used twice, an id out of range, a second format with `write: true` (give the other one `write: false`) and the reserved name `json` all throw, so a second
`AddMessagePackEvents` throws too. A named stack registers its own formats; they are not forwarded.

`Encode` must start every body with `formatId`. A body that does not is written as JSON and one error is logged, so a mistake never loses an invalidation. `Decode`
returns `null` for a body it does not own. The typed properties named by `CacheEventPropertyNames` (`Version` a `long`, `Expiration` and `PeerExpiration`
a `DateTimeOffset`, `Metadata` and `PeerMetadata` a sequence of `KeyValuePair<string, string?>`, `PeerFields` the same or with `byte[]?` values) must come back
as those types; any other property may travel as JSON. A formatter whose `CreateSourceMatcher` returns a matcher lets a node tell its own events
without decoding them.

With `write: true` and `FormatNegotiation:Mode` `Auto` the node writes JSON until every node lists the format's token (its id as two hex digits) in
`er`, as described for [MessagePack events](#messagepack-events). The factory runs when the formatter is first resolved, and the container owns and disposes what it returns.

### Writing a serialization plugin

A plugin is a package that calls `AddValueSerializer`, `AddEventFormat` or both, through public API only; the first-party MessagePack package is built the same way.
`tests/UiPath.Caching.PluginContract.Tests` holds a fake third-party plugin that exercises every seam: registration, round trip, `Read` lists, `MigrateOnRead`, the inventory, the negotiated switch, named stacks and the JSON decoder next to a plugin's events. It runs against the library, not against your plugin, but it is the one to copy from.

- Take two-byte value ids in `0x100`-`0x17F` and ask for a row in [format ids](../reference/format-ids.md) by pull request. `0x01`-`0x0C` (except `0x09` and `0x0A`) is allocated by that table. The library reserves `0x0E` for the entry frame and `0x0F` for a remove tombstone. The range `0x10`-`0x1E` is for an application's own serializers. Make the ids an option with the row as default, so an application can move a plugin whose ids clash with its own. A plugin keeps a variant, such as a compressed one, under a second id of its own, because the library never looks inside the payload.
- An event id is one byte, `0x01`-`0x0F` (except `0x09`, `0x0A`, `0x0D`) or `0x10`-`0x1E`. A published plugin takes it from the allocated range by a row, like a value id. Value and event ids are separate. The fake plugin uses the application-private `0x11` for its events because it is never published.
- `Deserialize(Serialize(x))` must give back `x`, and `Serialize` must give the same bytes for the same value on every call. `MigrateOnRead` rewrites a value only when that holds and counts one that fails it as lossy. `Deserialize` throws on an id it does not own and on corrupt or truncated input, and never returns part of a value. The reader turns the throw into a miss and keeps the key.
- `FormatIds` must equal the ids passed to `AddValueSerializer`. A mismatch throws when the registry is built, on first cache use, and disposes what was built. An event `Encode` must start with `formatId`. One that does not is written as JSON and logged once as an error, so an invalidation is never lost.
- Any number of formats decode, and only one event format has `write: true`. To move from one plugin to another, deploy the new one beside the old, switch `Serializer.Write` and the event `write` flag once every node has it, and keep the old plugin registered until `CountFormatsAsync` shows none of its values.
- An event formatter's `CreateSourceMatcher` may return a matcher that tells its own events from a peer's without decoding them. A formatter that returns null is decoded and compared.
- One serializer instance serves every thread and cache, so keep no state between calls.

### Distributed cache keyspace

The distributed cache stores each entry as a Redis hash with a `data` field plus `absexp` and `sldexp` expiration metadata, the conventional layout for this contract, so `Refresh` reads the metadata without transferring the payload. Its keyspace is deliberately disjoint from the application's own caches, at two overridable levels. `RedisKeyDifferentiator` sets the physical Redis keyspace. `CacheKeyStrategy` sets the `CacheKey` itself, so an entry cannot be reached through the application's own `ICache` or `IHashCache` with the bare caller key:

```csharp
builder.AddDistributedCache(KnownCacheProviderNames.Redis, o =>
{
    o.CacheKeyStrategy = new PrefixCacheKeyStrategy("sessions");
    o.RedisKeyDifferentiator = "sess";
});
```

Both default to values that keep the two keyspaces apart (`"d"` and `"dh"`); overriding them makes
that separation yours to preserve. A differentiator matching a keyspace any registered package has
reserved is rejected at registration, whichever order the two were added in, whether or not they came
from the same `AddCaching` call, and even when `CacheOptions.Enabled` is false, since a collision is a
configuration error rather than a runtime condition: the core reserves its `RedisKeyspaces`, and
`UiPath.Caching.Queue` reserves `"se"` for its set cache from both `AddQueueRedis` and
`AddQueueInMemoryRedis`, including when the backing is disabled. A custom provider that occupies a
keyspace of its own should declare it the same way, from its registration extension, so the check
covers it wherever it was added:

```csharp
builder.Services.ReserveRedisKeyspace("li", "IListCache (My.Package)");
```

The keyspace is one segment of letters and digits, so no reservation can span segments under a
punctuation separator. `CacheOptions.Separator` may itself be alphanumeric, which that rule cannot
anticipate, so one keyspace nesting inside another under the configured separator is rejected when
the options are resolved.
The owner string names you in the error and is what a repeat reservation is matched on, so a package
can reserve from several registration methods. Qualify it with the package name: two packages sharing
one owner string on one keyspace read as one package reserving twice.

For full control of the Redis key, such as a mandated layout or a cluster hash-tag scheme,
`RedisKeyStrategyFactory` replaces the factory the key is built from. It still receives
`RedisKeyDifferentiator`, and resolving the cache proves the composed key differs from what the
application's caches and every reserved keyspace would produce, so a factory that lands on one fails
instead of sharing the keyspace. That check runs when `IDistributedCache` is first resolved, which is
at startup only if something resolves it then, and otherwise on the first request that does. Resolve it
during startup if you want the failure there.

It is a probe, not a proof. Each reserved keyspace is rendered through the application's factory,
which is exact for the caches and approximate for anything that composes its keys elsewhere, such as
broadcast streams going through `RedisStreamKeyStrategy`. A custom factory that lands on one of those
layouts without matching the probed one is not caught:

```csharp
o.RedisKeyStrategyFactory = new MyRedisKeyStrategyFactory();   // gets "dh" (or your differentiator)
```

Left null it inherits the application's own `RedisCacheOptions.RedisKeyStrategyFactory`, so
`KeyNamespace`, the separator and sharding behave as they do everywhere else.

### Value serializers

`ICacheValueSerializer` is the seam for a format that is not JSON: MessagePack, MemoryPack, a compressing wrapper. It writes into the buffer the library hands it, and the library puts a format id in front of what it wrote (one byte, or two bytes for ids in `0x100`-`0x1FF`). The reader picks the serializer by that id, not by the policy's current choice, so a policy can switch formats at any time and the values already stored still read.

```csharp
using System.Buffers;
using MessagePack;
using UiPath.Caching;

public sealed class MessagePackValueSerializer(MessagePackSerializerOptions? options = null) : ICacheValueSerializer
{
    private readonly MessagePackSerializerOptions _options = options ?? MessagePackSerializerOptions.Default;

    public IReadOnlyList<int> FormatIds { get; } = [0x10];

    public int Serialize<T>(T value, IBufferWriter<byte> target)
    {
        MessagePackSerializer.Serialize(target, value, _options);
        return 0x10;
    }

    public T? Deserialize<T>(int formatId, ReadOnlySequence<byte> source) =>
        MessagePackSerializer.Deserialize<T>(source, _options);
}
```

Register it by name and choose it per policy:

```csharp
using UiPath.Caching;
using UiPath.Caching.Config;

services.AddCaching(
    section,
    b =>
    {
        b.AddRedisConnection().AddRedis();
        b.AddValueSerializer("msgpack", [0x10], _ => new MessagePackValueSerializer());
    },
    o =>
    {
        section.Bind(o);
        o.KeyNamespace = "my-service";
        o.Policies["Sessions"] = new CachePolicy { Serializer = new SerializerPolicy { Write = "msgpack" } };
    });
```

A policy without `Serializer` keeps writing JSON, exactly as before. `Write` accepts a registered name or
`json`, and a name nobody registered fails when the policies are built; a policy passed to a single call
that names an unregistered serializer throws `OptionsValidationException` on that call, before anything is
written.

Rules a serializer follows:

- A serializer lists the ids it writes in `FormatIds`, all with the same header length. Application-private serializers take `0x10`-`0x1E` (one byte) or `0x100`-`0x1FF` (the marker byte `0x1F`, then the low byte). `0x01`-`0x0C`, except `0x09` and `0x0A`, are allocated by the table in [format ids](../reference/format-ids.md). The library reserves `0x0E` for the entry frame and `0x0F` for a remove tombstone. Every other first byte, including `0x00`, JSON whitespace (`0x09`, `0x0A`, `0x0D`) and `0x20` onward, is JSON, which has no header. Never reuse an id, because a leftover value written under a retired id would be misread by whatever took it over.
- `Serialize` returns the id it wrote, one of `FormatIds`. A serializer that picks between a plain and a compressed id says which after it has written.
- Never write zero bytes. An empty payload means a cached null.
- Never retain `source`. `Deserialize` receives a sequence over a buffer the library owns and reclaims when the call returns, so copy what you keep.
- A single value that is null never reaches `Serialize`, but a hash field can be null while nulls are not cached. Write something `Deserialize` maps back to `default` (MessagePack's nil does).

What a node does with a value it cannot read depends on why:

- An id no registered serializer owns is data no node with this registry can read. It is a miss, `uipath.caching.serializer.unreadable` counts it, the generator runs, and the key is removed (best effort) only if it still holds the bytes that were read. A newer value written in between survives. A node with no serializer registered does not look for ids. It logs a `JsonException` miss and keeps the key.
- A registered serializer that throws is a logged miss and the key stays, as for JSON that does not parse. The bytes may be good for another version of the type that other nodes run during a rolling deploy. An `OutOfMemoryException` from a registered serializer's payload is never treated as a failed read. One from a value with no header (JSON) is a logged miss, as with no serializer registered.
- A format the policy's `Serializer.Read` leaves out (JSON, or an id a serializer owns) is a counted miss and the key stays, since another policy or node reads it. `uipath.caching.serializer.unreadable` is tagged with the id, or `headerless` for bytes with no header. The generator runs, and its write replaces the value.
- A hash with such a field misses as a whole and is left in place, and an unknown id is still counted. `GetOrAdd` on it writes with `KeyReplace`, so the field does not outlive the regenerate.

Update the nodes that read before any policy writes a new format: a node that cannot read one keeps missing
and regenerating until it is updated.

Under a policy that writes a serializer, reads of a custom app-wide `ISerializerProxy<byte[]>` look for a
format header, so the shared keys of such a policy must not also be written by that proxy: a byte it writes
first that happens to be a format id would be handed to the wrong reader. The gate is this. With the default
JSON proxy, every read looks for a header once a serializer is registered. With a custom proxy, a subclass or
`RawByteSerializerProxy`, a read looks only when the call's effective policy (its own `Serializer.Write`, else
the default policy's) writes a serializer other than `json`, compared without regard to case. `Write = "json"`
and `Serializer.Read` do not open it, so such a proxy's values, and what `AddDistributedCache` stores, are never
inspected under them.

A policy that sets no `Serializer` takes the default policy's `Write`, and one that sets only `Read` does too.

### Headered JSON

`AddJsonValueSerializer` registers JSON on the value serializer seam, under format id `0x01`. Behind the header it writes the
bytes the default JSON proxy writes for the same value and options. With no `options` it takes the `JsonSerializerOptions`
registered in the container, as the default proxy does.

Headerless JSON stays the default. A cache that does not call `AddJsonValueSerializer` writes and reads the same bytes as before.
Use the headered form when a policy writes JSON and must still migrate values on read, for example to move values off MessagePack.
Nothing migrates toward headerless JSON.

```csharp
using UiPath.Caching;
using UiPath.Caching.Config;

services.AddCaching(
    section,
    b =>
    {
        b.AddRedisConnection().AddRedis();
        b.AddJsonValueSerializer(); // registered as "json-headered"
    },
    o =>
    {
        section.Bind(o);
        o.KeyNamespace = "my-service";
        o.Policies["Sessions"] = new CachePolicy
        {
            Serializer = new SerializerPolicy { Write = "json-headered", MigrateOnRead = true },
        };
    });
```

With `MigrateOnRead`, this policy rewrites each headerless JSON value it reads into the headered form. The rewrite loses nothing,
because the payload is the proxy's bytes. A policy that writes `json` reads headered values and leaves them as they are.

On a cache with `FrameClock = Client` and `EntryMetadataEnabled`, every value written while the frame write gate is open sits in an
entry frame. `MigrateOnRead` and `SweepFormatsAsync` leave a frame as it is, so this migration rewrites no framed value there. Such a
value changes format only when it is written again. The inventory counts it as `frame`, so it does not show the migration's progress.
A value that never expires, or that `RefreshAsync` keeps alive, never migrates.

### MessagePack

`UiPath.Caching.MessagePack` is a ready `ICacheValueSerializer`: MessagePack, LZ4-compressed above a size threshold. It
needs no attributes on your types. In this repo's benchmarks a small object went from 172 bytes as JSON to 102 as MessagePack, a medium one from 799 to 645, and a large one from 388,780 to 277,208. Compression then cuts repetitive rows to roughly a third at 16 KB and above: 1 KB of rows 1,257 to 624 bytes, 16 KB 19,327 to 6,925, 128 KB 156,651 to 51,772.

```csharp
using UiPath.Caching;
using UiPath.Caching.Config;
using UiPath.Caching.MessagePack;

services.AddCaching(
    section,
    b =>
    {
        b.AddRedisConnection().AddRedis();
        b.AddMessagePackSerializer(); // registered as "messagepack"; pass a name and a callback to change either
    },
    o =>
    {
        section.Bind(o);
        o.KeyNamespace = "my-service";
        o.Policies["Sessions"] = new CachePolicy { Serializer = new SerializerPolicy { Write = "messagepack" } };
    });
```

You can also set the policy in configuration, with the serializer registered in code: `"Policies": { "Sessions": { "Serializer": { "Write": "messagepack" } } }`. Only the policies that name it write MessagePack. Every other policy keeps writing JSON. The package depends on the exact `UiPath.Caching` version it was built with, so upgrade the two together. It accepts MessagePack `[4.1.2, 5.0)`. An app that also loads a library built against MessagePack 2 or 3, such as the SignalR Redis backplane, cannot use it yet.

| Option | Default | Notes |
|---|---|---|
| `CompressionThresholdBytes` | `1024` | A value whose MessagePack bytes reach this size is compressed when that makes it smaller, so an incompressible value is stored plain. `0` tries every value, `int.MaxValue` none. |
| `MaxDecompressedBytes` | `67108864` (64 MiB) | A compressed value that claims more than this uncompressed is rejected on read, as is any claim above 255 times its compressed size. A value whose MessagePack bytes are larger than this is stored plain, never compressed. Deserializing can allocate several times the decompressed size (measured up to about 8x for typed collections, more for an `object[]` of nils), so size it to available memory. |
| `SerializerOptions` | MessagePack's defaults for untrusted data, plus contractless | Replace it to use your own formatter factories or resolver settings. The defaults limit nesting to 500 levels and hash the keys of dictionaries and sets with collision-resistant comparers; a tuple or a struct of your own as a key uses its own `GetHashCode`. Compression and framing set on it are ignored: the threshold decides. Adding `WithTypeless`, or a factory that resolves `object` by type name, reopens type confusion on bytes read from Redis. |

The serializer owns format ids `0x02` (plain) and `0x03` (LZ4). The id stored with each value says which, so a node reads both whatever its threshold.

By default (`FormatNegotiation:Mode` `Auto`), a policy that sets `Write = "messagepack"` writes it only while every node on the Streams or Pub/Sub transport is known to read it, and writes JSON until then. That makes it safe to deploy in one step. See [Rolling out a serializer change](#rolling-out-a-serializer-change). With `Force`, roll it out readers first. A node reads a format only once the serializer is registered on it, so register `AddMessagePackSerializer` on every node and finish that deploy before any policy sets `Write = "messagepack"`. A node that cannot read the value misses and regenerates it. Setting `Write` back to `json` keeps values already stored as MessagePack readable while the default JSON proxy is in use. With a custom `ISerializerProxy` registered, headers are only recognized under a policy that writes a non-JSON format, so under `Write = "json"` those values go to your proxy and read as misses.

MessagePack checks nullable annotations and required members; JSON accepts a null in any reference member. A value with a null in
a member declared non-nullable (`string Name`) cannot be written: the cache logs the failure and does not store the value, so
`GetOrAdd` runs its generator every time. A stored value with such a null, or without a `required` member or a constructor
parameter that has no default, is a miss. Declare a member that can be null as nullable
before you move its policy to MessagePack. To turn the checks off, supply `SerializerOptions` whose
`MessagePackFormatterResolver` sets `ValidateNullableAnnotations` and `ValidateRequiredMembers` to `false`.

A value that holds a `System.Type`, an `ExpandoObject`, a `CultureInfo` or a `TimeZoneInfo` is not stored either: MessagePack
turns these off, because reading them from untrusted bytes is not safe. To allow one, put its factory, such as
`ExpandoObjectFormatterFactory`, before the default one in `SerializerOptions`.

LZ4 runs on a native library, for Windows, Linux (glibc and musl) and macOS on x64 and arm64. There is none for 32-bit x86.

The default options are contractless, which writes a type's public property names, as JSON does. Renaming a
property, or changing its type, therefore silently loses that data for values written before the change, exactly as
it would with JSON: the old values read back with the new property empty. Mark a type with `[MessagePackObject]` and
`[Key(n)]` to make the format independent of the names.

### MessagePack events

`AddMessagePackEvents(write)` wraps the event formatter with one that reads both formats, told apart by the first byte: `{` or whitespace is JSON and `0x02` is binary. A binary event is a MessagePack map with integer keys, a binary GUID id, an integer event type and the peer fields as raw bytes. A `CacheSet` without peer fields is about a third of its JSON size, and a peer-field event saves the 33% that base64 adds. Properties it has no compact form for travel as JSON bytes and read back as `JsonElement`, as they do from a JSON event, and an expiry reads back in UTC.

```csharp
using UiPath.Caching.MessagePack;

// One of the two; a second event format that writes throws.
b.AddMessagePackEvents(write: true);   // reads both; writes binary once every live node can read it
// b.AddMessagePackEvents(write: false); // reads both; always writes JSON
```

There is no deploy order. With `write: true`, a node writes JSON until the node list shows that every live node reads binary events and `UpgradeHold` (an hour by default) has passed since the last node joined. It writes JSON again as soon as a node that cannot read them appears. Each node advertises the event formats it decodes. A node with this formatter lists binary, a node without it lists JSON only, and a node before 4.0 lists nothing and counts as unable to read. [Rolling out a serializer change](#rolling-out-a-serializer-change) describes the node list, how a Pub/Sub deployment counts subscribers and the window an old node leaves open.

A node before 4.0 skips a binary event and keeps what it has until its own `LocalMaxExpiration`. A 4.0 node without the formatter treats the event as lost and drops its whole local tier for that topic. Before you enable `write: true`, set a short `LocalMaxExpiration` of a few minutes on any node before 4.0.

`FormatNegotiation:Mode` `Force` writes binary at once with `write: true`, so every node must read both formats first. An app with no Redis connection has no node list. There, `write: true` writes JSON events unless `FormatNegotiation:AssumeAllNodesCanRead` attests that every node reads binary, or `Mode` is `Force`. Switching back to `write: false` is safe at any time. Never remove the JSON decoder. A restarted node replays its stream backlog, and a JSON entry it could not read is skipped without counting as a loss, so the node would keep what that entry invalidated. The setting is app-wide, not per topic.

It wraps whichever JSON formatter would otherwise be registered, `AddCloudEvents` included, whether that is called before or after `AddMessagePackEvents`, so the JSON on the wire does not change. It is `AddEventFormat` with the id `MessagePackFormats.Event`, so calling `AddMessagePackEvents` a second time throws, as does a second event format that writes.

An event whose body starts with a format header byte (`0x01`-`0x1F` except `0x09`, `0x0A`, `0x0D`) but does not decode, such as a binary event on a node that never registered the formatter, is reported as a loss, not skipped. The stream reader acknowledges the entries and expires the local copies once per batch. The Pub/Sub reader expires them through the same coalesced path as an event dropped at a full channel, so it holds for caches that keep their tier over a subscription gap too. A body that does not start with one of those ids, such as JSON, garbage or another producer's first byte on a shared stream, is still dropped as junk. Binary events are read as untrusted data. A nested value under an unknown key is skipped without recursion, a count the body cannot hold is rejected before anything is read, and a map's initial capacity is capped at 16 entries.

The integer event type values on the wire (`CacheSet` 0, `CacheRefreshed` 1, `CacheRemoved` 2, `TopicInvalidated` 3) are fixed and only ever appended to. A node that reads a type number it does not know refuses the event, which is a loss. A release that adds a type therefore needs every node on it before any node writes binary events. Use `Force` only after that, and in `Auto` upgrade every node before the hold has passed.

### Rolling out a serializer change

Changing what a policy writes involves three decisions: when each node starts writing the new format, what happens to the values already in Redis, and how to go back. With the default JSON proxy, a node that cannot read a format treats the value as a miss and the generator rewrites it, so a bad rollout costs factory load, never a wrong value. Switching a policy back to JSON is then safe at any time, because new writes are JSON and older values still read. With an `IHeaderFreeSerializerProxy` this holds only on nodes that look for a header: those with a serializer registered and, for string values, those with `RemoveUnreadable` off. Looking for the header is enough for a miss. Reading the value still needs its serializer. Another custom proxy does not have this protection. See the last paragraph of [Choosing when a format is written](#choosing-when-a-format-is-written).

#### Choosing when a format is written

With `FormatNegotiation:Mode` at `Auto` (the default), `Serializer.Write` names the format a policy wants. A node writes it only while every node that shares the transport (Streams or Pub/Sub) is known to read it, and writes JSON until then. A node that registers the serializer and sets `Write` can therefore be deployed in one step. A policy that sets `Write = "json"` is pinned to JSON. `Mode = Force` writes exactly what each policy configures, with no node list. Under `Force`, reading comes first and writing second. Register the serializer on every node, finish that deploy, and only then set `Write`.

A node that cannot read a format behaves as follows.

- A node before 4.0, or a 4.0 node with no serializer registered, logs a `JsonException` (Warning) and keeps the key. The generator rewrites it as JSON. In a batch read one `JsonException` misses every key of the batch, and a hash misses whole.
- A `Read` list without `json` needs every node on the shared keys in `Force`. A node in `Auto` writes JSON until every node reads the format, and a node whose list leaves `json` out reads that as a miss, so `Auto` refuses such a list. A `Force` node with one logs a warning.

How the node list works:

- Each node writes an advertisement to a Redis hash every `AdvertiseInterval` (15 seconds). It lists the formats the node reads and the `Read` list of each policy that sets one. The server's clock stamps it, so node clocks do not matter. An advertisement counts for `LivenessWindow` (120 seconds) plus two advertise intervals. A node that stops writes a departing advertisement (`left=1`).
- Every node also reads that hash and, over Streams, the consumer groups of its topics. A group that read within `LivenessWindow` and that no fresh advertisement accounts for is a node that cannot say what it reads, such as a node before 4.0. It keeps every writer on JSON. A node that went quiet for longer than `LivenessWindow` no longer counts. Before Redis 7.2 the server resets a consumer's idle time only when it delivers an entry. On a stream with no traffic such a node therefore counts as quiet while it still reads. It reads values written in the new format as misses until the next entry reaches it, which stops the writes. The router's cutover gate approves a switch that cannot be undone, so it does not take that risk: there a group that is idle past the window still counts while it has nothing left to read (see [Router](router.md#cutover)).
- A format is written once every advertisement lists it, no live node is unaccounted for, and that has held for `UpgradeHold` (an hour by default) since a node last joined or restarted. A node that leaves never restarts the hold. A node that cannot read the format stops the writes at once. If Redis is unreachable, the node keeps its last decision for `MaxViewAge` (2 minutes) and then writes JSON.

`UpgradeHold` trades speed for rollback safety. After a rollback to a build that cannot read the format, nodes miss on the values written in it and the generator rewrites them as JSON. With the default hour, an app rolled back within the hour never wrote the format at all. A shorter `UpgradeHold` switches sooner and widens that window, and zero switches as soon as the node list agrees.

An app with `BroadcastEnabled` off, or with neither a Streams nor a Pub/Sub topic, cannot see the other nodes and writes JSON. Set `FormatNegotiation:AssumeAllNodesCanRead` to attest that every node that says nothing reads the desired formats. The attestation covers nodes that advertise nothing. It does not cover a node whose advertisement lacks the format, and the hold still applies. Every node judges the others by its own `AdvertiseInterval` and `LivenessWindow`, so keep them alike across the fleet. The advertisement needs a host that runs hosted services. Without one, nothing advertises and values stay JSON.

A custom `ISerializerProxy<byte[]>`, a subclass of the default or `RawByteSerializerProxy` looks for a format header only under a policy that itself writes a non-JSON format. For every other policy the node advertises that it reads JSON only, and no writer upgrades while it is on the node list. A policy on such a proxy never falls back to JSON, because its bytes are not JSON and could read back as a header. It always writes the format it names, as in `Force`. A node whose policy writes JSON hands such a value to the proxy with its header, even when the serializer is registered. A proxy that parses the bytes fails, which is a miss, but `RawByteSerializerProxy` returns them from a `byte[]` read as a hit. Deploying readers first does not prevent this, and neither does switching back to JSON, so store the values of such a policy under new key names. A custom proxy that implements `IHeaderFreeSerializerProxy` promises that its bytes never start with a header byte (`0x01` to `0x1F` except tab, line feed and carriage return). It is treated like the default proxy, but where this page says that a node writes JSON until the switch, it writes the proxy's own bytes. Every node that shares the keys must read them.

#### Telemetry of the switch

`uipath.caching.format.effective` is 1 while a format is written and 0 while it is not, tagged `kind` (`value` or `event`) and `format`, and `policy` for a value. `uipath.caching.format.fallback` counts transitions to JSON, tagged `reason`, `kind` and `policy`. The reasons are `missing_format`, `unaccounted_group`, `unaccounted_subscriber`, `subscriber_deficit`, `transport_unknown`, `no_view` and `view_stale`. `uipath.caching.format.nodes` and `uipath.caching.format.view.age` report the live and blocking nodes and the age of the view. The node ids or Pub/Sub channels that block are in a Warning log and on the separate `Caching.Stats.FormatBlockers`, not in metric tags, so alert on the metric's value.

#### Events

Events use the same node list and rules, decided apart from values. `AddMessagePackEvents(write: true)` writes binary events once every advertisement lists binary, no live node is unaccounted for and `UpgradeHold` has passed. The first node that lists only JSON, or an unaccounted node, switches events back to JSON at once. `write: false` always writes JSON and `Force` always writes binary. The decoder always reads both formats, so events written before a fall back, or replayed from a stream backlog, still decode. An app with an event format and no value serializer advertises and decides too.

A node before 4.0 cannot read binary events. It skips them without a trace and keeps what it has until its own `LocalMaxExpiration`. While it is live in the node list it blocks binary events, through its consumer group on Streams or its subscription on Pub/Sub, so the window it leaves open is small. That window is about one view interval after it joins. Over Pub/Sub it can reach about 180 seconds by default for a node that advertises nothing and takes a freed subscription slot, and for a node judged dead that returns on the same source id. In both cases the stale value is bounded by the old node's own `LocalMaxExpiration`. A node on 4.0 never holds binary events back from itself.

#### Pub/Sub

Streams has a consumer group per node, which is how a node that advertises nothing is found. Pub/Sub has no membership, so over Pub/Sub the node list counts subscribers with `PUBSUB NUMSUB` on every server of the deployment, primaries and replicas, and compares the count with the advertisements.

- More subscribers than the advertisements account for is a node that cannot say what it reads, and it keeps values and events on JSON. A surplus counts only when two views in a row show it, so a node that has subscribed and not yet advertised is absorbed.
- Fewer subscribers than advertised is also unknown, with JSON after the same two views. It is how a node that crashed shows, since its advertisement outlives its connection. It is a departure, so it never restarts the hold.
- `PUBSUB NUMPAT` counts the pattern subscriptions of the whole server. Another app on the same Redis that subscribes to a pattern, such as a keyspace listener, keeps binary events on JSON, and so does a tool left running. Set `AssumeAllNodesCanRead` to attest that none of them needs to read binary events.
- If the server refuses `PUBSUB NUMSUB` (no permission, or the command is disabled or unknown) or a server cannot answer, the count is unknown and writes stay JSON unless `AssumeAllNodesCanRead` is set. The node logs a Warning once. A custom `IRedisChannelStrategy` that returns a pattern or a sharded channel cannot be counted either.

A node that crashed keeps the writes on JSON for as long as its advertisement lives and for two views after it expires.

#### Migrating stored values to the new format

Switching what a node writes leaves the values already in Redis in their old format. They still read, so nothing has to move. `Serializer.MigrateOnRead` moves them as they are read: a policy that sets it rewrites each value it reads from Redis into its `Write` format, in the background. There are no operator phases. The node list decides the write switch, and migration follows it.

- A rewrite only goes upward. A value is rewritten when the policy's format is one this node may write now and the value is stored in another format the policy reads. It is never rewritten toward JSON. While the node list holds the format back, nothing is rewritten, and a policy that writes JSON rewrites nothing. With `Mode = Force` the configured format is always the one that may be written.
- A rewrite only sees what a read found in Redis. A value served from the local tier, a value outside the policy's `Read` list and a value in an id nobody registered are never rewritten.
- A rewrite stays off the caller's path. The read returns its value and queues the rewrite. The rate is bounded: a key is offered at most once a minute, about 100 offers a second per process, and a value over 256 KiB is not offered. These limits are fixed. Past a limit the offer is dropped and counted, and a later read offers the key again. A fleet of N nodes puts up to N times the per-process rate on Redis. Just before it writes, a rewrite asks the node list again, and counts the value `held` if a node that cannot read the format joined meanwhile.
- A rewrite is a compare-and-set. It replaces the bytes that were read only if the key still holds them, and keeps the TTL. A value that another node changed in between wins and is counted `changed`. A rewrite publishes no event and does not move `_version_`, so other nodes keep what they cached.
- A rewrite only happens if the value comes out the same. The value is encoded in the new format and compared with what was read. A value that would come out different, or that the target serializer throws for, is left as it is and counted `lossy`, with a Warning in the log. Examples are a read into a type with fewer members than the stored value, a number or enum stored as a string, and a member the serializer leaves out when it is null. Such a value stays in its format until the next write. A value equal to `default(T)` and an empty value (the cached null) are never offered.
- A hash is decided per field. Fields in another readable format are rewritten together, and fields already in the write format are left. A hash with a field the call cannot read misses whole, and nothing in it is rewritten. `_metadata_` is not part of a rewrite.
- A rewrite sends a script only where `ReadScriptsEnabled` is on (the default), and goes back to a transaction for good once the server refuses the script. The script needs a user that may run `EVAL` and `EVALSHA` and write (`EVAL_RO` is not enough), and it runs on Redis 6 too.
- Give every node the same `Write` before you turn `MigrateOnRead` on. Nodes with different `Write` formats and `MigrateOnRead` rewrite each other's values back and forth, which is wasted load that never drains.
- `MigrateOnRead` does nothing for the distributed-cache provider (`AddDistributedCache`), which registers no serializer, or for an app with no serializer registered. No warning is logged. On shutdown the queue is dropped, and because a rewrite is a single compare-and-set, nothing is left half-written.

An app with a serializer registered counts every value it reads or writes and what became of each rewrite.

| Metric | Counts |
|---|---|
| `uipath.caching.serializer.read` (tags `format`, `cache`) | Values read from Redis, by the format they were stored in: `json`, or the name the serializer is registered under. |
| `uipath.caching.serializer.write` (tags `format`, `cache`) | Values written, by format. It reports `json` while the node list holds the format back. |
| `uipath.caching.serializer.rewrite` (tags `outcome`, `cache`) | Offered values by outcome: `done`, `changed`, `lossy`, `held`, `ratelimited`, `dropped` or `failed`. |

Alert on these:

- `uipath.caching.serializer.rewrite` with `outcome` `failed` above zero for several minutes. Redis refused or timed out a rewrite, with a Warning in the log. Values keep reading and nothing is lost.
- `uipath.caching.serializer.unreadable` rising after the switch. A node cannot read a format, as after a rollback or a deploy that lost the registration.
- `uipath.caching.format.effective` at 0 for the format you set, long after the node list should agree. No migration starts while it holds.

`ratelimited` and `dropped` mean reads find values faster than they are rewritten, so the drain takes longer, which is harmless. `lossy` counts values that cannot migrate and stay in their format until written. `changed` points to hot keys.

#### Telling when the old format is gone

Take two readings together.

The first is what is stored. `RedisCacheProvider.CountFormatsAsync` scans the keys of a name pattern and counts strings and hashes by format. Get the provider from the container (it needs `using UiPath.Caching;` and `using UiPath.Caching.Redis;`) and pass the names you call the caches with. It derives the keys from the same key strategy the caches use, so `orders:*` is `{app}:s:orders:*` for strings and `{app}:h:orders:*` for hashes.

```csharp
var redis = services.GetServices<ICacheProvider>().OfType<RedisCacheProvider>().Single();
var counts = await redis.CountFormatsAsync("orders:*", cancellationToken);
// { "json": 18234, "messagepack": 1203412 }   ("unknown" is CacheValueFormats.UnknownName)
```

A headerless value counts as `json`, a registered id under its serializer's name, an entry frame as `frame` (and as `frame_windowed` too when it has a stale window), and anything else as `unknown`. A hash counts once under each format any of its user fields is in, so the counts can add up to more than the keys. A hash is sampled, not counted whole: only its first 256 user fields are read. On a cache with `FrameClock = Client` and `EntryMetadataEnabled`, values sit in frames, so the inventory does not show how far a migration has come there, and `MigrateOnRead` and the sweep leave frames as they are. The scan walks the whole keyspace of every primary twice, once for strings and once for hashes, so run it off peak.

The second is what is still read. `uipath.caching.serializer.read` with `format` `json` falls to zero as values are rewritten or expire. It shows what the fleet depends on now, which a scan taken once does not.

The old format is drained when the inventory shows no `json` and `uipath.caching.serializer.read` shows none over a window as long as your longest `DistributedExpiration`. Values that are `lossy`, equal to `default(T)` or over the size limit leave only by a write or by expiry. When only those remain, stop waiting, because they read as they always did. Draining does not retire the JSON decoder. Under `Auto`, `Read` must keep `json`, because the writer falls back to it.

#### Counting by reason and sweeping what reads do not reach

`MigrateOnRead` moves only what a read finds. A value nobody reads, a key with no TTL and a skipped key stay in the old format. Two more calls on `RedisCacheProvider` work through them. Both are for an operator and run off the request path, because they cost commands per key that a request never pays.

- `CountFormatsByReasonAsync(CacheKey keyPattern, token)` returns the inventory with the reason a value is where it is, as a `FormatInventoryReport`. The reasons include `format_json`, `format_<name>` for a registered serializer, `format_unknown`, `format_frame`, `empty` (the cached-null marker), `oversize` (a headerless string over 256 KiB), `no_ttl` and `hash_sampled`. The count of each reason is also tracked as `uipath.caching.format.inventory{reason,group}`. An overload takes a `group`, so inventories of two sets of keys do not replace each other's gauge.
- `SweepFormatsAsync<T>(CacheKey keyPattern, FormatSweepOptions options, token)` rewrites the strings under the pattern into the format the default policy writes, in place. It uses the same lossless check and compare-and-set as a read's rewrite, never calls the origin and looks at strings only. It throws `InvalidOperationException` when no serializer is registered or the default policy writes JSON.

The sweep's limits matter for the schedule. `RatePerSecond` (50 by default) paces the keys. `MaxValueBytes` (256 KiB, never more) leaves a bigger value as oversize. `Budget` ends a pass before the next key it would take in full, and `NextCursor` of the report, passed back as `Cursor`, continues from there. A Redis error that is not the key's own ends the pass with a report and a cursor instead of throwing. `Completed` is true when every primary has been scanned to its end.

In the report, `Converted` and `Changed` (a writer got there first) are the writes. `Lossy`, `DefaultOrEmpty` and `Oversize` are the residue that leaves only by a write or by expiry. `Held` means the node list does not allow the format now (the pass ends) or the byte budget was full (counted, and the pass goes on). `Current`, `Unreadable`, `Framed` and `Recent` are skipped. Each outcome is tracked as `uipath.caching.format.sweep{outcome,group}`, and `FormatSweepOptions.Group` names the group tag.

Run a pass off peak at a rate the Redis server can spare, then run the inventory again. What is left in `format_json` should be the residue reasons only.

#### Rolling back

Rolling back to a build that cannot read the format needs no step. As soon as a node that cannot read it joins, the node list holds the format back, so the new nodes write JSON again and rewrite nothing. The old nodes miss on the values already migrated, and the generator writes them back as JSON. An old node never rewrites upward. A value that no old node ever reads stays in the new format and still reads on the new nodes. Under `Force`, or with `AssumeAllNodesCanRead`, nothing holds the format back, so turn `MigrateOnRead` off before rolling back. Otherwise a node that can read the format keeps rewriting the JSON the old nodes write. Turning it off stops migrating altogether, and what was rewritten stays rewritten.

#### Events never retire JSON

Migration moves values, never events. An event is not a stored cache value, so there is nothing to drain and the inventory does not see it. A Redis Streams topic keeps events in the stream until it trims them, so they can be replayed. The event decoders read JSON and binary for good, so events written before a fall back, or replayed from a stream backlog, still decode, and a node before 4.0 skips a binary event silently. Keep the JSON event decoder, even when every value is migrated.

## Swapping the default factories

`ICacheFactory` and `ICachePolicyFactory` each have a default DI registration set up by `AddCaching`: the concrete `CacheFactory` and `DefaultCachePolicyFactory`. To substitute either, use the fluent `Use*Factory` extensions on `ICachingBuilder`. They call `Services.Replace(...)` internally, so the swap survives the rest of the `AddCaching` pipeline, which uses `TryAddSingleton` and would otherwise lose to the default registration.

### `builder.UseCacheFactory<T>()`

Three overloads, each producing the same end-state (the registered `ICacheFactory` is your type):

```csharp
using UiPath.Caching;
using UiPath.Caching.Config;

services.AddCaching(
    section,
    builder =>
    {
        builder.AddRedisConnection().AddRedis().AddInMemoryRedis();

        // (a) Generic: DI activates the type, injecting any dependencies it needs.
        builder.UseCacheFactory<MyCacheFactory>();

        // (b) Instance: pass an already-constructed factory (test fixtures, multi-tenant routers).
        builder.UseCacheFactory(new MyCacheFactory());

        // (c) Factory delegate: full control over construction with the service provider.
        builder.UseCacheFactory(sp => new MyCacheFactory(sp.GetRequiredService<IFoo>()));
    },
    o => { section.Bind(o); o.KeyNamespace = "my-service"; });
```

All three overloads short-circuit when `CacheOptions.Enabled` is `false`. The `NullCacheFactory` registered by `AddCaching` for the disabled master switch is preserved, matching the behavior of `AddBroadcast` and `AddOpenTelemetry` when caching is fully disabled.

A custom `ICacheFactory` that wants to expose its policy factory implements `IPolicyDefaults` as well, as `CacheFactory` does. A `PolicyFactory` property on a class that implements only `ICacheFactory` is never read. The DI-registered `ICachePolicyFactory` still wins inside the `Cache<T>` and `HashCache<T>` constructors, and the factory's `PolicyFactory` is the fallback when no DI factory is registered.

### `builder.UseCachePolicyFactory<T>()`

Same three overloads, same `Enabled` short-circuit:

```csharp
using UiPath.Caching;
using UiPath.Caching.Config;

services.AddCaching(
    section,
    builder =>
    {
        builder.AddRedisConnection().AddRedis().AddInMemoryRedis();
        builder.UseCachePolicyFactory<MyPolicyFactory>();
        // or
        builder.UseCachePolicyFactory(new MyPolicyFactory());
        // or
        builder.UseCachePolicyFactory(sp => new MyPolicyFactory(sp.GetRequiredService<IFoo>()));
    },
    o => { section.Bind(o); o.KeyNamespace = "my-service"; });
```

The default `DefaultCachePolicyFactory` resolves policies by name against `CacheOptions.Policies` (case-insensitive) and exposes three members: `Resolve(string policyName)` returns the pre-merged named policy or `null` when the name is absent; `Default` returns `CacheOptions.DefaultCachePolicy` (also nullable); `Keys` enumerates the configured policy names so validators (and your replacement, if you implement one) can walk the registered set without re-binding the options. Each named policy is pre-merged with `Default` at construction. Replace it when you need:

- A completely different resolution source (e.g. resolve policies from a remote configuration store).
- Custom merge semantics (e.g. layered defaults: type → assembly → app-wide).
- A dynamic policy that recomputes on every `Resolve` call (the default snapshots once at startup).

The `CachePolicyMerger` static helper (public in `UiPath.Caching.Config`) exposes the canonical "primary wins, fallback fills" merge for `CachePolicy` if your custom factory wants to reuse it. `CachePolicyFactoryValidator.Validate(factory, distributedLockPollInterval)` runs the same per-policy validation that `DefaultCachePolicyFactory`'s constructor applies (lock invariants, jitter range, rehydrate fields, `LocalExpirationDisconnected ≤ LocalExpiration`); call it at the end of your own factory's constructor to opt into the rules.

## Customizing what already has a seam

These extension points are documented elsewhere:

- To bridge to your own telemetry surface, implement `ICachingTelemetryProvider`. See [recipes/custom-telemetry-provider.md](../recipes/custom-telemetry-provider.md).
- To control multiplexer creation or the OTel integration, implement `IConnectionMultiplexerFactory`. See [recipes/opentelemetry-multiplexer-factory.md](../recipes/opentelemetry-multiplexer-factory.md).
- To change the cache key shape, implement `ICacheKeyStrategy` or use `PrefixCacheKeyStrategy`. See [telemetry-and-strategies.md#cache-key-strategies](telemetry-and-strategies.md#cache-key-strategies).
- To change stream and channel naming, implement `IRedisStreamKeyStrategy` and `IRedisChannelStrategy`. See [broadcast.md#code-side-overrides](broadcast.md#code-side-overrides).
- To use a different distributed lock backend, implement `IDistributedLock` and register it as a singleton. `AddInMemoryRedis()` registers the default `RedisDistributedLock` automatically, so opt out only when you want a non-Redis lock store.
- To change how a `CachePolicy` is resolved at `ICache<T>` construction, implement `ICachePolicyFactory`. The default reads `CacheOptions.Policies` by `typeof(T).FullName`.

## Controlling time

Every expiration decision in the library reads one clock: the `System.TimeProvider` that `AddCaching` registers, `TimeProvider.System` unless the container already has one. It is also what the in-memory tier's `MemoryCache` judges deadlines by, so a deadline is always computed and evaluated against the same "now". Nothing reads `DateTimeOffset.UtcNow` and no options object carries a clock of its own.

To drive time in tests or a simulation, register the clock before `AddCaching`:

```csharp
services.AddSingleton<TimeProvider>(new FakeTimeProvider(start));
services.AddCaching(b => b.AddMemory());
```

Constructing a cache by hand takes the same `TimeProvider` as a constructor argument. `TimeProviderExtensions.ToDateTimeOffset(...)` turns a lifetime into an expiration, saturating at `DateTimeOffset.MaxValue` so `TimeSpan.MaxValue` stays "no TTL".

## See also

- [concepts.md](../concepts.md): providers, layers, topics and the surface vocabulary used above.
- [reference/interfaces.md](../reference/interfaces.md): full signatures of every interface mentioned on this page.
- [reference/settings.md](../reference/settings.md): the `DefaultCache` and `DefaultTopic` settings that select a registered provider.
