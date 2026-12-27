# Second Redis connection: named caching stacks

`services.AddNamedCaching("SecondaryRedis", configuration, chain)` registers a complete second caching stack on its own Redis server (or on the application's, see "On the application's own connection"). The stack has its own `ICache`, `IHashCache`, `ISetCache`, `IDistributedLock`, broadcast topics, connection warm-up and planned-maintenance tracking, reached through keyed services under the stack's name. The stack reads the same `Caching` section as the primary, so every cache option is shared. Only the connection differs: `Connections:SecondaryRedis` is laid over `Connections:Redis`.

## When to use

- Two Redis servers with different lifetimes, tenants, regions or SLAs, and the application needs both.
- Migrating from one Redis to another while both are live.
- A hot, small cache and a large, cold one that must not share a connection's multiplexer or its `syncTimeout`.

## Code

```json
{
  "Caching": {
    "KeyNamespace": "app",
    "Connections": {
      "Redis":          { "ConnectionString": "redis-a:6379,abortConnect=false", "WarmUpOnStart": true },
      "SecondaryRedis": { "ConnectionString": "redis-b:6379,abortConnect=false" }
    }
  }
}
```

```csharp
using UiPath.Caching.Config;
using UiPath.Caching.Queue.Config;

// The primary stack, as always.
builder.Services.AddCaching(builder.Configuration, b => b
    .AddRedisConnection().AddBroadcast().AddRedis().AddInMemoryRedis().AddMemory().AddQueueInMemoryRedis());

// The second stack: the same chain minus AddRedisConnection, which the stack adds itself from Connections:SecondaryRedis.
builder.Services
    .AddNamedCaching("SecondaryRedis", builder.Configuration, b => b
        .AddBroadcast().AddRedis().AddInMemoryRedis().AddMemory().AddQueueInMemoryRedis())
    .ExposeQueueCaches();   // UiPath.Caching.Queue: ISetCache, ISetCache<T>, IQueueCacheFactory under the same name
```

```csharp
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching;
using UiPath.Caching.Locking;

// A consumer. The primary stack is resolved as always; the secondary by key. Prefer the keyed
// ICacheFactory, as with the primary: it picks the provider from DefaultCache.
public class OrdersService(
    ICacheFactory primary,
    [FromKeyedServices("SecondaryRedis")] ICacheFactory secondary,
    [FromKeyedServices("SecondaryRedis")] IDistributedLock secondaryLock,
    [FromKeyedServices("SecondaryRedis")] ICache<Order> orders)   // typed caches are keyed too
{
    private readonly ICache _hot = primary.CreateCache();
    private readonly ICache _cold = secondary.CreateCache();
}
```

## Notes

Under the stack's name: `ICacheFactory`, `ICache`, `IHashCache`, `ICache<T>`, `IHashCache<T>`, `ICacheKeyStrategy`, `ICachePolicyFactory`, `IDistributedLock`, `ITopicFactory`, `IRedisConnector` and `IRedisPlannedMaintenance`. The typed caches resolve the stack's own key strategy and policy factory, so they address the same keys as its unkeyed `ICache<T>` would. `ExposeQueueCaches()` from the Queue package adds `IQueueCacheFactory`, `ISetCache` and `ISetCache<T>`. Anything else the chain registers is reached with `.Expose<TService>()`, for example `.Expose<IDistributedCache>()` after `AddDistributedCache(...)` in the chain, or `.Expose<ICache>(stack => stack.GetRequiredService<ICacheFactory>().CreateCache("Redis"))` for a value built from the stack's services. Each exposure is optional, exactly as on the unkeyed side: a service the chain does not register (`IRedisPlannedMaintenance` with planned maintenance off, `ICachePolicyFactory` on a disabled stack) reads as absent rather than failing the lookup.

The stack owns what it registers and disposes it with the application container, which also tracks each exposed service, so an exposed `IDisposable` is disposed twice. `IDisposable` already requires that to be safe, and every service the library exposes honors it.

The application's own `AddCaching` has to be there too. A stack stands beside it, reading its section, inheriting its connection and taking the one process-wide key casing from it; a stack on its own is refused when it is first resolved.

`AddNamedCaching` binds `Connections:Redis` first and `Connections:{name}` over it, so a key the stack's section leaves unset (`ConnectionStringExtraParams`, `WarmUpOnStart`, `ProfilerEnabled`, …) keeps the primary connection's value. Registration fails unless `Connections:{name}` carries a `ConnectionString` of its own, or `configureConnection` supplies one: inheriting every key would land the stack on the primary's server. The stack is refused again at first resolution if that connection resolves to nothing, or to the application's resolved primary one, wherever either was set, so a misspelled section or a copied value cannot silently put two stacks on one server. Neither refusal names the value, which can carry credentials. The chain must not call `AddRedisConnection`; a chain that does fails when the stack is first resolved. Settings that need code (`ConnectionFactory`, a token provider) go through `configureConnection`, applied after both sections.

Everything the chain registers lives once per stack: the connector, the caches, the local memory caches of `AddInMemoryRedis` and their invalidation topics, the locks, the hosted services. Nothing Redis-facing and no memory cache is shared with the primary, so a key written through one stack is a miss through the other even on the same machine. Registrations the stack needs beyond the chain (a custom `IConnectionMultiplexerFactory`, Entra authentication, a serializer) go through `configureServices`, which runs before the chain and receives the application container for anything that must be shared:

```csharp
using Microsoft.Extensions.Options;
using UiPath.Caching.Redis;

// Same chain as above.
services.AddNamedCaching("SecondaryRedis", configuration, chain,
    configureServices: (child, root) => child.AddTransient<IConnectionMultiplexerFactory>(sp =>
        new OpenTelemetryConnectionMultiplexerFactory(sp.GetRequiredService<IOptions<RedisConnectionOptions>>(), root)));
```

| Concern | Behaviour |
|---|---|
| Redis connection, caches, local memory caches, set caches, locks, topics, planned maintenance, warm-up | Separate per stack. |
| Cache options, policies, `KeyNamespace`, provider and queue options | Shared: the same `Caching` section. Keys look identical on both servers; the server is what separates them. |
| `Connections:Redis` | Replaced, key by key, by `Connections:{name}`. |
| Logging, telemetry, clock, key masking, `JsonSerializerOptions` | Forwarded from the application container. One meter and one activity source report both stacks; everything the stack sends through `ICachingTelemetryProvider` carries a `CachingStack` property with its name. |
| Redis profiler | Per stack, so each connection's dependencies name its own server. A session the application opens on its `IRedisProfiler` is opened on the stack's too. |
| Resilience | The application's settings, on a pipeline of the stack's own. The application's own `IResiliencePipelineProvider`, or the Polly package's, is shared as it is, circuits included. The stack's own section or chain wins. The router's stacks always run the built-in pipeline. See [Named caching stacks](../how-to/resilience.md#named-caching-stacks). |
| CloudEvents, Entra authentication, a custom `IConnectionMultiplexerFactory` | Per stack: add them to the chain or through `configureServices`. |
| `IDistributedCache` | `AddDistributedCache(...)` in the chain, then `.Expose<IDistributedCache>()`. |
| Health check | A second `RedisHealthCheck` over the keyed connector, per [redis-health-check.md](redis-health-check.md). |

`AddNamedCachingOnPrimaryConnection(name, configuration, chain)` is the same stack on the application's `IRedisConnector`, for a second set of caches or topics that must not open a second multiplexer. It takes no `configureConnection`, and refuses a `Connections:{name}` section, which it would ignore. The connector, the profiler and planned-maintenance and disruption state are the application's, stay its to dispose, and are not exposed again under the stack's name; the stack runs no `RedisStreamHealthMaintainer`, since the application's covers the same keyspace. The stack is a node of its own: `?stack={name}` is added to its source URI, so its Streams consumer group is its own and both it and the application hear every event of a topic key they share, while its local memory caches stay its own. Keys are not separated: the same cache name and key address the same Redis entry from both, so use different cache names for entries that must not meet. Disposing the application's container before the stack's makes the stack's topics throw `ObjectDisposedException`; the host disposes them in the right order at shutdown.

When the second server needs different *cache* options too, pass `sectionName`: `AddNamedCaching("cold", configuration, chain, sectionName: "CachingCold")` binds everything from `CachingCold`, with the connection at `CachingCold:Connections:cold`. The two sections must agree on `KeyCasing`, because `AddCaching` seeds the process-wide `CacheKey.DefaultCasing`; a stack that differs is refused, naming both values, whether the casing came from its section or from a `Configure<CacheOptions>` in `configureServices`.

The start-up warm-up (`Caching:StartupWarmUp`) runs in the application container only, so it opens the primary connection at start and leaves a stack's own connection lazy. Set `WarmUpOnStart` on the primary connection (the stack inherits it) to open the stack's connection at start too. A connection is otherwise opened by the first command through `ICache`, `IHashCache` or `ISetCache`, read or write: a connector reports itself connected until it has a multiplexer that says otherwise, so the operations that check `IsConnected` first go through and open it. With warm-up, the stack's hosted services, started with the host, open the second connection at startup, and both servers log a handshake as the app starts.

The name is the DI key and the connection section, so it is case-sensitive as a key. `Redis` is refused, since it names the primary connection, and so is a second `AddNamedCaching` with the same name.

The keyed `IRedisConnector` is exposed for the health check and connection diagnostics only. Application code should not talk to it directly, see [avoid-raw-iredisconnector.md](avoid-raw-iredisconnector.md).

The sample app wires a second stack this way, with a second Redis container provisioned by the Aspire host. See [sample-app.md](../sample-app.md).

## When not to use

- One Redis server, separate keyspaces: use a key strategy, see [app-version-prefix.md](app-version-prefix.md), or a connector whose database applies `WithKeyPrefix`. `RedisCacheOptions.KeyPrefix` prepends nothing itself: it only mirrors such a connector's prefix, and set on the shipped `RedisConnector` it disagrees with the connector and is logged as an error. A second connection to the same server gains nothing.
- One connection, a second *provider*: register another `ICacheProvider` and select it by name through `ICacheFactory.CreateCache(name)`, see [how-to/extending.md](../how-to/extending.md#custom-cache-provider).

## See also

- [quickstart.md](../quickstart.md#2-register-the-services): the wiring shape both stacks use.
- [redis-health-check.md](redis-health-check.md)
- [reference/settings.md](../reference/settings.md#cachingconnectionsname-named-caching-stacks): the connection section of a named stack.
