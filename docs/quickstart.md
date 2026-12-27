# Quickstart

This page takes you from an empty project to a working `ICache<T>`. You install the packages, register the services, add two settings and call the cache.

## 1. Install

```bash
dotnet add package UiPath.Caching
dotnet add package UiPath.Caching.CloudEvents
```

`UiPath.Caching` brings `UiPath.Caching.Abstractions` with it.

`UiPath.Caching.OpenTelemetry` is optional. It sends the library's traces and metrics to OpenTelemetry. See [Telemetry and strategies](how-to/telemetry-and-strategies.md).

## 2. Register the services

Wrap `AddCaching` in one static extension method, so the wiring lives in one place.

```csharp
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.CloudEvents;
using UiPath.Caching.Config;

public static class CachingExtensions
{
    public static IServiceCollection ConfigureCaching(this IServiceCollection services, IConfiguration configuration)
    {
        return services.AddCaching(configuration, Configure);

        static void Configure(ICachingBuilder builder) => builder
            .AddRedisConnection()
            .AddBroadcast()
            .AddRedis()
            .AddInMemoryRedis()
            .AddMemory()
            .AddCloudEvents();
    }
}
```

Call it from `Program.cs`:

```csharp
builder.Services.ConfigureCaching(builder.Configuration);
```

Pass the configuration root. This overload reads the `Caching` section and binds `CacheOptions` from it.

The builder calls do the following:

- `AddRedisConnection` registers the Redis connection that the other calls use.
- `AddBroadcast` registers the topics that carry invalidations between nodes.
- `AddRedis`, `AddInMemoryRedis` and `AddMemory` register the three cache providers. The `DefaultCache` setting picks the one an injected cache uses. It defaults to `InMemoryRedis`, the two-tier provider.
- `AddCloudEvents` wraps broadcast events in the CloudEvents envelope.

The Redis reads and writes run behind a timeout, a retry and a circuit breaker, with no call to add them. See [Timeout, retry and circuit breaker](how-to/resilience.md#timeout-retry-and-circuit-breaker) for the settings and how to turn them off.

### Setting options from code

To set a value from code, use the overload that takes a section and an options callback:

```csharp
var section = configuration.GetSection("Caching");
services.AddCaching(section, Configure, options =>
{
    section.Bind(options);
    options.KeyNamespace = "my-service";
});
```

This overload binds nothing by itself. Without the `section.Bind(options)` line, the settings of the `Caching` section never reach `CacheOptions`, and only the values the callback assigns apply.

## 3. Add the settings

```json
{
  "Caching": {
    "KeyNamespace": "my-service",
    "Connections": {
      "Redis": { "ConnectionString": "localhost:6379" }
    }
  }
}
```

Every Redis key starts with `KeyNamespace`. Services that share a Redis server need different values. A blank value makes the first Redis operation throw.

Every other setting has a default. For a deployed service, also set the connection timeouts:

```json
{
  "Caching": {
    "KeyNamespace": "my-service",
    "Connections": {
      "Redis": {
        "ConnectionString": "localhost:6379",
        "ConnectionStringExtraParams": "abortConnect=false,connectRetry=2",
        "ConnectTimeout": "0:00:02.500",
        "SyncTimeout": "0:00:02.500",
        "AsyncTimeout": "0:00:02.500"
      }
    }
  }
}
```

The [settings reference](reference/settings.md) describes every option. The sample's [`appsettings.all.json`](../samples/UiPath.Caching.Sample/appsettings.all.json) shows them in one file.

## 4. Use the cache

Inject `ICache<T>` and call `GetOrAddAsync`:

```csharp
using UiPath.Caching;

public class UserService(ICache<User> cache, IUserRepository repository)
{
    public ValueTask<User?> GetUserAsync(int userId, CancellationToken token) =>
        cache.GetOrAddAsync(
            cacheKey: $"user:{userId}",
            generator: ct => repository.LoadAsync(userId, ct),
            expiration: TimeSpan.FromMinutes(5),
            token: token);
}
```

On a miss the generator runs once and the cache stores its result in both tiers. Later calls return the stored value.

An injected `ICache<T>` uses the key as you pass it. Two types that use the same key collide, so put the entity name in the key. The cache takes its policy from the named policy whose name is the full type name of `T`, when one is configured.

The lambda form is the one to start with. [Choosing a GetOrAdd overload](how-to/choosing-a-get-or-add-overload.md) lists the other forms and what each costs.

### A key prefix per type

To add the prefix in one place, build the cache through `ICacheFactory` with a key strategy:

```csharp
using UiPath.Caching;

public static class CacheFactoryExtensions
{
    private static readonly ICacheKeyStrategy UserKeys =
        new PrefixCacheKeyStrategy("user", CacheOptions.KeySeparator);

    public static ICache<User> Users(this ICacheFactory factory, ICachePolicyFactory policies) =>
        factory.CreateCache<User>(
            KnownCacheProviderNames.InMemoryRedis,
            UserKeys,
            policies.Resolve(typeof(User).FullName!));
}

public class UserService(ICacheFactory factory, ICachePolicyFactory policies, IUserRepository repository)
{
    private readonly ICache<User> _cache = factory.Users(policies);

    public ValueTask<User?> GetUserAsync(int userId, CancellationToken token) =>
        _cache.GetOrAddAsync(
            cacheKey: userId,
            generator: ct => repository.LoadAsync(userId, ct),
            expiration: TimeSpan.FromMinutes(5),
            token: token);
}
```

A service with many caches writes one such extension method per type. Each gets its own prefix, so keys never collide.

`ICache` and `IHashCache` are the non-generic forms. They take the value type on each call. Use them when one cache instance holds several types.

## 5. Verify

Run the app and call `GetUserAsync(42, ct)`. Then check these:

- Redis holds the key `my-service:s:user:42`. `my-service` is the `KeyNamespace`, `s` is the keyspace of `ICache` entries and `user:42` is the cache key.
- The library logs under categories that start with `UiPath.Caching`. A warning or an error there points to a connection or configuration problem.
- With `UiPath.Caching.OpenTelemetry` wired, the `UiPath.Caching` source and meter emit activities and `uipath.caching.*` metrics.

## 6. Next steps

- [Concepts](concepts.md) explains providers, tiers, topics, locks, policies and telemetry.
- [Resilience](how-to/resilience.md) covers single-flight, rehydration, jitter, named policies, fail-safe, and the timeout, retry and circuit breaker around Redis.
- [Broadcast](how-to/broadcast.md) covers cross-node invalidation over Redis Streams and Pub/Sub.
- [Hash cache](how-to/hash-cache.md) covers `IHashCache<T>`: one entry with many fields.
- [Telemetry and strategies](how-to/telemetry-and-strategies.md) covers OpenTelemetry and custom key strategies.
- [Redis health check](recipes/redis-health-check.md) adds Redis to the ASP.NET Core health probe.
- [Recipes](recipes/) holds short patterns such as provider fallback and a key prefix per app version.
