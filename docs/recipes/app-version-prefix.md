# App-version cache key prefix

Bake the assembly version into the cache key prefix so deploys invalidate old entries. Old keys can never collide with new keys.

## When to use

- Caches whose value shape might change between deploys, such as cached DTOs that follow the service's contract.
- Caches that hold computed or projected data tied to the service's logic.
- When you do not want to write explicit invalidation code at every deploy.

## Code

```csharp
using System.Reflection;
using UiPath.Caching;

public static class CacheKeyStrategies
{
    private static readonly string ApplicationVersion =
        Assembly.GetEntryAssembly()!.GetName().Version!.ToString();

    public static ICacheKeyStrategy AppVersionPrefix(string prefix) =>
        new PrefixCacheKeyStrategy(
            string.Join(CacheOptions.KeySeparator, prefix, ApplicationVersion));
}
```

Use it like any other strategy:

```csharp
public static class MyCacheFactoryExtensions
{
    private static readonly ICacheKeyStrategy OrdersStrategy =
        CacheKeyStrategies.AppVersionPrefix("orders");

    public static ICache<Order> Orders(this ICacheFactory f) =>
        f.CreateCache<Order>(KnownCacheProviderNames.InMemoryRedis, OrdersStrategy);
}
```

Cache keys for `Orders` will now look like `<KeyNamespace>:s:orders:1.2.3.0:<key>` instead of `<KeyNamespace>:s:orders:<key>`. The `s` or `h` segment between the key namespace and the strategy prefix is added by `DefaultRedisKeyStrategyFactory`. It separates `ICache<T>` string keys from `IHashCache<T>` hash keys. An `IHashCache<Order>` with the same strategy lands at `<KeyNamespace>:h:orders:1.2.3.0:<key>`.

## Notes

`Assembly.GetEntryAssembly()` returns the host's entry assembly, which for an ASP.NET Core app is typically the web project. Use `Assembly.GetExecutingAssembly()` to version against the assembly that holds the strategy instead.

The version is captured once at type initialization through `static readonly`. A redeploy is a new process, which captures the new version. Nothing needs to invalidate the cached value at runtime.

The trade-off is a cold cache on every deploy. If your hit rate drives performance, latency degrades after each deploy until the cache warms up. Use `CachePolicy.JitterMaxDuration` so the warm-up does not cause an expiration spike one TTL later. See [how-to/resilience.md](../how-to/resilience.md).

The old keys are not deleted. They age out through the Redis TTL. If you have very long-lived keys (`DistributedExpiration` measured in days), stale keys cost memory until they expire. Use a shorter TTL, or run a periodic `SCAN` and `DEL` tied to your release pipeline.

## When not to use

- Caches that must survive deploys, such as session caches keyed by an external session id or OAuth refresh tokens. Use explicit invalidation instead.
- Caches where the value shape is stable across deploys, such as external API response bodies. The version prefix adds churn for no benefit.
- Services that deploy many times per day with a low cache TTL. The cold-start cost dominates.

## See also

- [how-to/telemetry-and-strategies.md](../how-to/telemetry-and-strategies.md)
- [how-to/resilience.md](../how-to/resilience.md)
- [recipes/factory-extension-methods.md](factory-extension-methods.md)
