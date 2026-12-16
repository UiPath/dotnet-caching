# Per-cache `ICacheFactory` extension methods

Define a typed-cache extension on `ICacheFactory` per cache, with a pre-built `ICacheKeyStrategy` held in a static field. A single service often defines dozens of these extensions, one per typed cache.

## When to use

- For typed caches that need their own key prefix without allocating the strategy on every call.
- When you want call sites to be one line: `factory.Orders(policies)` instead of `factory.CreateCache<Order>(KnownCacheProviderNames.InMemoryRedis, new PrefixCacheKeyStrategy("orders"), policy)`.

## Code

```csharp
using UiPath.Caching;

public static class MyCacheFactoryExtensions
{
    private static readonly ICacheKeyStrategy OrdersStrategy =
        new PrefixCacheKeyStrategy("orders");
    private static readonly ICacheKeyStrategy UsersStrategy =
        new PrefixCacheKeyStrategy("users");
    private static readonly ICacheKeyStrategy TenantsStrategy =
        new PrefixCacheKeyStrategy("tenants");

    // Resolve the named policy first; CreateCache<T> takes a resolved CachePolicy?, not a policy factory.
    public static ICache<Order> Orders(this ICacheFactory f, ICachePolicyFactory policies) =>
        f.CreateCache<Order>(KnownCacheProviderNames.InMemoryRedis, OrdersStrategy,
            policies.Resolve(typeof(Order).FullName!));

    public static ICache<User> Users(this ICacheFactory f, ICachePolicyFactory policies) =>
        f.CreateCache<User>(KnownCacheProviderNames.InMemoryRedis, UsersStrategy,
            policies.Resolve(typeof(User).FullName!));

    public static IHashCache<TenantField> Tenants(this ICacheFactory f) =>
        f.CreateHashCache<TenantField>(KnownCacheProviderNames.InMemoryRedis, TenantsStrategy);
}
```

Inject and use:

```csharp
public class OrderService(ICacheFactory factory, ICachePolicyFactory policies)
{
    private readonly ICache<Order> _cache = factory.Orders(policies);

    public ValueTask<Order?> GetAsync(int id, CancellationToken token) =>
        _cache.GetOrAddAsync(id, ct => LoadAsync(id, ct), token: token);
}
```

## Notes

The strategies live in `static readonly` fields, so they are allocated once at type initialization and not on every `Orders()` call. With dozens of caches this matters: a DI scope that creates services per request would otherwise allocate one strategy instance per call.

`factory.CreateCache<T>(providerName, keyStrategy, policy)` returns an `ICache<T>`. It wraps the provider's non-generic `ICache` with the strategy applied and the resolved policy snapshotted at construction. `factory.CreateHashCache<T>(providerName, keyStrategy)` does the same for a hash cache. A null key strategy keeps the default one. If you do not need a named policy, omit the third argument and the cache falls back to its factory's default policy on every call.

`KnownCacheProviderNames.InMemoryRedis` is the usual choice in production, since most services use the multilayer cache. If you need provider fallback (`InMemoryRedis` in production, `InMemory` in local development), wrap the factory call. See [recipes/provider-fallback.md](provider-fallback.md).

To bake the assembly version into the strategy so deploys invalidate old keys, see [recipes/app-version-prefix.md](app-version-prefix.md). The shape is the same and only the strategy changes.

## When not to use

- Dynamic-key scenarios where the prefix or value type changes per call, such as a generic per-request cache behavior. Use the non-generic `ICache` directly. See [recipes/mediatr-pipeline-behavior.md](mediatr-pipeline-behavior.md).
- Caches that only ever read or write one key. An extension method is more than a one-call cache needs.

## See also

- [quickstart.md](../quickstart.md)
- [concepts.md](../concepts.md)
- [recipes/app-version-prefix.md](app-version-prefix.md)
- [recipes/provider-fallback.md](provider-fallback.md)
- [reference/interfaces.md](../reference/interfaces.md)
