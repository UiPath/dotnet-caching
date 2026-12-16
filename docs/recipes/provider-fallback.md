# Provider fallback (InMemoryRedis vs InMemory)

Pick `InMemoryRedis` when Redis is enabled in config and fall back to `InMemory` otherwise, so the same code runs in local development without Redis.

## When to use

- Local development, where running Redis adds friction.
- CLI tools or one-shot jobs that want caching only if Redis is already available.
- Test harnesses that exercise the cache without a Redis dependency.

## Code

```csharp
using UiPath.Caching;

public static class CacheFactoryExtensions
{
    public static ICache<T> CreateMultilayerCache<T>(
        this ICacheFactory factory,
        bool redisEnabled) =>
        factory.CreateCache<T>(redisEnabled
            ? KnownCacheProviderNames.InMemoryRedis
            : KnownCacheProviderNames.InMemory);
}
```

Then at the call site:

```csharp
using Microsoft.Extensions.Options;
using UiPath.Caching;
using UiPath.Caching.Redis;

public class UserCache
{
    private readonly ICache<User> _cache;

    public UserCache(ICacheFactory factory, IOptions<RedisCacheOptions> redis)
    {
        // RedisCacheOptions binds from "Caching:Redis"; Enabled defaults to true and
        // can be flipped to false in appsettings.Development.json to force the InMemory
        // fallback without code changes.
        _cache = factory.CreateMultilayerCache<User>(redis.Value.Enabled);
    }
}
```

## Notes

`KnownCacheProviderNames` carries the canonical strings. The three base providers are `InMemoryRedis`, `Redis` and `InMemory`, and the class also has four per-transport flavors of the in-memory providers (see [Flavors](../how-to/broadcast.md#flavors-of-inmemoryredis-and-inmemory)). Use the constants and do not hand-type the names.

The `redisEnabled` gate shown here is any boolean that tells you Redis is reachable in this environment. Common choices are a top-level `Redis:Enabled` flag, a non-empty `Redis:ConnectionString` or an environment-variable check. The extension method keeps the branching in one place.

Cross-node sync is what changes. `InMemory` has no cross-node invalidation unless you wire `BroadcastEnable: true` on it, which requires a connected broadcast channel anyway. A write on node A is then invisible to node B's cache. For local development (a single process) this is fine. For multi-host deployments it is a correctness bug. See [When not to use](#when-not-to-use).

Without a wrapper, `factory.CreateCache<User>(KnownCacheProviderNames.InMemoryRedis)` does the same from configuration: when the provider it names is disabled or not registered, the factory gives `Caching:DisabledProviderFallback` once you set it, for example to `InMemory`. With it set, an unknown name throws. See [reference/settings.md](../reference/settings.md#caching-cacheoptions).

The `DefaultCache` setting in `appsettings.json` is the fallback for callers that do not specify a provider. Set it to `InMemoryRedis` and force `InMemory` in local development. Production callers then get the real cache and dev callers get the simpler one.

## When not to use

- Multi-host deployments. `InMemory` per node means stale reads, so use `InMemoryRedis` and require Redis as a dependency.
- Caches that must survive a process restart. `InMemory` does not persist.
- Caches where the local tier `SizeLimit` on `InMemoryRedis` and the `InMemory` limit must behave the same. The two providers have separate size semantics.

## See also

- [concepts.md](../concepts.md)
- [reference/settings.md](../reference/settings.md)
