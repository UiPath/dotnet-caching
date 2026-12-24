# Do not reach for `IRedisConnector.Database`

Three shapes recur in consumer code that goes around `ICache` straight to `IRedisConnector.Database`. Each has a supported library primitive that does the same job better.

## Anti-pattern 1: hand-rolled `CacheStrategy<T>`

Before (manual JSON, manual TTL, manual sentinels):

```csharp
public class CacheStrategy<T>(IRedisConnector connector) : ICacheStrategy<T>
{
    private const int RetentionPeriod = 300;
    private const string NoValue = "NoValue";

    public async Task CacheValueAsync(string key, T? content)
    {
        var value = content is null ? NoValue : JsonSerializer.Serialize(content);
        await connector.Database.StringSetAsync(key, value, TimeSpan.FromSeconds(RetentionPeriod));
    }
}
```

After (typed cache, automatic TTL, library-side null sentinel via `CacheNullValues`):

```csharp
public class CachedThings(ICacheFactory factory)
{
    private readonly ICache<MyDto> _cache = factory.CreateCache<MyDto>(
        KnownCacheProviderNames.InMemoryRedis);

    public ValueTask<bool> SetAsync(string key, MyDto? value, CancellationToken token) =>
        _cache.SetAsync(key, value, TimeSpan.FromMinutes(5), token);
}
```

Set `CacheNullValues: true` on the provider in `appsettings.json` to persist nulls. Otherwise the cache treats `null` as a miss and drops the entry.

## Anti-pattern 2: `StringIncrement`-based distributed latch

Before (manual once-per-key flag, manual TTL):

```csharp
var count = await connector.Database.StringIncrementAsync(latchKey);
if (count == 1) await connector.Database.KeyExpireAsync(latchKey, TimeSpan.FromMinutes(5));
if (count > 1) return;  // someone else got there first
```

After (`IDistributedLock` with a built-in TTL):

```csharp
await using var handle = await distributedLock.TryAcquireAsync(
    latchKey,
    expiry: TimeSpan.FromMinutes(5),
    token);
if (handle is null) return;  // lock held by someone else, or Redis unavailable
// Do the work; lock is released on DisposeAsync.
```

`AddInMemoryRedis()` registers `RedisDistributedLock` automatically, so the usual opt-in is `DistributedLockEnabled: true` in appsettings (or in a `CachePolicy.Lock` block). Wiring that skips `AddInMemoryRedis()` needs `.AddRedisDistributedLock()` on the builder to register `IDistributedLock` for direct use like the sample above. The `InMemory` provider always uses a no-op lock, so `.AddRedisDistributedLock()` does not give it cross-node single-flight. Use the `InMemoryRedis` provider for that. See [how-to/resilience.md](../how-to/resilience.md).

## Anti-pattern 3: counter-based throttle

Before (manual increment/decrement, manual race correction):

```csharp
var current = await connector.Database.StringIncrementAsync(throttleKey);
if (current > MaxConcurrent)
{
    await connector.Database.StringDecrementAsync(throttleKey);
    throw new ThrottleException();
}
try { /* do work */ }
finally { await connector.Database.StringDecrementAsync(throttleKey); }
```

After: there are two correct shapes, depending on what you need.

- Single-flight per key (one generator runs at a time per cache key): use `CachePolicy.Lock` (a `LockProfile`). See [how-to/resilience.md](../how-to/resilience.md). Most throttle patterns want this.
- Rate limiting (N operations per second): use a dedicated rate limiter such as `System.Threading.RateLimiting`. The cache library is not a rate limiter.

## Why this matters

Hand-rolled patterns on `IRedisConnector.Database` skip every safety net the library provides:

- No telemetry. The `Caching.Stats.*` metrics and events such as `uipath.caching.distributedlock.unavailable` do not cover hand-rolled calls, so you lose visibility into how the cache is used.
- No resilience. The Polly pipeline (`AddResilienceStrategies`) wraps the library's Redis operations with retry and a circuit breaker. Hand-rolled `StringSetAsync` calls bypass it.
- No local tier. `InMemoryRedis` consumers get in-process caching in front of Redis. Hand-rolled `StringGet` hits Redis on every call.
- No tested edge cases. The library covers cluster reconfigurations, planned maintenance and hung connections. Hand-rolled code has to handle them itself.

If you are reaching for `IRedisConnector.Database`, look for the library primitive that does the job and use it.

## See also

- [how-to/resilience.md](../how-to/resilience.md)
- [reference/interfaces.md](../reference/interfaces.md)
- [recipes/factory-extension-methods.md](factory-extension-methods.md)
