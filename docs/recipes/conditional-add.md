# Claim a key exactly once with `TryAddAsync`

Use `TryAddAsync` when only one caller may proceed, keyed by something. It writes the key only if it is absent and returns `true` only to the caller that created it. On a Redis-backed cache that is StackExchange.Redis `When.NotExists` (`SET key value EX ... NX`), one atomic round trip, so exactly one caller across every node wins.

## When to use

- At-most-once side effects, where skipping is the safe failure. For example, send an alert or a welcome email once per user per day.
- Electing a worker: which of N replicas runs a periodic job this tick.
- Dedup markers where the marker's TTL is the dedup window.
- Suppressing duplicate work, as an optimization ahead of an operation that is idempotent anyway.

## When not to use

- As the sole guard on an operation that must eventually happen. The claim marker records that someone started, not that anyone finished. A winner that dies mid-flight leaves the work undone until the TTL lapses. Also, `false` cannot tell you whether the key was already claimed or the write failed. Those cases need a recorded outcome, not a claim.
- When you need a lease you can release early. Use [`IDistributedLock`](../reference/interfaces.md#idistributedlock) instead. See [Notes](#notes).

## Code

```csharp
using UiPath.Caching;

public class DailyDigest(ICacheFactory cacheFactory, IMailer mailer)
{
    // A provider without a shared Redis lets every node win, so name one and check it at startup (see Notes).
    private readonly ICache cache = cacheFactory.CreateCache(KnownCacheProviderNames.Redis);

    // The key is the dedup unit: one send per user per UTC calendar day. The TTL only
    // cleans the marker up afterwards. It is not a rolling 24-hour window, so two
    // triggers minutes apart either side of midnight use different keys and both send.
    private static readonly TimeSpan MarkerTtl = TimeSpan.FromHours(24);

    public async Task SendOnceAsync(string userId, CancellationToken token)
    {
        var claimed = await cache.TryAddAsync(
            (CacheKey)$"digest:{userId}:{DateTime.UtcNow:yyyyMMdd}",
            DateTimeOffset.UtcNow,
            MarkerTtl,
            token: token);

        if (!claimed)
        {
            // Someone else claimed it, or the write could not be completed. Both mean
            // "do not send". That is the whole reason this side effect fits the
            // primitive: skipping is the safe failure, so the ambiguity costs nothing.
            return;
        }

        await mailer.SendDigestAsync(userId, token);
    }
}
```

`TryAddAsync` fits here because not sending is the safe failure. It does not recover the missed digest if the winner crashes between the claim and the send, and it does not tell a lost race apart from a failed write. If your side effect must eventually happen, such as capturing a payment, a claim marker is the wrong shape. The marker says "someone is handling this", never "this was handled". Record the outcome instead (`Pending` then `Captured` on a durable store, or an idempotency key the downstream provider honors) and let redelivery retry until the outcome is written.

The typed surface has the same shape without the `policy` parameter:

```csharp
public class JobElection(ICache<string> cache)
{
    public Task<bool> TryClaimTickAsync(string jobName, DateTimeOffset tick, CancellationToken token) =>
        cache.TryAddAsync(
                (CacheKey)$"{jobName}:{tick:yyyyMMddHHmm}",
                Environment.MachineName,
                TimeSpan.FromMinutes(5),
                token)
            .AsTask();
}
```

## Why not check-then-set

The obvious hand-rolled version is not equivalent:

```csharp
// BROKEN: two callers can both observe "absent" before either writes.
if (!await cache.ContainsAsync<DateTimeOffset>(key, token))
{
    await cache.SetAsync(key, DateTimeOffset.UtcNow, MarkerTtl, token: token);
    await payments.CaptureAsync(eventId, token); // runs twice under concurrency
}
```

The gap between the probe and the write is the whole problem, and narrowing it does not close it. `NX` removes the gap by making the decision part of the write. This is also why `TryAddAsync` is a required member of `ICache` and `ICache<T>` and not a default interface method. A non-atomic emulation would void the only guarantee the method makes. A fallback that reported one answer for every store would hide which stores can arbitrate. Each implementation says what its own store can do.

## Notes

- `false` does not mean the key existed. It means you did not create it: the key already existed, or the write could not be completed (store disconnected, write threw, or the value was a `null` or `default` the cache cannot represent). This fails closed on purpose, so nobody is wrongly told they won. Design the `false` branch so that skipping the side effect is the safe outcome. Nothing recovers the distinction. `IConnectionState.IsConnected` does not, because a serialization or command failure returns `false` with the connection snapshot still healthy, and the snapshot can change either side of the call. `IDistributedLock.TryAcquireAsync` does not either, because it reports backend-unavailable and already-held as the same `null`. If the two readings need different handling, you need a primitive with a richer result than a `bool`.
- A non-positive TTL is a bad argument, not a loss. `expiration` is non-nullable, so a duration that is not strictly positive, or a deadline already past, raises `ArgumentOutOfRangeException` and nothing is written. Returning `false` would be indistinguishable from "somebody else holds the key". To inherit the policy's TTL, call the overload that has no `expiration` parameter.
- Caching switched off means everyone wins. `NullCache.TryAddAsync` returns `true`, because it retains nothing, so no key pre-exists and nobody loses. `ICacheFactory.CreateCache` returns it in two cases. A known provider that is disabled or not registered gives `NullCache` when `DisabledProviderFallback` is set and that fallback is unavailable too. With no fallback set, it gives `NullCache` only when the default provider is unavailable too. An unknown name throws when a fallback is set, and otherwise takes the default provider. A disabled provider can therefore turn at-most-once into at-least-once with no error. Assert the provider you expect at startup: `if (cacheFactory.CreateCache(KnownCacheProviderNames.Redis).Name != KnownCacheProviderNames.Redis) throw ...`. That check also catches a `DisabledProviderFallback` that gave another provider.
- The `NX` write is retryable, so it stays on the shared `Write` resilience pipeline. Retries fire on exceptions only, and the ambiguous case costs nothing. If the write lands but its reply is lost, the retry is refused by the key it just wrote and reports `false`, the same answer the un-retried exception would have produced. A first attempt that never reached Redis is recovered as the `true` it should have been. (`SPOP` in `UiPath.Caching.Queue` is the opposite: a retry pops a second item and loses the first, which is why it has its own opt-in pipeline.)
- It never deletes. `SetAsync` handed a `null` with `CacheNullValues` off removes the key. `TryAddAsync` returns `false` and leaves it alone. With `CacheNullValues` on, a `null` claims the key through the cached-null sentinel. Prefer a meaningful value (a timestamp, the machine name) that makes the claim diagnosable in `redis-cli`.
- The same command applies the TTL, so a won key is never briefly immortal between the write and a follow-up `EXPIRE`. Give every claim a TTL you are willing to wait out. There is no release, so a crashed winner blocks the key until it expires. That is the main reason to prefer `IDistributedLock` for long critical sections.
- It is not a lock. It has no ownership token and no early release, and a later `SetAsync` or `RemoveAsync` on the key silently overwrites the claim. If a bug elsewhere writes that key, exclusion is gone with no error. On the `InMemory` provider the reverse also holds: conditional adds exclude each other through the key's run, but `SetAsync` takes nothing. A set landing between the probe and the write is overwritten by the claim, which still reports `true`. Redis has no such gap, because `NX` is atomic against a concurrent `SET`.
- In-memory-only caches exclude in-process only. With the `InMemory` provider there is no shared store to arbitrate, so the local tier does, by taking the key's run. A conditional add does this whatever `Lock.LocalSingleFlightEnabled` says, because here it is the guarantee and not a single-flight optimization. A caller that still finds a generator holding the key after `Lock.LocalSingleFlightTimeout` is told it lost. Two processes still both win. `InMemoryRedis` and `Redis` are correct across nodes.
- Both tiers contribute, in one sequence. The local tier is probed while the key's run is held, then the distributed tier decides, then the local tier is populated on a win. The probe bounds exclusion at one winner per process, and it is the only thing doing so when the distributed tier retains nothing. It reports a local hit as a loss without asking the distributed tier. That fails closed, but it costs a win the distributed tier would have granted if the local copy outlived the shared one. When the distributed tier is disconnected, the call returns `false` and does not grant a local claim that every node would also be granted. `SetAsync` differs here: it degrades to a local-only write.
- There is no multi-key overload. Redis has no atomic multi-key `NX`, and choosing all-or-nothing or per-key semantics on your behalf would be a guess. Claim keys one at a time, or take a single claim on a key that stands for the whole batch.

## See also

- [`ICache`](../reference/interfaces.md#icache)
- [`IDistributedLock`](../reference/interfaces.md#idistributedlock)
- [Concepts: locking](../concepts.md)
