# Interfaces reference

The library's public interface surface. Each entry shows the namespace, the members and when to use the interface.

> Most applications use [`ICache<T>`](#icachet) and [`IHashCache<T>`](#ihashcachet). They give compile-time safety, one key strategy per cache and `CachePolicy` resolution by `typeof(T).FullName`. The other interfaces are lower level: the dynamic-type surfaces ([`ICache`](#icache), [`IHashCache`](#ihashcache), [`ISetCache`](#isetcache)), the factories, the strategy and lock seams, telemetry and the DI builder. They are different shapes for different problems, not stronger versions of the typed ones.

## How to read the member tables

- `key` is a `CacheKey`. A string converts to it implicitly. Every single-key member also has a sealed interpolated-key overload, except the conditional refresh `GetOrAddAsync` overloads (see [Interpolated keys](#interpolated-keys)).
- `expiration` is a `TimeSpan` or a `DateTimeOffset`, always non-nullable. A row that shows `[, expiration]` stands for the overload without it and the two overloads with it. See [Expiration](#expiration).
- `ct` is an optional `CancellationToken`. Every async member of the cache interfaces in these tables takes one and returns a `ValueTask`. `IDistributedLock` requires the token on its acquisition methods.
- On the dynamic-type interfaces every member is generic in `T`, and `policy` is a required `CachePolicy?` parameter on each policy-bearing member. `CacheExtensions` and `HashCacheExtensions` supply the overloads without `policy` and forward `policy: null`.
- Blocking forwarders live on `CacheSyncExtensions`, `HashCacheSyncExtensions` and `SetCacheSyncExtensions`. Each blocks on the async member, so use them only where blocking a thread is acceptable.

## Cache surface

### `ICache<T>`

Namespace: `UiPath.Caching`

`ICache<T>` is the typed surface for single-value key/value caching. `T` is fixed for the lifetime of the instance, which lets the library resolve `CachePolicy` by `typeof(T).FullName` and apply one key strategy.

| Member | Shape | Purpose |
| --- | --- | --- |
| `Name` | property | Name of the provider behind the cache. |
| `GetAsync` | `(key)`, `(key[])` | One value, or an array of key/value pairs. |
| `ContainsAsync` | `(key)` | Whether the key holds a value. |
| `TimeToLiveAsync`, `ExpireTimeAsync` | `(key)` | Remaining lifetime, or the expiry instant. `null` for a key with no TTL. |
| `GetOrAddAsync` | `(key, generator[, expiration])` | Return the cached value, or run the generator on a miss and store its result. |
| `GetOrAddAsync<TState>` | `(key, state, generator[, expiration])` | The same with a caller state handed to the generator, so a static lambda needs no closure. |
| `GetOrAddAsync<TState>` (batch) | `(entries, generator[, expiration])` | Pairs each key with a `TState`. The generator receives only the states that missed and returns pairs keyed by state. |
| `GetOrAddAsync<TState, TArg>` (batch) | `(entries, argument, generator[, expiration])` | The batch form with one argument for the whole call, handed to the generator before the missing states. |
| `GetOrAddAsync` (conditional refresh) | `(key, generator)`, `(key, state, generator)` | The generator receives a `GeneratorContext<T>` and returns a `GeneratorResult<T>` (`Modified` or `NotModified`). Sealed. |
| `GetOrAddWithExpirationAsync` | `(key, generator)`, `(key, state, generator)` | The generator returns a `GeneratedValue<T>` that carries its own expiration. |
| `GetOrAddResultAsync` | `(key, [state,] generator[, expiration])` | Returns `CacheResult<T>(Value, Expiration, WasGenerated)`. `WasGenerated` is true only when this call's generator ran. Sealed. |
| `SetAsync` | `(key, value[, expiration])`, `(keyValues[, expiration])` | Write one value or an array of pairs. A `null` value removes the key unless `CacheNullValues` is on. |
| `SetManyAsync` | `(keyValues[, expiration])` | Write an enumerable of pairs and announce each write that landed. Returns the keys that failed, empty on success. Sealed. |
| `RemoveAsync` | `(key)`, `(key[])` | Remove one key or an array of keys. |
| `RemoveManyAsync` | `(keys)` | Remove an enumerable of keys and announce each removal. Returns the keys that failed. Sealed. |
| `TryAddAsync` | `(key, value[, expiration])` | Create the key only if it is absent. See [`TryAddAsync`](#tryaddasync). |
| `TryFillAsync` | `(key, value, expiration)` | Write without announcing. Returns `FillResult<T>`. |
| `SetIfChangedAsync` | `(key, value, comparer, expiration)` | Write only when the value differs from the stored one, without announcing an equal write. Returns `ChangeResult<T>`. |
| `RefreshAsync` | `(key[, expiration])` | Extend the lifetime of an existing key; `InMemory` moves this node's entry in place; it answers `false` when the key has no entry, the event was not published, the entry was replaced or removed meanwhile, the new lifetime, after the local cap, is not in the future, or with a custom `ICacheEntryFactory` or `IMemoryCacheFactory`. |

Notes:

- The `GetOrAddAsync<TState>` batch overloads are abstract on `ICache<T>` and `ICache`. A hand-written implementation, typically a test fake, must provide all of them. The generator runs at most once per call for the batch of states that missed. With rehydration it can also run on a background task. Results come back one per distinct requested state, in first-occurrence order. Two states that share a key ask the generator once, and the value is reported under both.
- There is no key-only batch overload on the async surface. A caller whose keys are their own identity pairs each key with itself (`TState = CacheKey`). The blocking `CacheSyncExtensions.GetOrAdd` accepts `CacheKey[]` directly and does that pairing.
- `OwnerArgumentExtensions` adds `GetOrAddAsync`, `GetOrAddWithExpirationAsync` and `GetOrAddResultAsync` overloads that pass the generator an owner and one argument. `cache.GetOrAddAsync($"user:{id}", this, id, static (self, id, ct) => self.LoadAsync(id, ct), ct)` needs no closure and no tuple.
- `TryFillAsync` writes without announcing. `SetIfChangedAsync` announces nothing when the value is unchanged and announces a replacement as a write does. See [Quiet fills](../how-to/quiet-fills.md).
- [Choosing a GetOrAdd overload](../how-to/choosing-a-get-or-add-overload.md) says which `GetOrAddAsync` shape to use and what each costs.

Use `ICache<T>` when:

- You cache a single value type (for example `UserProfile`) and want compile-time safety.
- You want `CachePolicy` picked up from configuration by `typeof(T).FullName`.
- You write application-layer code and want the simplest API.

Do not use it when:

- The value type or key structure varies per call. Use [`ICache`](#icache).
- You need hash-structured values. Use [`IHashCache<T>`](#ihashcachet).
- You need to enumerate providers or add one at runtime. Use [`ICacheFactory`](#icachefactory).

See also: [`ICacheFactory`](#icachefactory), [`ICache`](#icache), [`IHashCache<T>`](#ihashcachet), [Quickstart](../quickstart.md), [Concepts](../concepts.md)

### `ICache<TKey, TValue>`

Namespace: `UiPath.Caching`

`ICache<TKey, TValue>` is a typed view over `ICache<T>` whose keys are values of your own type, formatted by a `CacheDefinition<TKey, TValue>`. The `ICacheFactory` extension method `CreateCacheFrom(definition)` creates it; `AddCaching` does not register it. Its members follow those of [`ICache<T>`](#icachet), except that `TryGetAsync` replaces `GetAsync` and returns `CacheValue<TValue>`, and that some overloads are left out. See [Typed keys](../concepts.md#typed-keys) for the key format, what a miss returns, the batch order and the limits.

### `ICache`

Namespace: `UiPath.Caching`. Implements `IDisposable`.

`ICache` is the dynamic-type surface. The value type is a generic argument on each call, and a `CachePolicy` can be supplied per call instead of being resolved by `typeof(T).FullName`. Instances returned by `ICacheFactory.CreateCache(...)` are owned by the provider and the DI container, so callers must not dispose them per use.

| Member | Shape | Purpose |
| --- | --- | --- |
| `Name` | property | Name of the provider behind the cache. |
| `GetAsync<T>` | `(key, policy)`, `(key[], policy)` | One value, or an array of key/value pairs. |
| `GetCacheEntryAsync<T>` | `(key, policy)` | The value with its `ICacheEntry<T?>`: `Found`, `IsStale`, `Expiration` and `Metadata`. |
| `GetCacheEntriesAsync<T>` | `(key[], policy)` | The same for an array of keys. |
| `ContainsAsync<T>`, `TimeToLiveAsync<T>`, `ExpireTimeAsync<T>` | `(key)` | As on `ICache<T>`. |
| `GetOrAddAsync<T>` | `(key, generator[, expiration], policy)` | Cache-aside with a closure generator. |
| `GetOrAddAsync<T, TState>` | `(key, state, generator[, expiration], policy)` | The same with a caller state. |
| `GetOrAddAsync<T, TState>` (batch) | `(entries, generator[, expiration], policy)` | The batch form keyed by state. |
| `GetOrAddAsync<T, TState, TArg>` (batch) | `(entries, argument, generator[, expiration], policy)` | The batch form with one argument for the whole call. |
| `GetOrAddAsync<T>`, `GetOrAddAsync<T, TState>` (conditional refresh) | `(key, generator, policy)`, `(key, state, generator, policy)` | The generator receives a `GeneratorContext<T>`. `policy` is required and non-null. Sealed. |
| `GetOrAddWithExpirationAsync<T>`, `GetOrAddWithExpirationAsync<T, TState>` | `(key, [state,] generator, policy)` | The generator returns a `GeneratedValue<T>` with its own expiration. |
| `GetOrAddResultAsync<T>`, `GetOrAddResultAsync<T, TState>` | `(key, [state,] generator[, expiration], policy)` | Returns `CacheResult<T>`. Sealed. |
| `SetAsync<T>` | `(key, value[, expiration], policy)`, `(keyValues[, expiration], policy)` | Write one value or an array of pairs. |
| `SetManyAsync<T>` | `(keyValues[, expiration], policy)` | Write an enumerable of pairs. Returns the keys that failed. Sealed. |
| `RemoveAsync<T>` | `(key)`, `(key[])` | Remove one key or an array of keys. |
| `RemoveManyAsync<T>` | `(keys)` | Remove an enumerable of keys. Returns the keys that failed. Sealed. |
| `TryAddAsync<T>` | `(key, value[, expiration], policy)` | Create the key only if it is absent. |
| `TryFillAsync<T>` | `(key, value, expiration, policy)` | Write without announcing. |
| `SetIfChangedAsync<T>` | `(key, value, comparer, expiration, policy)` | Write only when the value differs. |
| `RefreshAsync<T>` | `(key[, expiration], policy)` | Extend the lifetime of an existing key; `InMemory` moves this node's entry in place; it answers `false` when the key has no entry, the event was not published, the entry was replaced or removed meanwhile, the new lifetime, after the local cap, is not in the future, or with a custom `ICacheEntryFactory` or `IMemoryCacheFactory`. |

`GetCacheEntryAsync` returns entry metadata for callers that need more than the value. `ICacheEntry.Found` is `false` for a missing key, and a single-key `GetCacheEntryAsync` that serves an expired fail-safe value returns `Found == true` and `IsStale == true`.

Use `ICache` when:

- The value type or key varies per call, for example in a generic caching middleware.
- You need to pass a `CachePolicy` built at call time instead of one looked up from configuration.
- You need `GetCacheEntryAsync` to inspect the expiration and metadata next to the value.

Do not use it when:

- You write application code with a fixed value type. Use [`ICache<T>`](#icachet).
- You need hash-structured values. Use [`IHashCache`](#ihashcache).

See also: [`ICache<T>`](#icachet), [`IHashCache`](#ihashcache), [`ICacheFactory`](#icachefactory), [Concepts](../concepts.md)

#### Conditional refresh

The conditional refresh `GetOrAddAsync` overloads are sealed on both `ICache<T>` and `ICache` and carry `[OverloadResolutionPriority(-1)]`. The generator receives `HasPreviousValue`, `PreviousValue`, `ETag` and `LastModified` on `GeneratorContext<T>`. It returns a `GeneratorResult<T>` through `Modified` or `NotModified`. `GetCacheEntryAsync` exposes the validators through `Metadata` when at least one is present. See [Conditional refresh](../how-to/choosing-a-get-or-add-overload.md#conditional-refresh-with-getoraddasync) for the call pattern, policy recipes and limits.

A custom cache can implement the public `IConditionalRefreshCache` or `IConditionalRefreshCache<T>` capability. Implement it explicitly, as `Cache<T>` does. A public `GetOrAddAsync` that implements it implicitly competes with the class's own members, and on C# 12 and 13 a `delegate { ... }` call can bind to it or fail with CS0121. The same page lists the duties of an implementation, including the `GeneratorResult<T>.ValidateContext` call outside any fail-safe catch.

#### Interpolated keys

Every single-key member of the four typed and dynamic interfaces, except the conditional refresh `GetOrAddAsync` overloads, also takes an interpolated key: `cache.GetAsync<T>($"{tenantId}:{userId}", policy, ct)`. Values format in the invariant culture, so a `DateTime` or `decimal` hole gives the same key on every node. A `string` key for the same entry must use `FormattableString.Invariant`.

- A cache that implements `ISpanKeyCache`, `ISpanKeyCache<T>`, `ISpanKeyHashCache` or `ISpanKeyHashCache<T>` serves the key by its text. The library's caches do. With a key strategy that composes by span, as both built-in strategies do, a local hit allocates nothing for keys up to 256 characters. In every other case the key is built and the ordinary path runs, so the answer is the same.
- Any other cache, a Moq or NSubstitute proxy included, receives the `CacheKey` member, so a mock answers from the setup it already has.
- A string or `default` key binds to the `CacheKey` member. A constant interpolated string (`$"fixed"`) is an interpolated key under C# 13 and ambiguous (CS0121) under C# 12 or older, where a plain string is the fix.
- An expression tree, such as a Moq `Setup` lambda, cannot hold an interpolated key (CS8952). Pass a string there, for example `FormattableString.Invariant($"user:{id}")`, or `It.IsAny<CacheKey>()`.
- Type the variable as the interface. `$"..."` on a variable typed as a concrete class (`Cache<T>`, `HashCache<T>`, `MultilayerCache`) goes through `string` and allocates.
- A write builds the string the entry is stored under, so it saves the caller's own key string, not the allocation. `GetOrAddAsync` builds the key only on a miss or under a policy that rehydrates.

[Choosing a GetOrAdd overload](../how-to/choosing-a-get-or-add-overload.md#keys) covers key shapes, and [What runs, and what a test sees](../how-to/choosing-a-get-or-add-overload.md#what-runs-and-what-a-test-sees) covers mocks and proxies. An implementation outside the library opts into the allocation-free path by implementing the capability interface and its `Span<char>` members.

#### `TryAddAsync`

`TryAddAsync` is the conditional-add member. It writes only when the key does not exist and returns `true` only to the caller that created it. On a Redis-backed cache it is `SET key value EX … NX`, one atomic round trip, so exactly one caller across all nodes wins a key. Use it for at-most-once work keyed by something: a dedup marker, an idempotency key or a "who runs this job" election.

- `false` is deliberately ambiguous. It means "you did not create this key": the key existed, or the write could not be completed (store disconnected, the write threw, or the value was a `null` that the cache cannot represent). That is fail-closed by design, so a caller that treats `true` as "I own this key" is never wrongly told it won. A serialization or command failure also returns `false` while [`IConnectionState.IsConnected`](#iconnectionstate) still reports healthy, and [`IDistributedLock.TryAcquireAsync`](#idistributedlock) conflates "unavailable" with "held" in the same way. Design the `false` branch so that not proceeding is safe.
- It never deletes. Where `SetAsync` removes the key for a `null` while `CacheNullValues` is off, `TryAddAsync` returns `false` and leaves the key alone. With `CacheNullValues` on, a `null` claims the key through the cached-null sentinel.
- It is a cache primitive, not a lock. The entry expires on its own TTL, there is no ownership token, and a later `SetAsync` or `RemoveAsync` ignores the claim. For mutual exclusion with a lease you can release early, use [`IDistributedLock`](#idistributedlock).
- An expiration that is not in the future raises `ArgumentOutOfRangeException` instead of returning `false`, because `false` would look like "somebody else holds the key". See [Expiration](#expiration).
- There is no multi-key overload. Redis has no atomic multi-key `NX`.
- The member is required on `ICache` and `ICache<T>`, not a default interface method. A probe followed by a write is not atomic, so each implementation states what its own store can do.

Every provider runs the same sequence: take the key's run, probe the local tier, ask the distributed tier, then populate the local tier on a win. The provider decides how far the exclusion reaches:

| Provider | Who decides | Scope of exclusion |
| --- | --- | --- |
| `Redis` | Redis (`SET … NX`). | Cross-node. |
| `InMemoryRedis` | The distributed tier, after a local probe that reports a hit as a loss. The local tier is populated only after a win, best effort, plus an invalidation broadcast. | Cross-node. |
| `InMemoryRedis`, distributed tier disconnected | Nobody. It returns `false`. | None. It fails closed instead of granting a claim every node would also get. |
| `InMemory` | The local probe, because the `NullCache` behind it tells every caller it added the key. Callers are serialized by the key's run whatever `Lock.LocalSingleFlightEnabled` says. A caller that still finds a generator holding the key after `Lock.LocalSingleFlightTimeout` is told it lost. | In-process, and only against other conditional adds. `SetAsync` takes nothing, so a set between the probe and the write is overwritten by the claim. |
| `NullCache` | Nobody. It returns `true` for every caller. | None. |
| Any other provider whose distributed tier resolved to `NullCache` | That tier, so `true` for every caller. Only `InMemory` arbitrates locally. | None. |

The distributed tier is asked through `ICache`, never classified by type or provider name, so a provider you register yourself takes part on the same terms. Three consequences follow:

- A local hit is reported as a loss without asking the distributed tier. That is fail-closed and saves a round trip, but a local copy that outlived the shared one costs a win the distributed tier would have granted.
- A distributed tier that arbitrates in-process only is trusted as though it arbitrated for every sharer.
- A local write the local tier declines does not deny the win. A size-limited `IMemoryCache` drops an entry it cannot fit without throwing. On `InMemory`, a `SizeLimit` too small for the value therefore means every caller wins.

`NullCache.TryAddAsync` returns `true`, as its `SetAsync` does. The null store accepts every write and keeps none, so it provides no exclusion. `ICacheFactory.CreateCache` returns `NullCache` when the requested provider is absent or disabled and the default provider is absent or disabled too. A mistyped or switched-off provider then turns at-most-once into at-least-once. With `DisabledProviderFallback` set, a switched-off provider gives that provider instead. `InMemory` arbitrates in one process only. Assert the provider you expect at startup whenever the `true` branch runs a side effect that must not repeat:

```csharp
if (cacheFactory.CreateCache(KnownCacheProviderNames.Redis).Name != KnownCacheProviderNames.Redis)
{
    throw new InvalidOperationException("Webhook dedup needs the Redis provider registered and Enabled.");
}
```

Retries are safe for this write, so the `NX` command stays on the shared `Write` pipeline. That pipeline retries on exceptions only, never on a `false` reply, and the built-in one not after a client timeout. In the one ambiguous case the retry changes nothing: if attempt 1 creates the key and its reply is lost, the retry is refused by that key and reports `false`, as the un-retried exception would have. Where the first attempt never reached Redis, the retry recovers the correct `true`.

### `ICacheEntry`

`ICacheEntry` exposes `Found`, `IsStale`, `Expiration` (a non-nullable `DateTimeOffset`) and `Metadata`. `ICacheEntry<T>` adds `Value`.

`ICacheEntry.IsStale` defaults to `false`, including for custom entries that use the default implementation. A single-key `GetCacheEntryAsync` that serves an expired fail-safe value returns `Found == true` and `IsStale == true`, with the expired deadline in `Expiration` and the original `Value` and `Metadata`. See [Stale values on plain reads](../how-to/resilience.md#stale-values-on-plain-reads).

### `IMigrationCache`

```csharp
public interface IMigrationCache
{
    ValueTask<SnapshotRead<T>> ReadSnapshotAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default);
    ValueTask<StoreOutcome> WriteAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default);
    ValueTask<AddOutcome> TryCreateAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default);
    ValueTask<StoreOutcome> DeleteAsync<T>(CacheKey cacheKey, CancellationToken token = default);
}

public enum SnapshotOutcome { Failed = 0, Absent, Found, Unreadable }
public readonly record struct SnapshotRead<T>(SnapshotOutcome Outcome, ICacheEntry<T?>? Entry);

public enum StoreOutcome { Failed = 0, NotSent, Committed, Unknown }
public enum AddOutcome { Failed = 0, NotSent, Added, Exists, Unknown }
```

`IMigrationCache` is for code that moves cache data between stores. Every member reports what happened instead of throwing or answering a miss. `Failed` is the default, so an unconfigured mock never reads as a success.

| Member | Purpose |
| --- | --- |
| `ReadSnapshotAsync` | Reads the value and its remaining lifetime from the primary as one snapshot, bypassing the local tier. `Entry` is set only for `Found`. `Unreadable` means the key holds a value this cache cannot read, and it is left in place. `Failed` means the store could not answer. Cancellation throws. A local-only cache returns its local entry as `Found`, or `Absent`. |
| `WriteAsync` | Announces exactly as `SetAsync` does and reports the outcome. |
| `TryCreateAsync` | Writes the value and its expiry in one command only when the key holds nothing, and announces as `TryAddAsync` does when it adds. `Added`, `Exists` (the existing value is left as it was), `NotSent`, `Unknown` or `Failed`. |
| `DeleteAsync` | Announces exactly as `RemoveAsync` does and reports the outcome. |

The write outcomes mean:

- `NotSent`: nothing left the process (cancelled before the send, not connected, or the key or value failed first).
- `Committed` (or `Added`): the store acknowledged.
- `Unknown`: the command was sent, but a timeout or a lost connection left the result unknown.
- `Failed`: anything else.

Only `NotSent` means the write did not happen. `Unknown` and `Failed` may both have landed, so a caller that must not replay a write treats them alike. The layered cache awaits the store write even under `BackgroundDistributedWrite` and reports the inner tier's outcome. An inner tier that does not implement `IMigrationCache` is written through `SetAsync` and `RemoveAsync`: a `true` answer is `Committed`, anything else is `Unknown`, because a `false` may follow a committed write.

The library's Redis, layered and null caches implement it. The null cache answers `Absent`, `Committed` and `Added`. `Cache<T>` does not implement it. `cache.AsMigrationCache()` returns it from an `ICache` or throws `NotSupportedException` naming the type, so a custom cache or decorator opts in by implementing the interface.

### Expiration

`expiration` is non-nullable everywhere it appears on a write: `TimeSpan` or `DateTimeOffset`, never `TimeSpan?` or `DateTimeOffset?`. A caller with nothing to say about lifetime calls the overload that has no `expiration` parameter.

```csharp
// I want this lifetime.
await cache.SetAsync(key, order, TimeSpan.FromMinutes(5), policy, token);

// I have no opinion: resolve it from the policy, then the provider default.
await cache.SetAsync(key, order, policy, token);
```

| What the caller does | Lifetime used |
| --- | --- |
| Passes `expiration` | Exactly that value, no jitter. |
| Omits `expiration` | `CachePolicy.DistributedExpiration`, jittered by `CachePolicy.JitterMaxDuration`. |
| Omits it, and the policy has no TTL | The provider's `DefaultExpiration`, jittered. |
| Omits it, and nothing is configured | `CachePolicy.DefaultDistributedExpiration`, which is 1 hour, jittered. |
| Omits it, and a lifetime is configured as `TimeSpan.MaxValue` | Unbounded. It is stored as `DateTimeOffset.MaxValue`, which the providers read as "no TTL". |

Omission never means "keep this forever". The floor under every level of the chain is a bounded hour, so a provider whose `DefaultExpiration` is unset, or bound to `null` from configuration, writes an entry that expires. Unbounded lifetime has to be asked for by configuring `TimeSpan.MaxValue`. The one exception is the `IDistributedCache` adapter, whose `AllowUnboundedEntries` honors that contract's "until removed".

A duration that is not strictly positive, or a deadline at or before the cache's current time, raises `ArgumentOutOfRangeException` with `ParamName` `"expiration"`, and nothing is written. `TimeSpan.MaxValue` and `DateTimeOffset.MaxValue` stay valid. `CacheExpiration` holds the guard if you need it in your own implementation. The no-op caches (`NullCache`, `NullHashCache`, `NullSetCache`) read no expiration and enforce nothing.

Nullability stays where it means "inherit": `CachePolicy.LocalExpiration` and `DistributedExpiration`, the providers' `DefaultExpiration` and the lifetime fields on `HashCacheEntryOptions`. Reads are nullable too. `TimeToLiveAsync` and `ExpireTimeAsync` return `null` for a key with no TTL, and `ICacheEntry.Expiration` reports the same key as `DateTimeOffset.MaxValue`. A read never fills in a default, because `DefaultExpiration` is a write-side rule.

`policy` is a required parameter on every policy-bearing interface member, with no `= null` default. Call sites that do not want a per-call policy use the `CacheExtensions` overloads, which omit `policy` (and, where the interface pairs the two, `expiration`) and forward with `policy: null`:

```csharp
// Interface: policy is explicit.
await cache.GetAsync<Order>(key, policy, token);

// CacheExtensions: the same call without a policy.
await cache.GetAsync<Order>(key, token);
await cache.SetAsync(key, order, TimeSpan.FromMinutes(5), token);
```

The interface stays strict so that an implementation cannot disagree about what "no policy" means, and so each call has exactly one spelling. The extensions are pure forwarders with no behavior of their own.

### `IHashCache<T>`

Namespace: `UiPath.Caching`

`IHashCache<T>` is the typed hash surface. Each key maps to a dictionary of named fields, backed by a Redis hash or an in-memory equivalent. `HashCacheEntryOptions` controls expiration, metadata and write scope per write. `HashCacheSetOption.HashReplace` merges the given fields into the existing hash, and `KeyReplace` drops the key first so the written fields are the whole hash. This is write scope, not a precondition. The hash surface has no conditional-add member, and `TryAddAsync` exists only on [`ICache`](#icache) and [`ICache<T>`](#icachet).

| Member | Shape | Purpose |
| --- | --- | --- |
| `Name` | property | Name of the provider behind the cache. |
| `GetItemAsync` | `(key, field)` | One field. |
| `GetAsync` | `(key)`, `(key, fields[])` | All fields, or a subset, as an `IDictionary<string, T?>`. |
| `GetCacheEntryAsync` | `(key)` | The fields with their `ICacheEntry`: expiration and metadata from one read. |
| `TryGetAsync` | `(key)` | The same read as a `SnapshotRead`: the entry when the hash was found, otherwise whether it is absent, unreadable or the read failed. Sealed. |
| `GetOrAddAsync` | `(key, generator[, expiration])` | Cache-aside for a whole hash. The generator returns the dictionary. |
| `GetOrAddAsync<TState>` | `(key, state, generator[, expiration])` | The same with a caller state. |
| `SetAsync` | `(key, values[, expiration])`, `(key, values, options)` | Write fields. `options` is a `HashCacheEntryOptions` with expiration, `Metadata` and `SetOption`. |
| `SetManyAsync` | `(keyValues[, options])` | Write an enumerable of hashes. Returns the keys that failed. Sealed. |
| `RefreshAsync` | `(key[, expiration])`, `(key, options)` | Update the TTL, and with `options` the metadata, without touching the fields; `InMemory` moves this node's entry in place but cannot change metadata; it answers `false` when the key has no entry, the event was not published, the entry was replaced or removed meanwhile, the new lifetime, after the local cap, is not in the future, or with a custom `ICacheEntryFactory` or `IMemoryCacheFactory`, and when `options` carry metadata. |
| `RemoveAsync` | `(key)` | Remove the whole hash. Returns `true` when it is gone, also when it was not there; `false` when the command or the event failed. |
| `RemoveFieldsAsync` | `(key, fields[])` | Remove only the listed fields. Returns `false` when a command or the event failed. Sealed. |
| `RemoveManyAsync` | `(keys)` | Remove an enumerable of hashes. Returns the keys that failed. Sealed. |
| `ContainsAsync`, `TimeToLiveAsync`, `ExpireTimeAsync` | `(key)` | Existence, remaining lifetime and expiry instant. |
| `GetMetadataAsync` | `(key)` | The side-channel string dictionary attached to the key, or `null`. |
| `SetMetadataAsync` | `(key, metadata)` | Replace the metadata without touching the fields or the TTL. |

Use `IHashCache<T>` when:

- The entity is naturally a keyed set of fields (per-tenant feature flags, a user-attribute bag) that you read or write whole or in part.
- You need to fetch a subset of fields to avoid deserializing the full object.
- You want compile-time type safety and automatic `CachePolicy` resolution.

Do not use it when:

- You cache a single serialized value per key. Use [`ICache<T>`](#icachet).
- The value type varies per call. Use [`IHashCache`](#ihashcache).
- You need per-field expiration beyond what `HashCacheEntryOptions` provides.

See also: [`IHashCache`](#ihashcache), [`ICache<T>`](#icachet), [`ICacheFactory`](#icachefactory), [How-to: hash cache](../how-to/hash-cache.md)

### `IHashCache`

Namespace: `UiPath.Caching`. Implements `IDisposable`.

`IHashCache` is the dynamic-type hash surface. Like [`ICache`](#icache), it takes the value type per call and a `CachePolicy` at call time. Instances returned by `ICacheFactory.CreateHashCache(...)` are owned by the provider and the DI container, so callers must not dispose them per use.

It has the same members as `IHashCache<T>`, each generic in `T` with a required `policy` parameter on the policy-bearing ones (`GetItemAsync`, `GetAsync`, `GetCacheEntryAsync`, `GetOrAddAsync`, `SetAsync`, `SetManyAsync`, `RefreshAsync`). The differences:

| Member | Shape | Purpose |
| --- | --- | --- |
| `GetOrAddAsync<T>`, `GetOrAddAsync<T, TState>` | `(key, [state,] generator, DateTimeOffset expiration, setOption, policy)` | An extra overload that takes a `HashCacheSetOption?`. It chooses `HashReplace` (merge) or `KeyReplace` (replace the key) for the write on a miss. |
| `SetManyAsync<T>` | `(keyValues, options, policy)` | Only the form with `HashCacheEntryOptions`. |

`HashCacheExtensions` supplies the no-policy overloads. `IHashCache` and `IHashCache<T>` also have owner-and-argument `GetOrAddAsync` extensions for a generator that returns the whole `IDictionary<string, T?>`.

Use `IHashCache` when:

- You build infrastructure code (middleware, generic adapters) where the hash value type varies per call.
- You need to pass a `CachePolicy` built at call time.
- You need the miss-write mode (`HashCacheSetOption`) on `GetOrAddAsync`.

Do not use it when:

- You write application code with a fixed value type. Use [`IHashCache<T>`](#ihashcachet).
- You need single-value caching. Use [`ICache`](#icache) or [`ICache<T>`](#icachet).

See also: [`IHashCache<T>`](#ihashcachet), [`ICache`](#icache), [`ICacheFactory`](#icachefactory), [How-to: hash cache](../how-to/hash-cache.md)

#### Multi-key calls on Redis

Multi-key methods on the Redis-backed caches send one command per Redis Cluster slot, all in flight together. Keys that share a hash tag stay one command, and a server that is not a cluster always takes one command.

- The multi-key `SetAsync` is atomic per slot only. When one slot's transaction does not commit it returns `false`, and the other slots may already be written.
- A read whose slot fails answers that slot's keys as misses and keeps the rest.
- `RemoveAsync(CacheKey[])` returns `false` when any slot fails.
- The slot is read from the key as sent, including the prefix the connector adds with `WithKeyPrefix`. Keep `RedisCacheOptions.KeyPrefix` mirrored to that prefix. A wrong value can send one slot's batch as several commands, or several slots' keys as one, which Redis refuses and the cache answers as misses or `false`.

## Set surface

### `ISetCache<T>`

Namespace: `UiPath.Caching`. Package: `UiPath.Caching.Queue`.

`ISetCache<T>` is the typed set surface. One key holds an unordered collection of unique members, backed by a Redis set. It is the third data shape next to [`ICache<T>`](#icachet) and [`IHashCache<T>`](#ihashcachet), and it ships in its own opt-in package.

| Member | Shape | Purpose |
| --- | --- | --- |
| `Name` | property | Name of the provider behind the cache. |
| `AddAsync` | `(key, item)`, `(key, items[, expiration])` | Add one member (returns `bool`) or several (returns the number added). `SADD`. |
| `PopAsync` | `(key)`, `(key, count)` | Remove and return a random member, or `count` of them. `SPOP`. |
| `MembersAsync` | `(key)` | All members. `SMEMBERS`. |
| `ContainsItemAsync` | `(key, item)` | Whether a member is in the set. `SISMEMBER`. |
| `CountAsync` | `(key)` | Number of members. `SCARD`. |
| `RemoveItemAsync` | `(key, item)` | Remove one member. `SREM`. |
| `RemoveItemsAsync` | `(key, items)` | Remove several members. Returns the number removed. |
| `RemoveAsync` | `(key)` | Delete the whole set. Returns `true` when it is gone, also when it was not there; `false` when the command failed. While Redis is away, a layered set cache with `ConnectionMonitorEnabled` and `UseLocalOnlyWhenDisconnected` removes only its local set, and answers `true` when it held one. |
| `ContainsAsync` | `(key)` | Whether the key exists. |

Despite the `Caching.Queue` package name, a set is not a queue. Members have no insertion order, and `PopAsync` removes a random member. Code that needs FIFO or LIFO ordering must not use this surface.

Uniqueness is decided on the serialized form of a member, so `T` must serialize deterministically. Two equal values that serialize to different bytes are both stored, and the memory and Redis tiers then disagree about membership. See [how-to/extending.md](../how-to/extending.md) on serializers.

`SetCache<T>` resolves its `CachePolicy` by `typeof(T).FullName` and applies an `ICacheKeyStrategy` to every key. Only `CachePolicy.DistributedExpiration` participates. Redis sets carry no per-member TTL, so expiration applies to the whole key, and every add that carries at least one member re-applies it. Adding one member resets the lifetime of the entire set. An add with an empty collection returns before the write and refreshes nothing. The `expiration` parameters are non-nullable: a duration that is not strictly positive, or a deadline already past, raises `ArgumentOutOfRangeException`.

DI registers `ISetCache<T>` as transient over the default provider (`CacheOptions.DefaultCache`). To reach a specific backing, use [`IQueueCacheFactory`](#iqueuecachefactory).

Use `ISetCache<T>` when:

- You need set semantics: de-duplication, membership tests, or "claim one of these" distribution where order does not matter.
- You want compile-time type safety and automatic `CachePolicy` resolution for the member type.

Do not use it when:

- You need ordering, or delivery with acknowledgement and redelivery. This is a cache primitive, not a message queue. Use broadcast topics or a real queue.
- One key maps to one value ([`ICache<T>`](#icachet)) or to named fields ([`IHashCache<T>`](#ihashcachet)).
- The member type varies per call. Use [`ISetCache`](#isetcache).

See also: [`ISetCache`](#isetcache), [`IQueueCacheFactory`](#iqueuecachefactory), [Concepts: set caches](../concepts.md#set-caches), [Settings: queue caches](settings.md#queue-caches-uipathcachingqueue)

### `ISetCache`

Namespace: `UiPath.Caching`. Package: `UiPath.Caching.Queue`. Implements `IDisposable`.

`ISetCache` is the dynamic-member-type counterpart of [`ISetCache<T>`](#isetcachet). It has the same members, each generic in `T`, with a `CachePolicy? policy` parameter on `AddAsync`, `PopAsync` and `MembersAsync`. `null` means no policy, so the provider's configured defaults apply. `SetCacheExtensions` supplies the overloads without `policy`. DI registers it as a singleton over the default provider, and the typed wrapper is a thin adapter over it.

The no-op implementation is `NullSetCache`: reads report empty and writes report nothing written. You get it when caching is disabled, and when neither the requested provider nor `CacheOptions.DefaultCache` resolves to an enabled one. Asking for a disabled backing by name falls back to the default provider, not to a no-op. It still throws `NotCacheableException` on every member for a member type the library refuses to cache, and validates nothing else. Expirations in particular pass unchecked.

Use `ISetCache` when:

- Framework-level glue stores members whose type is not known until call time.
- You implement or decorate a set-cache provider.

Do not use it when the member type is fixed. [`ISetCache<T>`](#isetcachet) gives you policy resolution and a key strategy.

See also: [`ISetCache<T>`](#isetcachet), [`IQueueCacheFactory`](#iqueuecachefactory), [Concepts: set caches](../concepts.md#set-caches)

## Factory surface

### `ICacheFactory`

Namespace: `UiPath.Caching`. Implements `IDisposable`.

| Member | Shape | Purpose |
| --- | --- | --- |
| `ProviderNames` | property | Names of the registered, enabled providers. A provider that is an alias delegating to a transport flavor is left out, so an omitted alias is not unavailable. |
| `CreateCache` | `([providerName])` | Returns the untyped `ICache`. |
| `CreateHashCache` | `([providerName])` | Returns the untyped `IHashCache`. |
| `AddProvider` | `(provider)` | Registers an `ICacheProvider` at runtime, for example in test fixtures or multi-tenant setups. |

The typed `ICache<T>` and `IHashCache<T>` come from the `ICacheFactory` extension methods `CreateCache<T>(providerName, keyStrategy, policy)` and `CreateHashCache<T>(providerName, keyStrategy)`, or by injection, since `AddCaching` registers them. When `providerName` is omitted, the factory uses the default provider. On the library's factory, a named provider that is unknown, disabled or not registered gives the default provider. With `CacheOptions.DisabledProviderFallback` set, a known provider that is disabled or not registered gives the fallback instead, and an unknown name throws. When the default provider is off too, the factory returns `NullCache` or `NullHashCache`.

`ICacheFactory` has no default members, so a Moq or NSubstitute proxy of it works on any Castle.Core. The policy factory that the default `Cache<T>` and `HashCache<T>` fall back to is on [`IPolicyDefaults`](#ipolicydefaults).

Use `ICacheFactory` when:

- You need a cache object at the start of a service or request scope, typically once in a constructor or `IHostedService.StartAsync`.
- You need to enumerate or switch between named providers at runtime.
- A test registers a custom in-memory provider through `AddProvider`.

Do not use it when:

- You already hold an `ICache<T>` or `IHashCache<T>` injected by DI.
- You need broadcast (pub/sub). Use [`ITopicFactory`](#itopicfactory).

See also: [`ITopicFactory`](#itopicfactory), [Quickstart](../quickstart.md), [Concepts](../concepts.md)

### `IPolicyDefaults`

Namespace: `UiPath.Caching`

| Member | Shape | Purpose |
| --- | --- | --- |
| `PolicyFactory` | property (`ICachePolicyFactory?`) | The default policy factory of an `ICacheFactory`. |

The `Cache<T>` and `HashCache<T>` constructors prefer the `ICachePolicyFactory` passed to them (DI injects the registered one through the optional `policyFactory` parameter). Otherwise they use the factory's `PolicyFactory` when the factory implements this interface, as `CacheFactory` does. With neither, `Policy` stays `null` and the underlying cache applies its factory's `Default` policy on every call.

The interface is separate from `ICacheFactory`, so a custom factory or a mock implements nothing for it. A decorator that wraps `CacheFactory` and should pass its policies on implements it too. A `PolicyFactory` property on a class that implements only `ICacheFactory` is never read.

See also: [`ICacheFactory`](#icachefactory), [`ICachePolicyFactory`](#icachepolicyfactory)

### `IQueueCacheFactory`

Namespace: `UiPath.Caching`. Package: `UiPath.Caching.Queue`. Implements `IDisposable`.

| Member | Shape | Purpose |
| --- | --- | --- |
| `ProviderNames` | property | Names of the registered, enabled queue-cache providers. |
| `CreateSetCache` | `([providerName])` | Returns the untyped [`ISetCache`](#isetcache). The `CreateSetCache<T>` extension wraps it as [`ISetCache<T>`](#isetcachet). |
| `AddProvider` | `(IQueueCacheProvider)` | Registers a provider. |

`IQueueCacheFactory` is the queue package's counterpart to [`ICacheFactory`](#icachefactory), over a separate provider registry, because set support is opt-in and the core factory knows nothing about it. A provider name that is omitted, unregistered, or registered but disabled falls back to `CacheOptions.DefaultCache`, and then to `NullSetCache` when that one is missing or disabled too. Read `ISetCache.Name` to see which provider you got.

One configuration makes resolution throw instead of falling back: `AddQueueInMemoryRedis()` followed by a disabled `AddQueueRedis()`, with `DefaultCache` at `InMemoryRedis`. The multilayer provider's request for `Redis` resolves to the default, which is itself, and its lazy initializer throws on re-entry. See [Concepts: set caches](../concepts.md#set-caches) for the reverse order, which fails differently.

Use `IQueueCacheFactory` when:

- You need a set cache from a specific backing rather than the default one.
- A test or multi-tenant setup registers providers at runtime through `AddProvider`.

Do not use it when:

- You already hold an injected `ISetCache<T>` on the default provider.
- You need the single-value or hash surfaces. They come from [`ICacheFactory`](#icachefactory).

See also: [`ICacheFactory`](#icachefactory), [`ISetCache<T>`](#isetcachet), [Settings: queue caches](settings.md#queue-caches-uipathcachingqueue)

### `ICachePolicyFactory`

Namespace: `UiPath.Caching`

| Member | Shape | Purpose |
| --- | --- | --- |
| `Resolve` | `(policyName)` | The pre-merged named policy (`Policies[name]` merged with `Default`), or `null` when the name is not configured. Caches treat `null` as "use this cache's effective default". |
| `Default` | property (`CachePolicy?`) | The configured `CacheOptions.DefaultCachePolicy`. `null` means no app-wide override, and each provider supplies its own defaults. Do not read it directly to compute TTLs. |
| `Keys` | property | The configured policy names, so validators and replacement factories can walk the set. The default implementation returns the `CacheOptions.Policies` keys. |

`Cache<T>` and `HashCache<T>` look up `typeof(T).FullName` (or an explicit override) at construction and bind the result for the lifetime of the wrapper.

Use `ICachePolicyFactory` when:

- You implement a custom `ICache<T>` wrapper outside the library's `Cache<T>` and need to resolve a policy by name.
- You write a custom `ICachePolicyFactory` that must take part in the factory-level validation (`CachePolicyFactoryValidator.Validate(factory, distributedLockPollInterval)` walks `Keys`, `Resolve` and `Default`).

Do not use it when:

- You are a regular cache consumer. `ICache<T>` already resolves its policy at construction, so do not call `Resolve` on every request.
- You need to change policies at runtime. The default implementation snapshots at startup. Replace the factory with `builder.UseCachePolicyFactory<T>()` for dynamic resolution (see [how-to/extending.md#swapping-the-default-factories](../how-to/extending.md#swapping-the-default-factories)).

See also: [`IPolicyDefaults.PolicyFactory`](#ipolicydefaults), [how-to/extending.md](../how-to/extending.md), [Concepts: policies](../concepts.md#policies)

### `ITopicFactory`

Namespace: `UiPath.Caching.Broadcast`

| Member | Shape | Purpose |
| --- | --- | --- |
| `ProviderNames` | property | Names of the registered, enabled topic providers. Empty when broadcast is disabled. |
| `Get` | `([providerName])` | Returns the [`ITopicProvider`](#itopicprovider) for the named provider, or the default provider when the name is omitted. |
| `AddProvider` | `(ITopicProvider)` | Registers a provider instance at runtime. |

`ITopicFactory` is the entry point for the broadcast (pub/sub) subsystem. From the provider you obtain individual topics. The broadcast subsystem is independent of the cache subsystem: a process can use topics without caches and the reverse.

Use `ITopicFactory` when:

- You publish or subscribe to cache-invalidation events or custom application events across nodes.
- You switch between topic providers (in-memory for tests, Redis Streams for production).
- You write infrastructure code that enumerates or plugs in topic providers.

Do not use it when:

- You only need key/value or hash caching with no pub/sub. Use [`ICacheFactory`](#icachefactory).
- You already hold an `ITopic<T>` or `ITopicProvider` injected by DI.

See also: [`ICacheFactory`](#icachefactory), [How-to: broadcast](../how-to/broadcast.md), [Concepts](../concepts.md)

### `ITopicProvider`

Namespace: `UiPath.Caching.Broadcast`. Implements `IDisposable`.

| Member | Shape | Purpose |
| --- | --- | --- |
| `Name` | property | Provider name. |
| `Enabled` | property | Whether the provider is switched on. |
| `Keys` | property (`ICollection<TopicKey>`) | The topic keys the provider knows. |
| `Create` | `(topicKey)` | Returns the `ITopic<ICacheEvent>` for the key. |
| `Remove` | `(topicKey)` | Removes the topic for the key from the provider. |

`ITopicProvider` is the transport behind a topic, for example Redis Streams, Redis Pub/Sub or in-memory. You normally reach it through [`ITopicFactory.Get`](#itopicfactory). Implement it to add a transport.

See also: [`ITopic<T>`](#itopict), [`ITopicFactory`](#itopicfactory), [How-to: broadcast](../how-to/broadcast.md)

### `ITopic<T>`

Namespace: `UiPath.Caching.Broadcast`. Implements `IDisposable`. `T` is an `IEvent`.

| Member | Shape | Purpose |
| --- | --- | --- |
| `TopicKey` | property | The key that identifies the topic. |
| `Subscribe` | `(IObserver<T>)` | Subscribes an observer. Dispose the returned `IDisposable` to unsubscribe. |
| `PublishAsync` | `(event[, ct])` | Publishes an event. Returns a `bool`. |
| `OnDisposed` | property (`EventHandler?`) | Raised when the topic is disposed. |
| `Refused` | event (`Action<Exception>?`) | Raised when the server refuses one of the topic's commands for good: an unknown command or a missing permission, never a timeout or a loading server. A topic that cannot tell keeps the default, which never raises it. |
| `Transport` | property (`string?`) | What the topic's events travel over, for the `Transport` tag of its read metric: `streams`, `pubsub` or `off`. `null` when the topic cannot say, which is the default. |

`Refused` and `Transport` have default implementations, so an existing implementation compiles without them.

See also: [`ITopicProvider`](#itopicprovider), [How-to: broadcast](../how-to/broadcast.md)

## Key-strategy seams

### `ICacheKeyStrategy`

Namespace: `UiPath.Caching`

```csharp
public interface ICacheKeyStrategy
{
    CacheKey GetCacheKey<T>(CacheKey key);
}

public interface ISpanCacheKeyStrategy
{
    bool TryGetCacheKey<T>(ReadOnlySpan<char> key, Span<char> destination, out int written);
}
```

`ICacheKeyStrategy` transforms a caller-supplied `CacheKey` into the key stored in the backing store. The type parameter `T` carries the cached value type, so an implementation can inject the type name, a tenant identifier or other ambient context. Two strategies ship:

- `DefaultCacheKeyStrategy` returns the key unchanged. It is the default for `Cache<T>`, `HashCache<T>` and the multilayer caches.
- `PrefixCacheKeyStrategy` prepends a prefix and a separator.

Where a custom strategy applies:

- The `CacheKeyStrategy` option of a multilayer provider (`AddInMemoryRedis` or `AddMemory`) applies it to every cache built from that provider.
- The `Cache<T>` and `HashCache<T>` constructors apply it to one typed cache.
- `RedisCacheOptions.CacheKeyStrategy` exists, but the caches of the `Redis` provider do not read it, so setting it through `AddRedis` does not prefix their keys.

`ISpanCacheKeyStrategy.TryGetCacheKey<T>` is the same composition without a string. It runs behind the interpolated-key reads and behind the `CacheKey` reads of `Cache<T>` and `HashCache<T>`, and both built-in strategies implement it. The text arrives normalized as `CacheKey` normalizes it. The strategy writes into `destination` the characters `GetCacheKey` would build, and the library normalizes the result before probing the local tier, so casing is not the strategy's concern. Return `false` when the text does not fit or the strategy cannot compose by span (a hash, a lookup). The read then builds the key and takes the ordinary path, so declining is always correct and costs only an allocation. A strategy that does not implement the interface counts as declining.

Use `ICacheKeyStrategy` when:

- You namespace keys by tenant, region or schema version without changing every call site.
- You inject ambient context, such as a tenant ID, into cache keys.
- A multi-tenant service shares one Redis instance across tenants.

Do not use it when:

- You only need per-call key customization. Pass a qualified `CacheKey` at the call site.
- You need different strategies per topic (pub/sub). See [`IRedisStreamKeyStrategy`](#iredisstreamkeystrategy) and [`IRedisChannelStrategy`](#iredischannelstrategy).

See also: [`IDistributedLockKeyStrategy`](#idistributedlockkeystrategy), [How-to: telemetry and strategies](../how-to/telemetry-and-strategies.md), [Concepts](../concepts.md)

### `IRedisStreamKeyStrategy`

Namespace: `UiPath.Caching.Broadcast.Redis`

```csharp
public interface IRedisStreamKeyStrategy
{
    RedisKey GetRedisKey(TopicKey topicKey);
}
```

`IRedisStreamKeyStrategy` maps a logical `TopicKey` to a Redis stream key. It is the stream counterpart of `IRedisChannelStrategy` and is used only by the Redis Streams broadcast provider. An implementation can add namespacing, environment prefixes or tenant segments without changing publish or subscribe call sites.

Use it when:

- You use the Redis Streams provider and need to customize stream names (per environment or per tenant).
- Integration tests need to isolate stream keys between runs.

Do not use it when:

- You use the Redis Pub/Sub provider. Use [`IRedisChannelStrategy`](#iredischannelstrategy).
- You need to customize cache key mapping. Use [`ICacheKeyStrategy`](#icachekeystrategy).

See also: [`IRedisChannelStrategy`](#iredischannelstrategy), [`ICacheKeyStrategy`](#icachekeystrategy), [How-to: broadcast](../how-to/broadcast.md)

### `IRedisChannelStrategy`

Namespace: `UiPath.Caching.Broadcast.Redis`

```csharp
public interface IRedisChannelStrategy
{
    RedisChannel GetRedisChannel(TopicKey topicKey);
}
```

`IRedisChannelStrategy` maps a logical `TopicKey` to a Redis Pub/Sub channel name. It is the channel counterpart of `IRedisStreamKeyStrategy` and is used only by the Redis Pub/Sub provider. An implementation can add environment prefixes, tenant segments or other ambient context to the channel name.

Use it when:

- You use the Redis Pub/Sub provider and need to customize channel names.
- You need environment-level or tenant-level isolation of channels on a shared Redis instance.

Do not use it when:

- You use the Redis Streams provider. Use [`IRedisStreamKeyStrategy`](#iredisstreamkeystrategy).
- You need to customize cache key mapping. Use [`ICacheKeyStrategy`](#icachekeystrategy).

See also: [`IRedisStreamKeyStrategy`](#iredisstreamkeystrategy), [`ICacheKeyStrategy`](#icachekeystrategy), [How-to: broadcast](../how-to/broadcast.md)

### `IDistributedLockKeyStrategy`

Namespace: `UiPath.Caching.Locking`

```csharp
public interface IDistributedLockKeyStrategy
{
    string GetLockKey(CacheKey cacheKey);
}
```

`IDistributedLockKeyStrategy` maps a `CacheKey` to the string key used to acquire a distributed lock. The default derives the lock key from the cache key with the same namespacing conventions as `ICacheKeyStrategy`. A custom implementation can add tenant context, a lock-specific prefix or a region scope to prevent cross-tenant lock contention on a shared Redis instance.

Use it when:

- Lock keys must carry tenant or environment namespacing that differs from the default derivation.
- Tenants or environments share one Redis instance and their lock keys must not collide.

Do not use it when:

- You need to customize cache (not lock) key mapping. Use [`ICacheKeyStrategy`](#icachekeystrategy).
- You only need in-process coordination. Single-flight per key needs no lock and does not use this strategy.

See also: [`ICacheKeyStrategy`](#icachekeystrategy), [`IDistributedLock`](#idistributedlock), [How-to: telemetry and strategies](../how-to/telemetry-and-strategies.md)

## Lock seams

### `IDistributedLock`

Namespace: `UiPath.Caching.Locking`

```csharp
public interface IDistributedLock
{
    ValueTask<IAsyncDisposable> AcquireAsync(string key, TimeSpan expiry, TimeSpan waitTimeout, CancellationToken token);

    ValueTask<IAsyncDisposable?> TryAcquireAsync(string key, TimeSpan expiry, CancellationToken token) =>
        new(default(IAsyncDisposable));
}
```

`IDistributedLock` is the cross-node mutual-exclusion seam. Both members return a lease that releases the lock when disposed asynchronously.

| Member | Behavior |
| --- | --- |
| `AcquireAsync` | Waits until the lock is acquired or `waitTimeout` elapses. On timeout, and when Redis fails, the Redis implementation returns a no-op lease instead of throwing. The caller cannot tell "acquired" from "gave up" by the return value. |
| `TryAcquireAsync` | Does not wait. Returns `null` immediately when the lock is held or the backend is unavailable. The default body returns `null`, so external implementers degrade safely. A real backend should override both members. |

Use `TryAcquireAsync` when the caller must know whether it holds the lock. A `null` result means "held or unavailable", and the two cannot be told apart.

Consumers rarely call this interface directly. The runtime acquires it when `CachePolicy.Lock.DistributedLockEnabled` is set.

Use `IDistributedLock` when:

- You implement a custom lock backend (for example Redis `SET NX`, Redlock or a database).
- Infrastructure code must tell "acquired" from "not acquired" without blocking, and handles the `null` case explicitly.
- An integration test simulates lock contention.

Do not use it when:

- You only need in-process coordination. Single-flight per key does that without a lock.
- You write application code. Configure `CachePolicy.Lock` with `DistributedLockEnabled = true` and let the runtime manage the lock.

See also: [`IDistributedLockKeyStrategy`](#idistributedlockkeystrategy), [Reference: settings](settings.md), [Concepts](../concepts.md)

## Connection state

### `IConnectionState`

```csharp
public interface IConnectionState
{
    event EventHandler? OnConnectionFailed;

    event EventHandler? OnConnectionRestored;

    event EventHandler? OnReconnected;

    bool IsConnected { get; }
}
```

`IConnectionState` is a non-blocking snapshot of whether commands should go to the backing store, plus the transitions as events. `IsConnected` never blocks and never throws. For `RedisConnector` it is `false` only once a connection exists and reports itself down. Before the first connect, while a connect is pending and after it faulted, it is `true`, so a command goes through and opens or retries the connection. `RedisCacheBase` implements it, so `Redis`-provider caches expose it. The multilayer caches and `NullCache` do not, and neither does `Cache<T>`, which holds its underlying `ICache` privately.

It cannot explain a negative result. It is a cached snapshot refreshed on connection events and a timer, and it says nothing about whether a particular command succeeded. It is `true` both where there is nothing to disconnect from and where `ConnectionMonitorEnabled` is off. A `false` from `SetAsync` or [`TryAddAsync`](#tryaddasync) can coincide with `IsConnected == true`, as a serialization failure or a rejected command does, so reading it afterwards does not recover why the call failed.

Use it when you react to a tier known to be down, with a metric, a log line or backing off writes. Subscribe to `OnConnectionFailed` and `OnConnectionRestored` for the transitions instead of polling. For a readiness probe, use `RedisHealthCheck`, which asks the server. `IsConnected` is `true` while a first connection is still failing.

## Telemetry seam

### `ICachingTelemetryProvider`

Namespace: `UiPath.Caching.Telemetry`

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

`ICachingTelemetryProvider` is the single seam through which the cache runtime emits dependency traces, custom events, exceptions and metrics. The `properties` and `metrics` parameters use `TelemetryTags<T>`, a struct that holds up to nine pairs inline and is built from a collection expression, a span or an array, to avoid heap pressure on hot paths. It is a struct rather than a `ReadOnlySpan` so the interface stays mockable, and it compares by value, so a mock matches the tags it received. The interface has no default bodies. An implementer writes all four methods, with an empty body for a signal it drops. The runtime times each cache operation with a `TelemetryScope` and reports it through `TrackMetric`, and through `TrackDependency` when per-key read telemetry is on.

Use it when:

- You integrate with an observability backend (OpenTelemetry, Datadog, a structured logging pipeline) and route cache telemetry into it.
- You write a telemetry adapter that forwards signals to several sinks.
- You mock or capture telemetry in tests.

Do not use it when:

- You want to configure which operations emit telemetry. That is controlled by `CachePolicy` settings and the `ICachingBuilder` configuration.
- You consume cache telemetry from a monitoring dashboard. No code change is needed: register the `ICachingTelemetryProvider` implementation once in DI.

See also: [How-to: telemetry and strategies](../how-to/telemetry-and-strategies.md), [Concepts](../concepts.md), [Reference: settings](settings.md)

## DI builder

### `ICachingBuilder`

Namespace: `UiPath.Caching.Config`

```csharp
public interface ICachingBuilder
{
    IServiceCollection Services { get; }

    IConfiguration Configuration { get; }

    bool Enabled { get; set; }

    void RegisterOnCompleteCallback(object key, Action<ICachingBuilder> callback);
}
```

`ICachingBuilder` is the configuration handle passed to the `services.AddCaching(...)` lambda. It exposes the `IServiceCollection` and `IConfiguration`, so the builder extensions that ship in the library (`AddRedisConnection()`, `AddBroadcast()`, `AddRedis()`, `AddInMemoryRedis()`, `AddMemory()`, `AddResilienceStrategies()`, `AddCloudEvents()`, `AddOpenTelemetry()`, `AddRedisDistributedLock()`) can register services, bind options and wire up providers against the same container.

| Member | Purpose |
| --- | --- |
| `Services` | The service collection that `AddCaching` registers into. |
| `Configuration` | The configuration the builder extensions bind options from. |
| `Enabled` | A feature flag. Setting it to `false` makes the builder skip provider registration, for example to disable caching in integration-test hosts. |
| `RegisterOnCompleteCallback` | Defers a builder action until the end of this `AddCaching` call. A callback registered twice under the same `key` runs once. The callbacks are skipped when `Enabled` is `false`. |

Use `ICachingBuilder` when:

- You write a caching extension library or plugin that registers more services when caching is configured (a telemetry adapter, a key strategy).
- You disable the caching subsystem from a test fixture or a feature-flag-driven startup.
- You defer a registration until the providers of this `AddCaching` call have been added.

Do not use it when:

- You write application code that only consumes `ICache<T>` or `IHashCache<T>`. `AddCaching` handles the builder.
- You need to change cache behavior at request time. `ICachingBuilder` operates at startup only.

See also: [`ICacheFactory`](#icachefactory), [Quickstart](../quickstart.md), [Reference: settings](settings.md), [Concepts](../concepts.md)
