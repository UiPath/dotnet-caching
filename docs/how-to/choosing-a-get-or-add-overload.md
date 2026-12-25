# Choosing a `GetOrAddAsync` overload

`GetOrAddAsync` comes in three shapes: a plain lambda, a delegate you build once, and a static lambda with its state (`this`,
an owner and one argument, or a named tuple). They
return the same value, coalesce the same way and take the same expiration arguments. They differ only in what the caller
allocates per call, and that difference is small. **Start with the plain lambda.** Reach for the other shapes on a path a
profiler has shown you, not before.

```csharp
public class UserService(ICache<User> cache, IUserRepository repo)
{
    public ValueTask<User?> GetAsync(int id, CancellationToken ct) =>
        cache.GetOrAddAsync($"user:{id}", c => repo.LoadAsync(id, c), TimeSpan.FromMinutes(5), ct);
}
```

Everything 3.0 did for the hit path — no key string, no entry, no options and no closure allocated *inside the library*
on a local hit — applies to this call as it is. The only allocation left is the lambda the caller writes, and the table
below is what it costs.

## What each shape costs

`GeneratorShapeBenchmark` in `benchmarks/UiPath.Caching.Benchmarks` (in-memory provider, one key, BenchmarkDotNet default
job; times are indicative and move by a few tens of nanoseconds between runs, the allocations are exact):

| Shape | Local hit | Miss (generator runs, answers `null`, nothing stored) |
|---|---|---|
| `ct => Load(ct)` - lambda that captures `this` | 118 ns, **64 B** (the delegate) | 1.00 µs, 392 B |
| `ct => Load(id, ct)` - lambda that captures a local too | 158 ns, **96 B** (closure + delegate) | - |
| `_load` - delegate built once, in the constructor | 145 ns, **0 B** | 1.04 µs, 328 B |
| `this, static (self, ct) => self.Load(ct)` - state is `this` | 153 ns, **0 B** | 0.62 µs, 424 B |
| `this, id, static (self, id, ct) => self.Load(id, ct)` - owner and argument | 155 ns, **0 B** | - |
| `(Self: this, Id: id), static (s, ct) => s.Self.Load(s.Id, ct)` - state is a tuple | 164 ns, **0 B** | - |

So the lambda costs 64-96 bytes per call. The delegate built once and the state overloads make a local hit allocate
nothing; on a miss the lambda still costs its bytes (392 B against 328 B for the prebuilt delegate, since the lambda is
created before the lookup), and a miss that stores its value also pays for the write, next to which those bytes are
small. At a thousand calls a second that is under 100 KB/s of short-lived garbage, a rounding error next to the request that
made the call.

Measure the shape you use.

## When a shape other than the plain lambda is worth it

Use another shape when all of these hold:

- the call is on the request path of a service that makes it tens of thousands of times a second per node, or a profiler
  shows the generator delegate among the top allocations;
- the call hits far more often than it misses (a miss allocates hundreds of bytes anyway).

Then pick the first shape that fits:

1. **The generator needs only `this`.** Pass `this` as the state of a `static` lambda. The lambda cannot capture anything,
   which is what keeps it allocation-free; it receives the state instead:

   ```csharp
   public ValueTask<Config?> GetAsync(CancellationToken ct) =>
       _cache.GetOrAddAsync($"config:{_tenantId}", this, static (self, c) => self.LoadAsync(c), ct);
   ```

   A delegate built once and passed as a field (`_load = client.LoadAsync;` in the constructor) allocates nothing either,
   and reads as a plain callback, when the generator needs nothing else.

2. **The generator needs `this` and one value.** Pass the owner and the argument; no tuple, no closure:

   ```csharp
   public ValueTask<Token?> GetAsync(Guid machineKey, CancellationToken ct) =>
       _cache.GetOrAddAsync($"{_tenantId}:{machineKey}", this, machineKey, static (self, key, c) => self.FetchAsync(key, c), ct);
   ```

   The owner and the argument can be any two values, so `_client` and `id` work as well as `this` and `id`. On `ICache`
   the call also takes the policy, `null` for the default, before the token.

3. **The generator needs three or more values.** Pass a tuple with named elements and read them by name:

   ```csharp
   var order = await _cache.GetOrAddAsync(
       $"order:{tenantId}:{orderId}",
       (Self: this, TenantId: tenantId, OrderId: orderId),
       static (s, c) => s.Self.LoadAsync(s.TenantId, s.OrderId, c),
       ct);
   ```

   This is the shape `HybridCache.GetOrCreateAsync<TState, T>`, `string.Create` and `ConcurrentDictionary.GetOrAdd`
   use for the same reason. It is the most verbose of the three; that verbosity is the price of the zero, so pay it
   only where the zero matters. Name the elements so the call site reads `s.TenantId`, not a position.

The state overloads are members of `ICache`, `ICache<T>`, `IHashCache` and `IHashCache<T>`; the owner-and-argument ones
are extensions on `ICache`, `ICache<T>`, `IHashCache` and `IHashCache<T>` that build the state for you. The `CacheKey` ones are
members every implementation provides, and an interpolated key goes to `ISpanKeyCache` (`ISpanKeyHashCache`) or else to
the `CacheKey` state member, so no library cache binds a closure. `GetOrAddWithExpirationAsync` has a state overload of
the same shape, also a member of `ICache` and `ICache<T>`, and both take an interpolated key (`ISpanKeyCache`): a warm hit
allocates nothing and a miss reads the local tier once.

The batch `GetOrAddAsync` already carries a state per entry, but its generator usually needs the service too. The
overload that takes an `argument` passes one value for the whole call, before the states of the keys that missed, so
the generator can be static:

```csharp
var users = await _cache.GetOrAddAsync(entries, this, static (self, ids, ct) => self.LoadManyAsync(ids, ct), ct);
```

The argument is not a state: every entry keeps its own, and the generator still sees only the states that missed. A
batch allocates its arrays on every call anyway, so the argument saves the closure and no more; on the library's caches
a call whose keys all hit binds nothing.

## The UIPCACHE001 suggestion

`UiPath.Caching.Abstractions` (and so every package built on it) ships an analyzer that points at the allocation above.
Rule `UIPCACHE001` reports a generator that allocates on every call, hits included, passed to `GetOrAddAsync` or
`GetOrAddWithExpirationAsync` on `ICache`, `ICache<T>`, `IHashCache` or `IHashCache<T>` (or on a class that implements
one), single-key or batch, where a state (or, for a batch, argument) overload exists for the same call:

- a lambda that captures `this`, a local or a parameter, itself or through a local function it calls; the message
  names what it captures — *The generator captures 'this' and 'id' and allocates a closure on every call, hits
  included; pass them as state and make the lambda static*;
- an instance method group (`LoadAsync`, `_client.LoadAsync`), which allocates a delegate each time;
- a capturing lambda passed to a state or argument overload, which should be `static`.

It stays quiet for a `static` lambda, a lambda that captures nothing (the compiler caches it) or names a variable only
in `nameof`, a static method group or local function, a delegate you built once, and a call with no state overload.
Only the library's own extension classes count as state overloads: an extension of your own, even in the `UiPath.Caching`
namespace, is not looked at.

The rule is **Info** by default: the IDE shows a suggestion and the build prints nothing, because the plain lambda stays
the default. **On a hot path, raise it to a warning** in `.editorconfig`, for the whole project or for one
folder, so a new capturing lambda there shows up in the build:

```ini
[src/Hot/**.cs]
dotnet_diagnostic.UIPCACHE001.severity = warning
```

Leave it at Info elsewhere, or silence it with `dotnet_diagnostic.UIPCACHE001.severity = none`. The rule has a category of its own, `UiPath.Caching`, so
raising a whole category such as `Performance` does not turn it on.

The code fix, *Pass captured values as state*, moves the call to the state overload and keeps the other arguments
(key, expiration, policy, token) where they are. One capture becomes the state, two become an owner and an argument
(when an overload binds), three or more become a tuple with named elements:

```csharp
// One capture is the state itself; `this` becomes `self`, and an implicit member access goes through it.
_cache.GetOrAddAsync($"config:{_tenantId}", c => LoadAsync(c), ct);
_cache.GetOrAddAsync($"config:{_tenantId}", this, static (self, c) => self.LoadAsync(c), ct);

// Two captures become an owner and an argument.
_cache.GetOrAddAsync($"user:{id}", c => _repo.LoadAsync(id, c), TimeSpan.FromMinutes(5), ct);
_cache.GetOrAddAsync($"user:{id}", this, id, static (self, id, c) => self._repo.LoadAsync(id, c), TimeSpan.FromMinutes(5), ct);

// Three or more become a tuple with PascalCase element names; `this` is `Self`.
_cache.GetOrAddAsync($"order:{tenantId}:{orderId}", c => LoadAsync(tenantId, orderId, c), ct);
_cache.GetOrAddAsync($"order:{tenantId}:{orderId}", (Self: this, TenantId: tenantId, OrderId: orderId), static (s, c) => s.Self.LoadAsync(s.TenantId, s.OrderId, c), ct);

// An instance method group passes its target.
_cache.GetOrAddAsync($"config:{_tenantId}", _client.LoadAsync, ct);
_cache.GetOrAddAsync($"config:{_tenantId}", _client, static (client, c) => client.LoadAsync(c), ct);

// A batch passes the capture as its argument, ahead of the missing states.
_cache.GetOrAddAsync(entries, (ids, c) => LoadManyAsync(ids, c), ct);
_cache.GetOrAddAsync(entries, this, static (self, ids, c) => self.LoadManyAsync(ids, c), ct);

// Spelled type arguments get the state's type at the end.
_hash.GetOrAddAsync<User>($"user:{id}", c => LoadAsync(id, c), null, ct);
_hash.GetOrAddAsync<User, UserService, int>($"user:{id}", this, id, static (self, id, c) => self.LoadAsync(id, c), null, ct);
```

A captured variable that is assigned before the call is passed as it is: nothing writes it after the call, so the
generator sees the value the lambda would have read.

The state is read once, when the call is made, where the lambda read the variable when it ran, so the fix is offered
only when that cannot differ. It is not offered when a captured variable is assigned in or after the call's statement, inside the lambda or another function, in a loop around the call, through a `ref` alias, or in a method with a label or a `goto case` (or a
captured primary constructor parameter is assigned anywhere in the type), when the lambda uses `base`, calls a local function that
captures, or names a captured local in `nameof` or an inferred tuple or anonymous-type member, for a lambda already
on a state overload, and for a call on a class whose state overload is only on the cache interface (a cache class of
your own; the library's public caches declare theirs); the suggestion still shows, and the rewrite is yours. Fix All applies it to a document, project or solution (`dotnet format
analyzers --diagnostics UIPCACHE001 --severity info` from the command line); a generator inside another generator is
fixed on the next pass, its outer one first.

## Knowing whether this call generated the value

`GetOrAddResultAsync` takes the same arguments as `GetOrAddAsync` and returns a `CacheResult<T>` with the `Value`, its
`Expiration` and `WasGenerated`: true only when this call's own generator ran. A hit, and a call that waited on a
concurrent caller's generation, report false. Use it instead of setting a flag inside the generator:

```csharp
var result = await _cache.GetOrAddResultAsync($"user:{id}", this, id, static (self, id, c) => self.LoadAsync(id, c), ct);
if (result.WasGenerated)
{
    _metrics.CountLoad();
}
```

## A generator that knows its value's lifetime

When the lifetime is in the value (a token with an expiry), return it from the generator instead of computing it before
the call:

```csharp
var token = await _cache.GetOrAddWithExpirationAsync($"token:{machineKey}", async c =>
{
    var fresh = await _client.FetchAsync(c);
    return new GeneratedValue<Token?>(fresh, fresh.ExpiresAt - Skew);
}, ct);
```

The entry is stored until that instant; an instant already passed returns the value without storing it. The method has
its own name because a `GetOrAddAsync` overload taking `Func<CancellationToken, Task<GeneratedValue<T>>>` would make
every generator that only throws or returns `default` — `_ => throw new InvalidOperationException()`, common in tests —
ambiguous against the closure overload.

The generator also chooses where its value is kept, with `Storage`. `GeneratedStorage.Both` (the default) keeps it in the
local tier and Redis and tells the other nodes. `GeneratedStorage.MemoryOnly` keeps it in this node's local tier only, with
no Redis write and no event, for a short placeholder such as a not-found answer. `GeneratedStorage.None` returns it to the
caller and keeps it nowhere, for an answer that must not be cached. Calls that joined the run get the value either way.

```csharp
var route = await _cache.GetOrAddWithExpirationAsync(key, async c =>
{
    var found = await _routes.FindAsync(c);
    return found is null
        ? new GeneratedValue<Route?>(null, DateTimeOffset.UtcNow.AddSeconds(30)) { Storage = GeneratedStorage.MemoryOnly, SkipFailSafe = true }
        : new GeneratedValue<Route?>(found);
}, ct);
```

The not-found answer is a null, and a cache keeps a null only with `CacheNullValues` on for its provider (see
[settings](../reference/settings.md)). Turn it on for this pattern: with it off the placeholder is not kept, and every call
runs the generator again.

A `MemoryOnly` value is kept like a local write: under fail-safe it becomes the kept value unless `SkipFailSafe` is set. A
`None` value, and a `MemoryOnly` value whose expiration has already passed, leave the kept value as it is unless
`SkipFailSafe` is set, which drops it. A `MemoryOnly` null that is not cached (`CacheNullValues` off) drops the kept value,
as a stored null would. With `SkipFailSafe`, a `MemoryOnly` or `None` value also removes the expired copy that Redis may
still hold for the key under `FailSafeDistributedEnabled`, so no node adopts it from Redis again. The removal is checked:
it takes the key only while the key still holds that expired copy, so a value stored since stays. It runs only under a
policy with both `FailSafeEnabled` and `FailSafeDistributedEnabled`, so under any other policy the call makes no extra read
of the Redis primary. When the generator keeps returning a null that is not cached, each call under such a policy reads the
primary once, since any node may have written a copy. A call with no policy uses the default policy for this rule. While
Redis reads as down, or when the removal fails or is given up (an open breaker gives it up), the copy stays. The layered node then refuses any copy that is not newer than the
value it kept, until the note ends. A note is made for `FailSafeMaxStaleAge` and is removed when a removal of the key is confirmed, when a value or a newer copy is read, or, once its time has passed,
when the cap is reached or Redis is back. The node keeps notes for at most 1024 keys. Past that it fails closed: it logs one warning and refuses every expired copy from Redis until the longest age of the keys it could not note has passed, and a note for a key it already holds is always updated.
A `SkipFailSafe` value stored in both tiers is noted the same way when it is not written to Redis (Redis reads as down, the read or the write was not answered, or the value is a null that is not cached). A Redis-only cache keeps no note, so there a failed removal is only logged. The removal and the note follow the policy of the caller whose run generated the value, so a key that callers read under different policies has the guarantee of that caller only. The copy stays in Redis for peers until a removal or a write replaces it. No event is sent, so a
node that adopted the copy before keeps it as its own kept value. A `MemoryOnly` value is not
kept when the key was written or removed while the generator ran, or when this node's local tier already holds a value for
it. The Redis provider has no local tier, so it stores only `Both`. The key move router follows the same rule: it writes a
`MemoryOnly` value to its own local tier only and a `None` value nowhere, and writes no instance. A `Storage` value the enum
does not define throws `ArgumentOutOfRangeException`, also on the Redis provider with a fail-safe fallback, which never answers it with the expired copy.

Under the distributed lock, a `MemoryOnly` or `None` value is not written to Redis, so the next node that takes the lock
finds nothing and runs the generator again: the nodes run it one after another. Callers on one node that join its run get
the run's value.

## Conditional refresh with `GetOrAddAsync`

Use the `GetOrAddAsync` overloads that take a `GeneratorContext<T>` when the source can confirm that a value is unchanged. Calls on `ICache` must supply a `CachePolicy`.

On C# 12, a parameterless anonymous method (`delegate { ... }`) passed to `GetOrAddAsync` on `ICache<T>`, or with an explicit policy on `ICache`, can now be ambiguous (CS0121), so write a lambda instead.

The generator receives a `GeneratorContext<T>` and returns a `GeneratorResult<T>`. Return `context.Modified(value, etag, lastModified,
expiration)` for a new value, or `context.NotModified(expiration)` to confirm the previous value and store it with a fresh
expiration. A null expiration leaves the lifetime to the policy.

The context's `HasPreviousValue` distinguishes a cached null from no previous value. `PreviousValue`, `ETag` and
`LastModified` hold that value and its validators when the cache has them. **Check `ETag` for null before making a
conditional call that uses it.** The first generation has no validators, and a previous value can be available without
them; in either case, fetch the full value and return `Modified`. In this example, `_cache` is an `ICache<T>` for the document type.

```csharp
var document = await _cache.GetOrAddAsync(
    $"document:{id}",
    (Self: this, Id: id),
    static async (s, context, ct) =>
    {
        if (!context.HasPreviousValue || context.ETag is null)
        {
            var initial = await s.Self._client.GetAsync(s.Id, ct);
            return context.Modified(initial.Value, initial.ETag, initial.LastModified, initial.Expiration);
        }

        var response = await s.Self._client.GetAsync(s.Id, context.ETag, ct);
        return response.IsNotModified
            ? context.NotModified()
            : context.Modified(response.Value, response.ETag, response.LastModified, response.Expiration);
    },
    ct);
```

`NotModified` preserves the previous value and both validators. It throws `InvalidOperationException` when
`HasPreviousValue` is false. Returning a confirmation saved from another context also fails with `InvalidOperationException`.
A source that uses modification times rather than entity tags can apply the same null check
to `LastModified` before a conditional call.

Conditional refresh works on the InMemory and InMemoryRedis providers. A custom cache can opt in with
`IConditionalRefreshCache` or `IConditionalRefreshCache<T>`. Implement the interface explicitly, as `Cache<T>` does.
A public `GetOrAddAsync` that implements it implicitly competes with the class's own `GetOrAddAsync` members. On
C# 12 and 13, a `delegate { ... }` call on the class type can then bind to the new method or fail with CS0121.

The sealed overloads pass the generator to the implementation unchecked. The implementation must:

- Create a fresh context with `GeneratorContext<T>.WithPrevious` for each generator call, from the stored value and
  validators. A reused context would let a confirmation saved from an earlier call pass validation.
- Pass `default(GeneratorContext<T>)` when nothing is stored. `WithPrevious(default)` reports a previous null value,
  so a `NotModified` answer would store a null.
- Call `result.ValidateContext(context)` on the result, with the context of that call, outside any fail-safe catch.
  Its `InvalidOperationException` reports a confirmation from another context, and no fallback value may replace it.
- Keep the previous value and validators on `NotModified`. Store the new value and its validators on `Modified`.

`Cache<T>` implements `IConditionalRefreshCache<T>` by handing the call to its inner `ICache`. Over an inner cache
without `IConditionalRefreshCache`, it uses the fallback below.

A cache without the capability uses the fallback. Its generator receives an empty `GeneratorContext<T>`
and returns the full value.

On a layered Redis cache, enable `EntryMetadataEnabled` to store validators in Redis while the
[frame write gate](../concepts.md#entry-frames) is open. Other frame-aware nodes can then adopt the validators with the
value. With the gate closed, Redis stores the plain value and the validators stay in the writing node's local entry.
Redis stores ETags of up to 1024 UTF-8 bytes and modification times. A larger ETag stays in the writing node's local
entry, where `GetCacheEntryAsync` shows it. When Redis holds a modification time beside it, a background refresh on
that node offers the generator the modification time alone.

When a node adopts a value with validators, its rehydration threshold counts from adoption using the lifetime that
remained at that point. An adopted value without validators uses the policy duration. When a fill loses to a fresh
value already in Redis, the fill result carries the winning value and expiration. This adoption has no validators.
A value read from Redis with validators starts no background refresh on that read, only on a later hit of its local
copy, so a node that keeps no local copy refreshes it only on a miss.

Choose the policy recipe that matches the behavior wanted when the source is unavailable:

- **Fail-closed: refresh a live entry conditionally.** Enable `RehydrateEnabled` and configure `Rehydrate`. Once an entry passes the
  rehydration threshold, `GetOrAddAsync` runs in the background with the live value and any validators the cache
  has while foreground callers keep getting that value. A `NotModified` answer renews the entry. If the source stays down, calls
  still succeed until the entry expires; a call after expiry ends in an error rather than serving the expired value.
- **Fail-open: refresh an expired value conditionally.** Enable `FailSafeEnabled`. On the miss after expiry, the value kept by
  fail-safe becomes the context's previous value, so the generator can refresh it conditionally. A `NotModified` answer stores it
  afresh. If the source fails or runs past `FailSafeTimeout`, the same value is also the fallback, subject to the other
  [fail-safe settings and limits](resilience.md#fail-safe).

**Telemetry.** `uipath.caching.conditional_refresh.not_modified` (tags `cache.name`, `kind` = `miss` or `rehydrate`) once per
`NotModified` answer: `miss` when the generator ran for a miss, `rehydrate` when it ran for a background rehydration.

The conditional refresh overloads take a single `CacheKey`. They have no batch or hash form, no `Span<char>` or
`CacheKeyHandler` interpolated-key form, and no `GetOrAddResultAsync` counterpart.

- The generator receives the validators the cache stored with the entry, even if application code or a custom entry
  factory later edits the entry's metadata dictionary.
- With a custom `ICacheEntryFactory`, conditional refresh may store a copy of the factory's entry. `GetCacheEntryAsync` can
  return a separate, equal entry.

## Keys

- **A constant key** is built once: `private static readonly CacheKey Key = "default";`. A constant string passed on
  every call is normalized (trimmed, lowercased) on every call.
- **A formatted key** is an interpolated string: `$"{tenantId}:{machineKey}"`. On the hot paths above it is written to a
  256-character stack buffer and a local hit allocates nothing (values format in the invariant culture, so a `DateTime` or `decimal` hole gives the same key on every node; a `string` key for the same entry must use `FormattableString.Invariant` to match):

  ```csharp
  var token = await _cache.GetOrAddAsync($"{tenantId}:{machineKey}", this, machineKey, static (self, key, c) => self.FetchAsync(key, c), ct);
  ```

  A longer key rents its buffer from `ArrayPool`. `$"..."` on a variable typed as a concrete class (`Cache<T>`, `HashCache<T>`, `MultilayerCache`) goes through `string` and allocates, so type the variable as the interface. Under C# 12 or older a constant interpolated key (`$"fixed"`) is ambiguous (CS0121); pass a plain string. Visual Studio offers this as a fix on the error. `SetAsync` takes interpolated keys too; a write has to build the
  string the entry is stored under, so it saves your own key string, not the allocation.

## Typed keys

`ICache<TKey, TValue>` takes a key of your own type and formats it with its definition, so the call site builds no key string. Its `GetOrAddAsync` generator receives the key, which replaces the `TState` and interpolated-key shapes above:

| Shape | Generator |
|---|---|
| One key, with no expiration, a `TimeSpan` or a `DateTimeOffset` | `Func<TKey, CancellationToken, Task<TValue?>>` |
| Several keys, with the same three expirations | `Func<TKey[], CancellationToken, Task<KeyValuePair<TKey, TValue?>[]>>` |
| A value that knows its lifetime (`GetOrAddWithExpirationAsync`) | `Func<TKey, CancellationToken, Task<GeneratedValue<TValue>>>` |
| Conditional refresh | `Func<TKey, GeneratorContext<TValue>, CancellationToken, Task<GeneratorResult<TValue>>>` |

The typed cache formats a `CacheKey` string on every call for a key that is not already a string, hits included, so a hot path with a composite key should use the [interpolated form](#keys) of `ICache<T>`.

A `static` lambda that needs only the key allocates nothing. A generator that needs a service cannot be `static`, because there is no state overload; keep the delegate in a field to avoid an allocation per call. See [Typed keys](../concepts.md#typed-keys) for how the key is formatted, the batch order and the limits.

## What runs, and what a test sees

Every shape ends in the same place: `ICache<T>` is `Cache<T>`, which composes the key with its `ICacheKeyStrategy` and
calls the provider (`InMemory`, `InMemoryRedis` or `Redis`). The `CacheKey` state `GetOrAddAsync` and
`GetOrAddWithExpirationAsync`, and the batch `GetOrAddAsync` with an argument, are members every cache implements. The
interpolated-key members are `sealed` interface members with a body: each looks for the matching capability interface
(`ISpanKeyCache`, and for the hash caches `ISpanKeyHashCache`) and otherwise calls the `CacheKey` member. `Cache<T>`,
`HashCache<T>` and the library's in-memory and multilayer caches implement them; the Redis-only `ICache` implements none
and takes the fallback, where the Redis round trip allocates far more than the key string does.

A Moq or NSubstitute proxy implements no capability interface, so every shape arrives at the proxy's own members. Set
up these, and a strict mock answers the production shape:

| Call on the proxy | Members to set up |
|---|---|
| Interpolated key on any of the four interfaces | The same member with a `CacheKey` (the formatted text) |
| State `GetOrAddAsync` on any of the four interfaces, or the `CacheSyncExtensions` and `HashCacheSyncExtensions` `GetOrAdd` | The same state member with a `CacheKey` (and a `CachePolicy?` on `ICache` and `IHashCache`, which the policy-less call passes as `null`) |
| `GetOrAddWithExpirationAsync`, with or without state, on `ICache` or `ICache<T>` | The same member with a `CacheKey` (and a `CachePolicy?` on `ICache`, which the policy-less call passes as `null`) |
| Batch `GetOrAddAsync` with an argument, or the multi-key `CacheSyncExtensions` `GetOrAdd` | The same argument member (and a `CachePolicy?` on `ICache`); the sync `GetOrAdd` passes its generator as the argument |

On a loose proxy that was not set up, `GetOrAddAsync` and `GetOrAddWithExpirationAsync` in every shape, batch included,
return the default without running the generator. To test what the library does — coalescing, the generator's
expiration — use the in-memory provider rather than a proxy.

A sealed member is not virtual, so no proxy can intercept it: its body runs on the proxy and reaches the setups above.
That is why they are sealed. Castle DynamicProxy, which Moq, NSubstitute and FakeItEasy build on, emits invalid IL for an
overridable method that takes a `ref struct`, and an overridable default interface member is intercepted (Moq,
NSubstitute) or throws (NSubstitute on Castle.Core 5.2.1) rather than running its body. The capability interfaces stay
separate for the same reason.

## Wrapping the cache

If your service wraps `ICache<T>` in a helper of its own (to map an application entry type, say), wrap the plain-lambda
shape and let the library's member handle the capability check:

```csharp
public static ValueTask<T?> GetOrAddAsync<T>(this ICache<T> cache, CacheKey key, Func<CancellationToken, ValueTask<AppEntry<T>>> fetch, CancellationToken ct = default) =>
    cache.GetOrAddWithExpirationAsync(key, async c => ToGeneratedValue(await fetch(c)), ct);
```

A wrapper that takes state or reads before it calls `GetOrAdd` is re-implementing the member it calls.
