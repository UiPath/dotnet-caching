# Resilience

Every reliability knob the library ships. Local single-flight is on by default for the
`InMemoryRedis` and `InMemory` providers (`LocalSingleFlightEnabled = true`), and so are the timeout, retry
and circuit breaker around Redis calls. Everything else on this page is opt-in via `CachePolicy` or explicit
builder extensions: distributed lock, rehydration, fail-safe, jitter and named policies. If you are hitting Redis under load, single-flight and
rehydration will move latency more than any other change.

## Stampede protection

Two layers:

- Single-flight (`LocalSingleFlightEnabled`) runs one generator per cache key in the process: the first
  caller runs the generator and the others join it. It is on by default for the `InMemoryRedis` and
  `InMemory` providers. Disable it with `LocalSingleFlightEnabled: false`. `LocalSingleFlightTimeout` is how long
  a conditional add (`TryAddAsync`) waits for a run that holds its key.
  When the generator ends in an `OperationCanceledException` that a joined caller did not ask for, that
  caller joins the next run or runs its own generator, at most twice. A cancellation whose inner exception
  is a `TimeoutException`, as `HttpClient` throws on its timeout, is a failure and reaches every caller.
- The distributed lock (`IDistributedLock`, default implementation `RedisDistributedLock`) gives
  cross-node single-flight via Redis `SET NX`. It is off by default. `AddInMemoryRedis()` registers
  the implementation, so the only opt-in is `DistributedLockEnabled: true`
  on the provider options (or in a `CachePolicy.Lock` block).

The `InMemory` provider always uses a no-op distributed lock, so its lock options do nothing.
Cross-node single-flight needs the `InMemoryRedis` provider.
`.AddRedisDistributedLock()` only registers `IDistributedLock` for code that injects it directly.
`CachingBuilder.Complete()` falls back to `NullDistributedLock` when no real implementation was registered.

When both are enabled, `MultilayerCache.GetOrAddAsync` takes the key's run first (cheap),
and the caller that runs the generator takes the distributed lock, reading again under it. A failure to acquire the distributed
lock degrades to thundering-herd (per-node single-flight only) rather than stalling.

Minimum enablement (appsettings):

```jsonc
"Caching": {
  "InMemoryRedis": {
    "DistributedLockEnabled": true   // RedisDistributedLock is already registered by AddInMemoryRedis()
  }
}
```

Full configuration (appsettings):

```jsonc
"Caching": {
  "InMemoryRedis": {
    "LocalSingleFlightEnabled": true,                  // default true
    "LocalSingleFlightTimeout": "0:00:00.500",
    "DistributedLockEnabled": true,            // opt in
    "DistributedLockTimeout": "0:00:00.500",   // wait at most 500ms for the Redis lock
    "DistributedLockExpiry": "0:00:05"         // Redis lock TTL. Size it to at least the P99 generator runtime so the lock never expires mid-factory. RehydrationCoordinator overlays this with the run timeout + cooldown for rehydrate-only locks.
  },
  "DistributedLockPollInterval": "0:00:00.050",     // initial retry interval
  "DistributedLockMaxPollInterval": "0:00:00.500"   // max backoff
}
```

### Distributed lock retry semantics

When a distributed lock is contended, `RedisDistributedLock` retries with exponential
backoff starting at `DistributedLockPollInterval` (default 50ms). After each failed acquire
the interval doubles: 50ms, 100ms, 200ms, 400ms, then 500ms (capped at
`DistributedLockMaxPollInterval`, default 500ms).

Each sleep is jittered by multiplying the interval by a random factor in [0.8, 1.2], i.e.
±20%, so concurrent waiters on different nodes desynchronize instead of retrying
in lockstep. For example, a 100ms interval becomes anywhere from 80ms to 120ms.

A remaining-wait clamp on each sleep keeps any single delay within the
overall `DistributedLockTimeout` budget. Once the remaining wait drops below the next
computed interval, the clamp substitutes the remaining budget. That limits the
retry loop to roughly one more attempt before timing out. Setting
`DistributedLockPollInterval` larger than `DistributedLockTimeout` therefore reduces the
whole acquire loop to a single attempt.

## Rehydration

Refresh an entry in the background before it physically expires, so foreground callers never
block on a miss. To let the source confirm that the existing value is unchanged, use
[conditional refresh with `GetOrAddAsync`](choosing-a-get-or-add-overload.md#conditional-refresh-with-getoraddasync).

Enable via `CachePolicy.RehydrateEnabled: true` plus `Rehydrate: { ... }`:

```jsonc
"Policies": {
  "MyApp.Models.Order": {
    "DistributedExpiration": "0:10:00",   // 10-minute hard TTL
    "RehydrateEnabled": true,
    "Rehydrate": {
      "Threshold": 0.75,                  // refresh after 7.5 minutes
      "BaseCooldown": "0:00:05",          // wait 5s between failed refreshes
      "MaxCooldown": "0:05:00",
      "TimeoutFraction": 0.5,             // background factory gets 5 minutes
      "Name": "orders"                    // telemetry profile dimension
    }
  }
}
```

A worked example for the caller:

```csharp
public class OrderService(ICache<Order> cache, IOrderRepository repo)
{
    // The named policy resolves by typeof(T).FullName = "MyApp.Models.Order".
    // RehydrateEnabled + Rehydrate are pulled from appsettings; the caller doesn't see them.
    public ValueTask<Order?> GetAsync(int orderId, CancellationToken token) =>
        cache.GetOrAddAsync(
            orderId,
            ct => repo.LoadAsync(orderId, ct),
            token: token);
}
```

When the distributed lock cannot be acquired, the foreground caller serves the still-live entry
from the cache and rehydration is skipped this cycle. The lock cannot be acquired when another
node is already rehydrating this key, when its cooldown is still active, or when the lock backend
is unavailable. The next call past the soft-TTL threshold retries.
Backend failures stay visible through the `uipath.caching.distributedlock.unavailable`
telemetry event.

`Rehydrate.BaseCooldown` doubles after each failure up to `MaxCooldown`.
The `RehydrationCoordinator` enforces the cooldown through the distributed lock's TTL.
The TTL is the run timeout plus the key's own cooldown. The run timeout is the factory timeout
plus the budget of the distributed-tier read (see [The Name field](#the-name-field)).
A failed rehydrate on node A therefore does not immediately retry from node B.
`AddInMemoryRedis()` registers `RedisDistributedLock`, so a layered cache with a Redis distributed tier already enforces the cooldown across nodes.
When no `IDistributedLock` is registered (for example with only the in-memory provider), `NullDistributedLock`
is the fallback and cooldown enforcement does not apply. Rehydration can then fire per node on every hit
past the threshold, subject only to per-node single-flight. Single-node setups
are fine with the null lock.

### Threshold math

`Threshold` is a fraction in (0, 1] of the entry's full `DistributedExpiration` lifetime.
The `RehydrationCoordinator` computes the elapsed fraction as
`(duration - remaining) / duration`: once that fraction reaches or exceeds `Threshold`,
rehydration is eligible to fire.

With `DistributedExpiration: 10m` and `Threshold: 0.75`, the soft-TTL trigger fires once
7.5 minutes have elapsed and 2.5 minutes remain. The background factory runs under a timeout
equal to `TimeoutFraction * duration`, floored at 1 second. For the example above,
`0.5 * 600s = 300s`, so the background factory gets 5 minutes. The 1-second floor gives
very short-TTL entries (under 2s) a full second for their background factory, so the timeout
never rounds down to zero.

Before it runs the factory, a node that wins the lock reads the key from the distributed tier
and adopts a copy another node already refreshed. The built-in Redis caches take the value and
its remaining lifetime from that read as one snapshot, in one read-only script on the primary.
Before Redis 7, with scripts off, and for a hash cache, they use a transaction. That read has its own budget, a quarter
of the factory timeout and at most 2 seconds. The run timeout adds this budget on top of the
factory timeout, so a slow distributed tier never takes the factory's time. A read that outlasts
its budget is abandoned and the factory runs.

### The Name field

The `Name` field on `RehydrateOptions` surfaces on telemetry as the `profile` dimension
across all rehydrate events:

- `uipath.caching.rehydrate.triggered`: rehydration has started for a key.
- `uipath.caching.rehydrate.succeeded`: the factory completed and the new value was stored. A batch that adopted some of its keys adds an `adopted` tag with their count.
- `uipath.caching.rehydrate.adopted`: the distributed tier already held a copy not yet past the threshold for every key, and each was kept locally, so the factory did not run. A copy that could not be kept, because the key changed while it was read, is generated instead. Each rehydration does one distributed-tier read first, which counts in the Redis read metrics.
- `uipath.caching.rehydrate.failed`: the factory threw an exception. In a batch that adopted some keys, only the generated keys count as failed and keep their cooldown. The event carries the `adopted` tag.
- `uipath.caching.rehydrate.timed_out`: the run exceeded `TimeoutFraction * duration` (at least 1 second) plus the read budget. It carries the `adopted` tag when a batch had adopted some keys.
- `uipath.caching.rehydrate.adopt_read_failed`: the distributed-tier read before the factory failed (`reason` = `error`, including a Redis error the plain read would have answered as a miss) or outlasted its budget (`reason` = `timeout`), so the factory ran instead.
- `uipath.caching.rehydrate.deduped`: a concurrent rehydration was already in flight, so this one was skipped.

If several typed caches share the same `RehydrateOptions` block, for example via
`DefaultCachePolicy`, give them a common `Name` to group their rehydrate activity
in dashboards and alerts as a single operational profile. Leave `Name` null for caches where
per-type telemetry granularity is more useful than cross-type grouping.

## Jitter

`CachePolicy.JitterMaxDuration` adds a uniform random `[0, max)` delay to the distributed-tier expiration
at write time. It spreads cluster-wide expirations after bulk writes (deploy warm-up, batch
import).

Enablement takes one line per policy:

```jsonc
"Policies": {
  "MyApp.Models.Catalog": {
    "DistributedExpiration": "0:10:00",
    "JitterMaxDuration": "0:00:30"   // up to 30s added to each write's distributed-tier TTL
  }
}
```

`SetAsync(KeyValuePair[])` does one jitter draw per call, so the
jittered TTL is shared across the batch. This still spreads expirations across nodes
(different nodes pick different draws), but does not vary within one batch. If you need
per-key variance within a batch, call `SetAsync(key, value, expiration)` one key at a time.

In the typical case where `LocalMaxExpiration ≤ DistributedExpiration`, jitter applies to the distributed tier only. If the local cap is configured longer than the distributed expiration,
the distributed entry's jittered absolute expiration flows through to the in-memory entry's absolute
expiration. That happens per node only, so there is no cluster-sync concern. A `JitterMaxDuration` larger than
`DistributedExpiration` is accepted but produces widely skewed TTLs. Pick a value smaller
than the typical lifetime.

Caller-supplied expirations bypass jitter. Passing an explicit `expiration:` argument to
`SetAsync` / `GetOrAddAsync` / `RefreshAsync` uses that value exactly, on the rehydrate write
too; jitter only applies when the resolved expiration comes from
`CachePolicy.DistributedExpiration` or the provider default. The rehydrate threshold is
measured against the configured lifetime, never the jittered one, so a hit crosses it at the
same point on every read.

## Named policies

`CacheOptions.Policies` is a `Dictionary<string, CachePolicy>` keyed by name. Each
`ICache<T>` / `IHashCache<T>` binds a policy at construction; the default name is
`typeof(T).FullName`.

A named policy in `Policies["MyApp.Models.Order"]` is consulted first;
fields it leaves `null` inherit from `DefaultCachePolicy`; fields still `null` inherit from
the cache instance's effective default. That default is the provider-specific options
(`IMultilayerCacheOptions.LocalMaxExpiration`, `DefaultExpiration`, the lock fields) merged
field by field with `CacheOptions.DefaultCachePolicy`. Provider settings win per field, and the
user's `DefaultCachePolicy` fills gaps. For lock fields, `MultilayerCache` also applies
hardcoded fallbacks (`500ms` lock timeouts, `5s` distributed-lock expiry) so every cache has
a fully resolved lock at startup.

```jsonc
"Policies": {
  "MyApp.Models.Order": {
    "DistributedExpiration": "0:10:00",
    "RehydrateEnabled": true
    // LocalExpiration omitted: inherits from DefaultCachePolicy,
    // then from InMemoryRedis.LocalMaxExpiration
  }
},
"DefaultCachePolicy": {
  "LocalExpiration": "0:01:00",
  "FactoryTimeout": "0:00:02"
}
```

The `expiration:` argument on `GetOrAddAsync` / `SetAsync` /
`RefreshAsync` always wins over `DistributedExpiration`. Use it when one call site needs a
different lifetime than the cache's policy default, for example a long-lived precompute and a
short-lived live read on the same cache.

```csharp
// Uses policy DistributedExpiration (10 min), the typical case.
await cache.SetAsync(key, value, token);

// Overrides the policy for this one write.
await cache.SetAsync(key, value, expiration: TimeSpan.FromHours(1), token);
```

`Lock` merges field by field against
`DefaultCachePolicy.Lock`, so a named policy can override `LocalSingleFlightEnabled` while inheriting
the rest. `Rehydrate` is whole-object: a named policy that sets `Rehydrate` replaces the
default's `Rehydrate` entirely. To override a single rehydrate field, redeclare the whole
`RehydrateOptions` block.

### Practical example: per-entity TTL with shared lock settings

```jsonc
"Caching": {
  "DefaultCachePolicy": {
    "LocalExpiration": "0:01:00",
    "FactoryTimeout": "0:00:02",
    "Lock": {
      "DistributedLockEnabled": true,
      "DistributedLockTimeout": "0:00:00.500"
    }
  },
  "Policies": {
    "MyApp.Models.Order": {
      "DistributedExpiration": "0:10:00",
      "RehydrateEnabled": true,
      "Rehydrate": {
        "Threshold": 0.75,
        "BaseCooldown": "0:00:05",
        "MaxCooldown": "0:05:00",
        "TimeoutFraction": 0.5,
        "Name": "orders"
      }
      // Lock omitted: inherits DistributedLockEnabled: true from DefaultCachePolicy.Lock
    },
    "MyApp.Models.Catalog": {
      "DistributedExpiration": "0:30:00",
      "JitterMaxDuration": "0:01:00"
      // Lock omitted: same inheritance
    }
  }
}
```

In this example both `Order` and `Catalog` inherit the same distributed-lock settings from
`DefaultCachePolicy.Lock`. `Order` adds rehydration; `Catalog` adds jitter. Neither
redeclares `LocalExpiration` or `FactoryTimeout`, so those also inherit.

## Timeout, retry and circuit breaker

`AddCaching` puts a `read` and a `write` pipeline around the Redis operations of the cache providers. Each
attempt has a timeout, a failed attempt is retried where that is safe (see
[Retries and non-idempotent operations](#retries-and-non-idempotent-operations)), and a circuit breaker stops calling a Redis that fails.
A local-tier hit returns before any pipeline runs.
Destructive pops in `UiPath.Caching.Queue` use their own pipeline instead (see below). Three
implementations exist, and the application uses exactly one:

| Implementation | When it is used |
|---|---|
| Built in | By default, with no package and no call. A call that succeeds at once allocates nothing. |
| `UiPath.Caching.Polly` | When the builder calls `.AddResilienceStrategies()`. Needed for named pipelines and for a Polly strategy chain you change. |
| Your own | When you register an `IResiliencePipelineProvider`, before or after `AddCaching`. After it, use `AddSingleton` or `Replace`: `TryAddSingleton` finds the built-in one already registered and adds nothing. The library adds nothing around your provider. |

The built-in one and the Polly package read the same `Caching:ResiliencePolicies` section, with the same
defaults. The options type is `ResilienceOptions` for the built-in one and `ResiliencePoliciesOptions` for the package:

| Property | Default | Notes |
|---|---|---|
| `Enabled` | `true` | Master switch. `false` runs each call with no timeout, retry or breaker. |
| `DurationOfBreak` | `10s` | Circuit-breaker open duration. |
| `ExceptionsAllowedBeforeBreaking` | `200` | Minimum calls in the 30 s sampling window before the breaker can trip at a 10% failure rate. |
| `RequestTimeout` | `1s` | Timeout of each attempt of a read. A write is not cut short: it ends with the reply or with the client's own timeout. |
| `RetryCount` | `1` | Retries before failing the op. The built-in pipeline repeats a write only in the cases below. |
| `TelemetryEnabled` | `true` | Emit an event on `ICachingTelemetryProvider` for each retry, timeout, circuit change and fallback. |
| `RethrowCircuitBreakerExceptions` | `false` | When `true`, the pipeline throws `CircuitOpenException` (`BrokenCircuitException` with the Polly package) while the circuit is open instead of answering with the default value. The caches catch it like any failed Redis call, so it reaches only code that runs the pipeline itself. |

A `RequestTimeout` above zero has to be between 10 ms and 1 day, and the `DurationOfBreak` of a breaker that is on
between 500 ms and 1 day. The built-in pipeline refuses other values with an `OptionsValidationException` when the
provider is first resolved. The Polly package throws a `ValidationException` when it builds a pipeline.

See [reference/settings.md](../reference/settings.md) for the full reference.

### Changing the settings from code

A value set in code wins over the section and the defaults, wherever the call stands:

```csharp
builder.Services.Configure<ResilienceOptions>(o => o.RetryCount = 3);   // built in
```

`ResilienceOptions` is in `UiPath.Caching.Policies`. With the Polly package, pass the callback to
`AddResilienceStrategies(o => ...)` instead.

### Named caching stacks

A [named stack](../recipes/second-redis-connection.md) takes the application's resolved `ResilienceOptions`, so a value
set in code, `Enabled = false` included, reaches it. The stack builds its own pipeline from them, so an outage of one Redis does
not open the circuits of the other. The stack's own `ResiliencePolicies` section, when it reads another section than the
application, and `Configure<ResilienceOptions>` in its chain win over the application's values.

When the application registers its own `IResiliencePipelineProvider` or calls `AddResilienceStrategies`, the stack uses that same
provider instance, circuits included. For circuits of its own, call `AddResilienceStrategies` or register a provider in the stack's
chain, or give the stack settings of its own.

The stacks of the [router](router.md) are different: they always run the built-in pipeline, with the application's `ResilienceOptions`,
also when the application registers a provider or uses the Polly package. They read the same `ResiliencePolicies` section as the
package, but not the values passed to `AddResilienceStrategies(o => ...)`: set those with `Configure<ResilienceOptions>` too. The router needs its rule that a write is not
repeated after a client timeout: such a repeat could undo what another node stored since.

### Turning it off

Set `Enabled` to `false`, in configuration or in code. Every call then goes straight to the Redis client:

```jsonc
"Caching": { "ResiliencePolicies": { "Enabled": false } }
```

```csharp
builder.Services.Configure<ResilienceOptions>(o => o.Enabled = false);
```

Before 4.0.0 an application without the Polly package had no pipeline. From 4.0.0 on it gets a 1 s timeout per
attempt of a read, 1 retry and a circuit breaker.

### Built in or Polly

Both answer a read the same way: the same attempts, delays, time limit, breaker decisions and fallback. They differ in these points:

- The built-in pipeline repeats a write only when that is safe, as the next section says. The `write` pipeline of the Polly package
  repeats a write after any failure, a client timeout included.
- A read that reaches `RequestTimeout` throws `TimeoutException` from the built-in pipeline and
  `TimeoutRejectedException` from Polly.
- An open circuit does not stop a delete or a topic event in the built-in pipeline. Polly drops them like any other write.
- An open circuit with `RethrowCircuitBreakerExceptions` throws `CircuitOpenException` from the built-in
  pipeline and `BrokenCircuitException` from Polly. The inner exception of the first is the last failure counted.
- The built-in pipeline reports the events `uipath.caching.resilience.retried`, `timed_out`, `circuit_opened`,
  `circuit_half_opened`, `circuit_closed` and `fallback`, with a `pipeline` tag. Polly reports its own events.
- `fallback` has a metric `count`, the calls the open circuit answered with the default value. The built-in pipeline reports the
  first such call at once and the others together when the circuit closes or opens again, in the log and as an event. Polly
  logs each one.
- The built-in provider knows only `read` and `write`. Any other name gets no pipeline.
- A write of a cache or a hash cache starts no timer in the built-in pipeline, and its commands see the caller's token
  alone. Polly cancels the token of a write at `RequestTimeout`, which ends a write of several commands between two of them.
  A write that starts before the first connection to Redis is up therefore waits as long as its caller in the built-in pipeline, and
  fails at `RequestTimeout` with Polly.
- The built-in pipeline starts the timer of an attempt and listens to the caller's token once the callback has returned a
  call that is still running. A callback that blocks its thread before it returns is not cut short. Polly does both before it
  calls the callback.
- After a break, only the test call closes or reopens the circuit of the built-in pipeline. With Polly, a call that started
  before the circuit opened does so too when it ends.
- The built-in pipeline keeps one circuit for each result type and fallback value, for up to 32 fallback values of a type.
  The values past that share one circuit, so pass the same fallback value on every call.

### Retries and non-idempotent operations

`RetryCount` defaults to `1`. A read is retried after any failure except the per-attempt `RequestTimeout`, whose
command is still in flight, and a cancellation the caller asked for.

A write whose reply never came may have run. Sending it again later can overwrite a value another node stored in between, or
add an item a consumer already popped. The built-in pipeline therefore decides by what is known of the failed attempt:

| What happened | Writes the built-in pipeline repeats |
|---|---|
| The command never ran: it was not sent, or the server refused it (`LOADING`, `READONLY`, `OOM`, a missing permission) | Every write |
| The client timed out after it sent the command | None. The connection is alive and the server most likely runs the command. |
| The connection was lost after the command may have been sent | Only writes that leave the same value when they run twice |

The writes in the last row are `SET`, deletes, expiry changes, a hash write that replaces the whole key, and the slot
transactions of the many-key calls, which hold only `SET` and `DEL`. Without the repeat, a lost delete would leave the old value until its
TTL. The repeat still has a small risk: a `SET` sent again after a lost connection can overwrite what another node stored
in between.

The first repeat follows at once, and with `FailFastBacklogPolicy` (the default) a command sent before the client has reconnected
fails instead of waiting. With one retry, a write that lost its connection can therefore still fail and be lost.

These are never repeated once they may have run: `SADD`, `SREM`, `SPOP` and the delete of a set cache's key, the entries of a stream topic and the
messages of a Pub/Sub topic, and every write whose answer depends on what the key held: `SET NX` and fills
(`TryAddAsync`, `TryFillAsync`, the write after a `GetOrAddAsync` miss), compare-and-set and compare-and-delete scripts
(`SetIfChangedAsync`), a hash write that merges fields, the fill of a hash, a change of a hash's metadata, by a refresh or on its own, conditional
hash writes, hash writes that count a version, as those of the `InMemoryRedis` hash cache do, and the rewrite of a stored value into
another format. A merge whose fields landed in part, because a later chunk or its expiry was refused, is not repeated either. A repeat of one of
these would answer for the first attempt's own write: a fill would report the key as held by another node. Such a call fails, returns its empty or default result, and logs the exception. A lost broadcast
leaves a peer's local copy in place until its `LocalExpiration`.

With the Polly package, `write` repeats all of these after any failure. Set `RetryCount` to `0` for `write` there if a
repeated write is worse than a lost one.

`SPOP` returns what it removes, so a repeat after a lost reply pops other members, and the first ones are gone.
The set cache resolves a separate pipeline for its pops via `IResiliencePipelineProvider.Get(RedisSetCacheOptions.ResilienceKeyName)`.
Register your own pipeline for that name, with the Polly package or a provider of your own, and point the set cache at it.
Do not point it at the `write` pipeline of the Polly package, which repeats a pop after any failure. The built-in `write`
repeats a pop only when it never ran. The `read` pipeline is refused, since it
abandons a call at its timeout and an abandoned `SPOP` loses what it popped:

```csharp
builder
    .AddResilienceStrategies()
    .AddResiliencePipeline("set-pop", o => o.RetryCount = 0)   // timeout + breaker + fallback, no retry
    .AddQueueRedis(o => o.ResilienceKeyName = "set-pop");
```

If `ResilienceKeyName` is left null or empty (the default), or names a pipeline that was never
registered, `Get` returns the no-op `EmptyResiliencePipeline`. `SPOP` then runs raw, with no retry,
circuit-breaker or timeout. This is the safe default for non-idempotent commands. On a transient
failure the op fails (returning the empty or default result) rather than risk popping members that
are never returned to any caller, so `PopAsync` is at-most-once. The idempotent read and write
operations continue to use the predefined `Read` and `Write` pipelines.

### Registering your own pipelines

Named pipelines need the `UiPath.Caching.Polly` package. `AddResiliencePipeline(name, configure)` registers a named pipeline built from its own
`ResiliencePoliciesOptions`. The `name` is the scope you pass to `IResiliencePipelineProvider.Get(name)`.
`AddResilienceStrategies` predefines `ResiliencePipelineNames.Read` and `ResiliencePipelineNames.Write`
from the base configuration; you can add new names or retune the built-ins (named options compose, so
the last `configure` for a name wins per field):

```csharp
builder
    .AddResilienceStrategies(o => o.RetryCount = 1)            // base config for read + write
    .AddResiliencePipeline(ResiliencePipelineNames.Write, o => o.RetryCount = 3)  // retune write
    .AddResiliencePipeline("bulk-import", o =>                 // a brand-new pipeline
    {
        o.RequestTimeout = TimeSpan.FromSeconds(10);
        o.RetryCount = 0;
    });
```

Only registered names resolve to a real pipeline. `Get` on any other name is a no-op. `Enabled = false` on
`AddResilienceStrategies` turns off `read` and `write` only: a pipeline of another name has its own `Enabled`. To take full
control of the Polly strategy chain (beyond what `ResiliencePoliciesOptions` exposes), subclass
`ResiliencePipelineFactory`, override `Create` or `GetBuilder`, and register your subclass as the
`ResiliencePipelineFactory` service after `AddResilienceStrategies`. The provider resolves the
concrete `ResiliencePipelineFactory` type. The base builder adds the fallback only together with its own breaker, so
an override that adds a breaker while `DurationOfBreak` is zero must add its own fallback.

### When the breaker trips

The breaker is a failure-rate breaker. It opens when a 30 s sampling window holds at least
`ExceptionsAllowedBeforeBreaking` calls and 10% or more of them failed. It stays open for
`DurationOfBreak`, then lets one call through: a success closes it, a failure opens it again
for another `DurationOfBreak`. Each pipeline (read, write) has its own breaker per process.

`ExceptionsAllowedBeforeBreaking` is therefore a minimum call count, not a failure count. A
process that never makes that many Redis calls in 30 s never trips, however many of them
fail. Tune it to your traffic per process:

- The default of 200 trips on a process doing about 7 calls a second or more. It ignores the
  short failure bursts of a rollout or a failover, which rarely reach that volume at 10%.
- Raise it when a process's normal failure rate sits near 10% at low volume and the breaker
  trips without a Redis problem.
- Lower it for a low-volume process whose callers cannot afford a 1 s timeout per call while
  Redis is down. Below about 100, a brief burst of failures starts to open it.

`DurationOfBreak` trades origin load for latency. While the breaker is open, reads that would
have succeeded become misses too, so each second open adds loads on the source of truth.
A short break recovers within seconds once Redis is back and costs one test call per break
per process during a long outage.

### What happens when the circuit is open

When the circuit is open, every Redis read returns `null`, or the equivalent empty result for the operation type,
as if it were a cache miss. The local tier still serves its hits, because a local hit returns before
any Redis call. For everything else, the caller's `GetOrAddAsync` factory runs against the source of
truth for the duration of the open period.

Values are not written either: `SetAsync` returns `false`, and nothing sends the value again later. The value Redis held before
stays there, and reads return it once the circuit closes, until its TTL ends or a later write replaces it.

Deletes are still sent with the built-in pipeline, since one that is not sent leaves the old value until its TTL. This covers `RemoveAsync`
of string, hash and set caches, `RemoveIfFieldEqualsAsync`, the removal of hash fields, hash metadata and set items, the removal of a value the cache cannot read, and a write
that ends as a delete, such as `SetAsync` of a null with `CacheNullValues` off or a hash write past its deadline. A many-key write that also deletes a key is sent whole for that key's slot. A delete sent while Redis is down
waits for the client and can still fail. The events of a stream or Pub/Sub topic are sent too, since other nodes drop their local copies by them. Where an old value is not acceptable, check the result of the string or hash
cache's `RemoveAsync`: `false` means the delete was not confirmed.

The Polly package and a provider of your own apply their own rules to a delete. The Polly package drops it while the circuit is open.

Your service keeps functioning at the cost of elevated source-of-truth load. The
distributed tier stops absorbing traffic until the breaker resets after `DurationOfBreak`. Once
the breaker enters half-open and a probe succeeds, normal caching resumes.

`RethrowCircuitBreakerExceptions: true` makes the pipeline throw `CircuitOpenException` (`BrokenCircuitException` with the Polly
package) instead of answering with the default value. The caches treat it like any failed Redis call: they log it and return the empty
result, so callers of a cache do not see it. It is for code that gets a pipeline from `IResiliencePipelineProvider` and runs its own
commands through it.

### Settings example

```jsonc
"Caching": {
  "ResiliencePolicies": {
    "Enabled": true,
    "DurationOfBreak": "0:00:10",
    "ExceptionsAllowedBeforeBreaking": 200,
    "RequestTimeout": "0:00:01",
    "RetryCount": 1,
    "TelemetryEnabled": true,
    "RethrowCircuitBreakerExceptions": false
  }
}
```

## Redis connection self-healing

`RedisConnector` owns one `ConnectionMultiplexer` and lets StackExchange.Redis reconnect on its
own. Four watchdogs cover the cases where that is not enough. Hang detection, planned maintenance
and stale endpoint detection end in `IRedisConnector.ForceReconnect()`, which builds a fresh
multiplexer, swaps it in, and closes the old one (`Redis.ForcedReconnect` event, `OnReconnected`
raised). Announced maintenance does not reconnect by itself.

| Watchdog | Trigger | Settings |
|---|---|---|
| Hang detection | More than 100 commands awaiting a reply on the primary with no read or write for `LastWrite/ReadIntervalThresholdMilliseconds` | `EnableHangDetection`, `HangDetectionDueTime`, `HangDetectionPeriod` |
| Planned maintenance | `NodeMaintenanceStarting` on the `AzureRedisEvents` channel; probes with a write every second for 10 minutes and reconnects on failure | `PlannedMaintenanceEnabled` |
| Announced maintenance | RESP3 push notifications on the command connection, from Redis Enterprise and Redis Cloud (Azure Managed Redis once its rollout lands); opens a health window while the client relaxes timeouts and hands the connection off | `PlannedMaintenanceEnabled`, `MaintenanceNotifications` |
| Stale endpoint detection | A topology-discovered node has been disconnected for `StaleEndpointThreshold` and is no longer in the cluster topology the client refreshes | `EnableStaleEndpointDetection`, `StaleEndpointThreshold`, `StaleEndpointScanInterval` |

Stale endpoints are the clustered-cache failure mode. StackExchange.Redis discovers the
node addresses behind the endpoint you configure and then never forgets one. A provider can replace a node.
For example, an Azure Managed Redis patch creates new VMs, migrates the shards, and deletes
the old ones. The retired address then stays in the multiplexer and is retried on the reconnect
policy forever, logging `It was not possible to connect to the redis server(s) <ip:port>` at
`Error` every few seconds. Commands still flow to the surviving nodes, so nothing else trips.

The scan only judges endpoints the multiplexer discovered (never the ones in your connection
string), only after they have been down for the threshold, and only when the cluster topology
confirms the node is gone. A reconfiguration the client reports through `ConfigurationChanged`
makes a departure visible. A node restoring, or a `MOVED` naming a node the client does not know, are two examples. So the scan also runs five seconds after the last of a burst,
judging every down endpoint without waiting out the threshold or a recent member confirmation.
A change stays pending until a scan actually judges it, so a change the scheduled scan could not run is taken by the next interval's scan.
The scan's own membership refresh reconfigures too, so a change reported within one scan interval of that refresh is not taken as news.
`HashSlotMoved` is not used. It fires once per slot, and a node still migrating slots is still a
member.

The membership check re-runs the client's own connection handshake
(`IConnectionMultiplexer.ConfigureAsync`) and reads the `ClusterConfiguration` it records on the
configured endpoints, the only ones that handshake refreshes. The configuration counts only if the
refresh replaced it, since a landed re-read installs a new instance. If it did not, or the refresh
was skipped because another reconfiguration was running, or no configured endpoint is connected,
the scan judges nothing and tries again next interval. That handshake issues `CLUSTER NODES` as an
internal call, so the scan works under the default `allowAdmin=false` and needs no permission
beyond what StackExchange.Redis already needs to run against a cluster.

A node the cluster still lists as reachable is left alone. A node the cluster has flagged `fail` is treated like a departed
one: the client drops such nodes from the topology it exposes and from the endpoints it dials, so
a rebuilt connection would not retry it either. A down node the topology confirms as a member is
unreachable from this client but healthy in the cluster. The scan asks about it again only once per
`StaleEndpointThreshold`, and its first confirmation emits one `Redis.StaleEndpointStillAMember`
event naming the endpoints, so the condition is visible without a topology refresh every interval.

When the refresh itself throws (a handshake that never completes, say), the exception is tracked
and the scan backs off, doubling the intervals it skips up to an hour. A persistent fault then yields
a handful of tracked exceptions a day rather than one per interval.
When a refreshed node reports no cluster configuration (a non-cluster server, or a Redis user
that may not run `CLUSTER NODES`), membership can never be judged. After three consecutive such
refreshes, so that a single lost topology reply is retried instead, the scan emits one
`Redis.StaleEndpointScanDisabled` event and stops for the lifetime of the connector, rather than
reporting the same failure every interval.

Maintenance events reach the library by two routes, and the route decides what it does about them.
Both arrive on the connection carrying your commands.
Planned maintenance opens no connection of its own, so the rebuild above carries its subscription along.

Azure Cache for Redis Basic, Standard and Premium publish on the `AzureRedisEvents` pub/sub
channel. The server announces that a node is going away but hands nothing off, so
`NodeMaintenanceStarting` starts the probe loop above: write every second for ten minutes, and
force a reconnect when a write fails.

Redis Enterprise and Redis Cloud instead send RESP3 push notifications on the connection carrying
your commands, and none of them publish `AzureRedisEvents`. The client acts on these itself:
it relaxes timeouts, re-reads topology and moves off a departing endpoint. This library therefore records
them and leaves the recovery alone, because probing force-reconnects on a failed write, which would fight
the handoff. It opens a maintenance window instead, so health reporting does not call the handoff a
fault while it is in progress. Azure Managed Redis (`*.redis.azure.net`) is recognised as a
provider but nothing turns the request on for it, so `MaintenanceNotifications` below is what asks.

A notification can arrive more than once. Azure's is a broadcast a retiring connection still
forwards alongside its replacement, and a push frame is replayed to a connection that reconnects,
which the client collapses only within the multiplexer that received it. So a copy matching one seen in the last 30
seconds is dropped. The match is keyed on the notification's own identity (the fields parsed from Azure's
payload, or a push frame's type and sequence id) and measured on timestamps rather than the wall
clock. Two kinds are never collapsed, because a duplicate costs less than a loss. The first is a frame whose sequence
could not be read, reported as zero and told apart from a genuine zero by the `seq=?` in its
description. The second is a source this library does not model, whose payload carries no uniqueness
contract.

One asymmetry remains. Only a `MOVING` is tied to a connection generation: the one carrying
commands or the one about to, since a rebuild subscribes the replacement before publishing it and
the server never replays a `MOVING`.

A window lasts as long as the server announced, clamped to the range the client relaxes its own
timeouts over (`maintRelaxedTimeout` to `maintRelaxedWindowMax`). A completion hands over to
`maintPostEventRelaxed` rather than closing at once, because the client keeps treating failures as
maintenance for that tail. Health reporting therefore stays quiet for exactly as long as the client
stays patient, and follows those settings if you change them.
The clamp matters because durations of a couple of seconds have been observed, which is not long
enough to cover a reconnect, and a client that trusted one would stop being patient exactly when
it mattered. Each operation is tracked by family, so a `MIGRATED` closes the migration it started and not a
failover still in flight. `MOVING` has no completion at all and can only lapse.

The push route is opt-in. Set `MaintenanceNotifications` to `Auto` to ask for it and connect
normally if the server does not offer it. Set it to `Required` to refuse a connection that will not
deliver them, which proves the feature is live in staging.

`Auto` is the safe default everywhere. On a server that does not emit these notifications (Redis Open Source,
Valkey, and Azure Managed Redis until its rollout lands), the opt-in is simply refused and the
connection carries on. `Required` on such a server rejects the connection, so keep it to
environments where you know the server emits them. It needs RESP3, which is
negotiated by default. Forcing RESP2, or a `DefaultVersion` below 6.0, takes RESP3 away. Under
`Auto` that disables the notifications silently, while `Required` rejects the connection
outright, which is the other reason to reach for it in staging.

A handoff surfaces as a `ConnectionFailed` event with
`ConnectionFailureType.MaintenanceHandoff`. It is tracked as `Redis.MaintenanceHandoff` rather
than `Redis.ConnectionFailed`, so planned maintenance does not raise a failure alert. It is
still raised to subscribers of `OnConnectionFailed`, because the connection did drop.

A connection recycled by `ReauthenticateAsync` to pick up new credentials is treated the same way: it is
tracked as `Redis.Reauthentication` and still raised to subscribers.

### Don't roll your own

If you are reaching for `IRedisConnector.Database` directly, for example for a manual `StringSet` plus JSON,
a manual `StringIncrement`-based latch, or a manual counter-based throttle, see
[recipes/avoid-raw-iredisconnector.md](../recipes/avoid-raw-iredisconnector.md). The
supported alternatives are `ICache<T>`, `IDistributedLock`, and `CachePolicy`.

## Fail-safe

Single-flight and rehydration keep a value fresh while its source answers. Fail-safe covers the
moment it does not. Once an entry has expired in both tiers and the `GetOrAdd` generator throws (or
runs past a soft timeout), the cache returns the value this node last held for the key instead of
failing or waiting. It is off by default. Turn it on per policy. It works on the `InMemoryRedis` and
`InMemory` providers. With `FailSafeDistributedEnabled` a value also stays in Redis past its expiry.
A layered node can use that copy when it holds nothing locally, and a Redis-only single-key call
can use it after its generator fails
([Fail-safe from the Redis copy](#fail-safe-from-the-redis-copy)).

```jsonc
"Caching": {
  "Policies": {
    "request-routing-cache": {
      "FailSafeEnabled": true,
      "FailSafeMaxStaleAge": "1.00:00:00",   // default 1 day, counted from the local expiry
      "FailSafeCooldown": "0:00:30",         // default 30 s
      "FailSafeTimeout": "0:00:02",          // soft timeout; default none (wait)
      "FailSafeDistributedReadTimeout": "0:00:00.5", // soft timeout of the Redis read; default none (wait)
      "FactoryTimeout": "0:00:10"            // hard timeout; cancels the generator
    }
  }
}
```

How it behaves:

- It acts only on a `GetOrAdd` miss that reaches the generator: the local copy is gone and
  the Redis read missed (or Redis is down and the local tier is served). The generator runs first as
  always; fail-safe acts when it throws (the `FactoryTimeout` `TimeoutException` included) or, with
  `FailSafeTimeout`, once it has run that long. With no kept value the exception reaches the caller
  and the soft timeout does not apply. Cancellation of the call is never answered with a kept value.
- Past `FailSafeTimeout` the caller gets the kept value and the generator keeps
  running. When it finishes, its value is stored as a generated value is (local tier, Redis), unless
  the key was removed, invalidated or written since the generator started. A late value written to Redis is also
  announced with a set event, which an ordinary generation is not: other nodes may be answering
  misses with the value it replaces, and the event ends their cooldown. `FactoryTimeout` still cancels it,
  and so does disposing the cache; the call's own cancellation reaches the generator only until the
  call has returned with the kept value. A `FailSafeTimeout` above about 24 days counts as 24 days.
  A late generator is not shared. Once the cooldown has passed, a miss of the key runs a generator
  of its own while the late one still runs, and falls back again if that one fails or runs late. A
  slow source can therefore see one call per key and cooldown; `FactoryTimeout` bounds how long each
  of them runs.
  A removal whose Redis delete races the late value's Redis write still in flight can lose to it, as
  it can to any generator's write: writes and removals of a key are ordered only once the cache has
  taken a background write.
- With `FailSafeDistributedReadTimeout`, a miss whose Redis read runs that long
  stops waiting for it and runs the generator, bounded by `FailSafeTimeout`. The kept value is served
  only if the generator fails or runs past `FailSafeTimeout`. The read is not cancelled: a late hit
  still fills the local tier unless the generated value was stored first. A key with no kept value,
  and a call whose token is cancelled, wait for the read, which keeps the bounds of the cache
  `Timeout` and the resilience pipeline. With the distributed lock on the option does not apply:
  the generation reads the key again under the lock, so the call waits for the read.
  The read timeout saves time only together with `FailSafeTimeout`, which the option requires, and it adds generator load during a Redis latency spike.
  Batch `GetOrAdd`, hash caches and plain reads do not use it.
- With the distributed lock on, `FailSafeTimeout` does not apply. The lease would end while
  the generator still runs, and its late write could overwrite the value a peer generated under the
  lock next. A generator that throws still falls back.
- `FailSafeMaxStaleAge` counts from the value's local expiry. The policy of the write
  bounds how long the value is kept, and each caller's own `FailSafeMaxStaleAge` bounds what that
  caller is served: a call under a shorter limit is never answered with an older value, whether it
  ran the generator, came during a cooldown or joined another caller's run.
- After a fallback, misses of the key return the kept value for `FailSafeCooldown`
  without reading Redis or running the generator, so a failing source is not hit once per request.
  A peer's write to the key ends it early. The cooldown never extends `FailSafeMaxStaleAge`.
- Callers that joined the failing run get the kept value when their own policy
  enables fail-safe, whether or not the call that started the run did. A joined call without it, and
  a batch `GetOrAdd`, get the generator's error, or wait for its value past the soft timeout, until
  their own cancellation; so does a joined call whose own `FailSafeMaxStaleAge` the value is past.
  A joined call is never answered with a value that was removed, invalidated or replaced while the
  run was ending: it generates for itself.
- The kept value lives in up to two places. The first is the memory of the node: the local
  tier holds the kept value under a key no cache key can equal. It is never returned by `GetAsync`
  and never announced, and nothing writes it to Redis. The second is Redis, and only under
  `FailSafeDistributedEnabled`: the write that stores the value keeps it there for a stale window
  past its expiry (see [Fail-safe from the Redis copy](#fail-safe-from-the-redis-copy)). Memory of
  the first place: one small record per key written under fail-safe. While the local copy is live,
  the kept value is the same payload and takes no size. When the local copy expires, the kept value
  takes its size, at low priority, and stays up to `FailSafeMaxStaleAge` after that expiry, whatever
  caps the local tier: only a shorter `FailSafeMaxStaleAge` bounds it. Once a cache has used
  fail-safe, the local tier's statistics (entry count, hits, misses) include the kept records and
  their lookups, and a custom `IMemoryCacheFactory` cache receives keys that are not strings.
- A write, removal or peer change of the key that lands between a fail-safe
  write's local commit and its keep refuses the keep, and an entry that only expired in between keeps
  its value. A cache whose default or named policy enables fail-safe tracks this from construction; one
  given fail-safe only by a policy passed at the call site starts at its first fail-safe write, so a
  write already under way at that moment is not tracked.
- The `SizeLimit` covers the local entries and the kept values together. A full cache
  refuses a kept value, which is then not kept. A write at the limit may be refused too, as it is
  without fail-safe. Either refusal starts a compaction, which removes expired entries, then kept
  values, then the least recently used live entries, so the next write finds room. A local copy
  evicted for room takes its kept value with it. With the default size provider every entry has
  size 1, so `SizeLimit` counts entries, not bytes. Without `SizeLimit` nothing caps how many values
  are kept, so each policy that enables fail-safe on a provider with no `SizeLimit` logs one startup
  warning naming it.
- A kept value is dropped by a removal (`RemoveAsync`, many-key removes, and `RefreshAsync`
  over a distributed tier; on `InMemory` a refresh keeps the value and moves its window with the entry), a write under a
  policy without fail-safe, a generator answer the cache does not store (such as `null` without
  `CacheNullValues`; a value a write kept while that generator ran stays), any event a peer sends
  for the key (set, remove, refresh, heard even after
  the local copy expired), lost or invalidated topic events, and any subscription gap (even with
  `ClearLocalOnReconnect` off, so a Redis blip that ends in a gap drops them all). A removed or
  invalidated value is never returned. After lost events or a gap, a kept value whose local copy had
  expired holds its memory until its key is next read or written, the cache compacts, or its stale
  age ends.
- One limit remains. A subscription gap that lands while a write is on its Redis round trip, before the
  value is kept locally, is not seen by that write: the node may keep a value a peer overwrote during
  the gap. Such a value is returned only when a generator fails, and never past `FailSafeMaxStaleAge`.
- `GetOrAddResultAsync` reports a fallback with `WasGenerated = false` and `Expiration = null`.
- Batch `GetOrAdd` and hash caches are not covered. A failed batch generator still throws.

A value that a node stored in Redis with a stale window stays
bound to its key's life on this node's monotonic clock once it is read. Its local copy stops being a
hit at the key's logical end as the read saw it, and a value fail-safe kept from it is served no
later than the end of the key's window, and no older than the caller's `FailSafeMaxStaleAge` counted
from that logical end. A system clock set back after the read extends neither. The `Expiration` the
entry shows is this node's view at the read. A custom `EntryFactory` is not asked for such a value:
the library's own entry holds the bounds. Once a cache has read such a value, a fill that lost to a
stored value, or a `SetIfChangedAsync` that answers `Unchanged`, keeps no local copy, and the next read
of the key goes to Redis. A cache of the application's own placed between the layered cache and
Redis counts as one that may hold such values: the layered cache above it keeps a local copy only of
what this node wrote or generated, and of an entry handed up as it came out of the frame, so every
other read goes to that cache. A hash cache never answers from an entry that a string cache read out
of a stale window, when a custom `IMemoryCacheFactory` hands both one store. A key move's router keeps
no local copy of such a value. A plain value, and a framed value without a window, keep their
expiration as an instant on the system clock.

A negative result or a placeholder should not outlive its own expiration.
Return it from `GetOrAddWithExpirationAsync` with `SkipFailSafe`: it is cached as usual, is not kept
for fail-safe, and drops the value kept before it. The example returns a null, which is cached only
with `CacheNullValues` on for the provider: turn it on for this pattern, or the null is not stored
and every call runs the generator again.

```csharp
var location = await cache.GetOrAddWithExpirationAsync(key, this, static async (self, ct) =>
{
    var found = await self._locations.GetAsync(ct); // throws on a transient error: fail-safe answers
    return found is null
        ? new GeneratedValue<Location>(null, DateTimeOffset.UtcNow.AddSeconds(30)) { SkipFailSafe = true }
        : new GeneratedValue<Location>(found);
}, ct);
```

A generator that signals a transient error by returning `null` instead of throwing gets no
fallback, and drops the kept value: throw for failures you want fail-safe to cover.

Fail-safe emits `uipath.caching.fail_safe.served` (tags `cache.name`, `reason` = `error` or `timeout`, `source` =
`local` or `redis`) once per fallback run, with a warning log. Misses served during the cooldown are
not counted one by one. `source` is `redis` when the served value is a copy this node took from Redis,
and `local` for a value the node held itself. Stale plain reads have their own event,
`uipath.caching.fail_safe.stale_read` (tags `cache.name` and `source`, metric `count`), so `uipath.caching.fail_safe.served`
still counts one event per fallback. Each cache reports at most once per source every 30 seconds, with an
information log. The count covers the reads since the previous report, and a count still pending is
reported when the cache is disposed.
`uipath.caching.fail_safe.background` (tag `outcome` = `stored`, `discarded`, `not_stored` or `failed`) for each generator
that finished after the soft timeout. `not_stored` is a value whose generator asked to keep it nowhere
(`GeneratedStorage.None`). `uipath.caching.conditional_refresh.not_modified` (tags `cache.name`, `kind` = `miss`
or `rehydrate`) for each [conditional refresh](choosing-a-get-or-add-overload.md#conditional-refresh-with-getoraddasync)
generator that confirmed the previous value, the value kept by fail-safe included.

### Fail-safe from the Redis copy

The kept value lives in the memory of one node, so a node that has just started has nothing to serve when a source fails. `FailSafeDistributedEnabled` gives it a second place to look: the copy that Redis still holds past the value's expiry. It is off by default. Turn it on per policy, after the rollout below.

```jsonc
"Caching": {
  "Redis": { "EntryMetadataEnabled": true },
  "Policies": {
    "request-routing-cache": {
      "FailSafeEnabled": true,
      "FailSafeDistributedEnabled": true,
      "FailSafeDistributedMaxStaleAge": "1.00:00:00"   // the stale window in Redis
    }
  }
}
```

- A write stores the value into an *entry frame*: the value's bytes behind a short head that holds its logical expiration and the stale window. The key lives in Redis for the lifetime plus the window. The window is `FailSafeDistributedMaxStaleAge`, else `FailSafeMaxStaleAge`, else 1 day, in whole seconds from 1 second up. Zero or less is rejected at startup, and a positive value under 1 second counts as 1 second. A value with no expiration gets no window. A serialized value that starts with the reserved byte `0x0E` or `0x0F` is stored as it is, without a frame, with one warning per cache; give a custom serializer a format header. Each default or named policy that keeps a window logs it at startup. The level is Information when `FailSafeDistributedMaxStaleAge` is set and Warning when it is unset.
- A read judges a hit by the frame's logical expiration, never by the key's TTL alone. A frame past it is a miss unless a single-key plain read opts in to [stale reads](#stale-values-on-plain-reads). On a layered cache, a `GetOrAdd` that misses locally and finds such an expired frame still inside its window carries the copy along with the miss. The generator runs as always. If it throws, or runs past `FailSafeTimeout`, the caller gets the copy, and the node keeps it as it keeps its own value. The caller's `FailSafeMaxStaleAge` counts from the frame's logical expiration, as for a local copy. A node that already keeps a value as new as the copy keeps its own.
- On a Redis-only cache, after a single-key generator fails, each caller that enables distributed fail-safe
  reads the value and its TTL together in one read script on the master (a transaction where scripts do not run). A fresh replacement is returned as a
  hit. An expired copy can be served within the window and the caller's own `FailSafeMaxStaleAge` counted
  from the frame's logical expiry. A removal, tombstone or failed confirm read leaves the caller with the
  original error. Fallback writes nothing and the next miss runs the generator again.
  `FactoryTimeout` cancels the generator's token and waits for the generator to finish. The Redis-only provider has no soft timeout, cooldown or late store.
- Three things are needed, checked when the policies are validated: `FailSafeEnabled` on the policy, `EntryMetadataEnabled` on the Redis provider, and broadcast on the `InMemoryRedis` provider. A topic that resolves to the null provider counts as broadcast off. The broadcast is needed because a copy a node adopted is dropped by the peer event of a removal, like any kept value. A default or named policy that lacks one fails validation. A policy passed at a call site is not validated: the cache ignores the option and logs one warning when it cannot use the copy.
- A removal replaces the frame with a tombstone or deletes the key, so the copy is gone. Peers drop what they adopted on the event. A value a `GetOrAdd` generates and stores under the policy is announced too, so a peer in a cooldown on the copy it replaces drops that copy.
- A read under a policy with a window is not a plain `GET`: it needs the value and the key's TTL from one moment. Under the default, `Server`, with `ReadScriptsEnabled` on (the default) and Redis 7.0 or later (`EVAL_RO`), the read is one script, which may run on a replica. Without it, the read is `MULTI`, `GET`, `PTTL`, `EXEC` on the master: four commands in one round trip, and with `ReadFrom` set to `Replica` these reads still go to the master. The Redis user needs `MULTI` and `EXEC`, or read scripts. A proxy that has neither fails the read like any failed read; there is no weaker form.

  A layered `GetOrAdd` whose read finds an expired frame reads the key once more to confirm the copy, always on the master. It uses one script where read scripts run, else `MULTI`, `GET`, `PTTL`, `EXEC`. That costs one more round trip on such a miss. Where read scripts do not run, or once the server refuses them, the fallback needs `MULTI` and `EXEC`: without them it never serves the copy.

  A layered cache reads a frame with a window this way under either clock. With `RedisCacheOptions.FrameClock` set to `Client` a value read of a Redis-only cache is one `GET` to the primary, judged by the frame's own expiration on the reading node's clock. Reads that return the expiration (`GetCacheEntryAsync`, `GetCacheEntriesAsync`, `GetOrAddResultAsync`) are entry reads. See [Entry frames](../concepts.md#entry-frames).

  A policy without a window reads with one `GET`. With `Client`, `EntryMetadataEnabled` and an open frame write gate, each value without a window carries the key's deadline and is 11 bytes larger. An entry read, and the Redis read of a layered cache after a local miss, is then one `GET` (one `MGET` for a batch) with no `PTTL`. The entry ends at that deadline on the reading node's clock. A reader whose clock is behind the writer's keeps its local copy that much longer, but never longer than its own cap (`LocalExpirationOnRead`, else `LocalExpiration`, else `LocalMaxExpiration`). A reader ahead does not miss early: when the deadline has passed on its clock, it asks the server with one `PTTL`, a second round trip after the `GET`. While the frame write gate is closed, that read stays `GET` and `PTTL`. After it opens, a value written before, or by a node on the server clock, costs a second round trip for its `PTTL` until it is written again. That cost stays for a value that is never written again: one with no TTL, a key that a key move copied, or one that nodes on the server clock keep writing.

  `RefreshAsync` rewrites the deadline in the value. A node with `EntryMetadataEnabled` off refreshes the TTL only, and the deadline in the value stays stale until the next write. `MigrateOnRead` leaves a framed value as it is, so under `Client` a value changes format when it is next written.
- A key lives for its lifetime plus the window. A 5 minute value with a 1 day window stays in Redis about 289 times longer. Set a shorter `FailSafeDistributedMaxStaleAge` to use less memory.
- On a node with `EntryMetadataEnabled` on, `RefreshAsync` leaves a value stored with a window as it was. It answers `false`, the value ends at its logical expiration, and the application writes the value again to extend it. Sliding expiration by `RefreshAsync` and a stale window in one key space do not go together. A hash cache writes no frame, so it is not affected. The script leaves the windowed frame and its TTL as they were, regardless of its logical expiration.
- A node with `EntryMetadataEnabled` sends every refresh, for a plain value too, as one script on the server, whatever `ReadScriptsEnabled` says. The script checks the frame header and length and reads the payload only when it needs to unwrap a frame while frame writes are disabled. Once the server and the client know the script, one `EVALSHA` takes the place of one `PEXPIRE`, still fire-and-forget. Before that the client may send `SCRIPT LOAD` or the script with `EVAL`.

  The Redis user needs `EVAL` with `GETRANGE`, `STRLEN`, `SET`, `PEXPIRE` and `PERSIST`. To refresh a value that carries its deadline, it also needs `SETRANGE`. Without the `SETRANGE` grant a refresh still changes the TTL, the deadline stays old, and an entry read after that deadline costs a second round trip for one `PTTL`.

  The first refresh of a node, and the first after each pause below, waits for the script's answer even with `AwaitRefresh` off, which costs its caller one round trip.
- A server that refuses the script (a user without `EVAL`, scripting off, a proxy without it) leaves the key as it was, and `RefreshAsync` answers `false`. The node logs one warning that names `EntryMetadataEnabled` and `EVAL`. For `RefreshScriptRetryAfter`, five minutes, its refreshes send nothing. The first refresh after that sends the script again, so a user that gets `EVAL` later needs no restart. The key is not deleted, and a layered cache drops its local entry and tells its peers to drop theirs: the next read on each node asks Redis. A timeout is not a refusal: the script may have run, so the call answers `false` and the key may hold the new life all the same.
- A node clock that differs from the writer's costs lifetime, up to the skew, and never adds any: a reader that is behind is caught by the key's TTL, which every read of a windowed frame counts from its send on the monotonic clock, and a reader that is ahead misses early. A system clock set back while a read is in flight keeps no frame. A "fresh" verdict comes only from that one read of value and TTL. A read script that runs on a replica uses the replica's clock, and a replica may lag, as for every key; a deployment that needs the bound reads from the master.
- Limits:
  - A plain `GET` under a policy without a window returns what Redis answers, even when its reply is processed after the key's end. Such a read holds no TTL.
  - A custom serializer whose output can start with `0E 01` and a flags byte from 1 to 7 can be misread as a frame, as one whose output can start with a tombstone head can be. JSON text and every value with a format header never pass. A value that starts with `0x0E` or `0x0F` is stored without a frame (see above).
  - A caller's absolute expiration is exact for a framed value. The frame holds the instant, and a write counts its deadline on both clocks from the moment the library first sees it, so a UTC step back before the send adds no life. A plain value keeps the plain conversion: the key ends at the instant plus the time between the entry and the `SET`, and a step back adds the size of the step. The same holds for the native writes of a key move.
  - The library counts an instant from its first reading of it. A caller that wants a deadline counted from the call passes a duration, not an instant it made earlier.
  - The reported `Expiration` stays the caller's instant. A later read after a step back can show an earlier one. The delay inside the Redis client and on the network after the last callback is not counted.
  - The deadline of a plain value, and of a value this node wrote, is an instant on the node's UTC clock. A clock set back by S keeps such a local copy S longer, with the option or without it. A value read from a windowed frame is bounded by the monotonic clock (see the paragraph on values read from a stale window, above).

#### Rollout

Frames are a new wire form, and the library writes them only when every node can read them. A node before 4.0 reads no frame. With the default JSON serializer it misses on one. With `RawByteSerializerProxy` on a byte type, or a custom serializer, it can return the frame's bytes as the value. So no frame may exist while a node before 4.0 reads the key space. A node with the option off, on 4.0.0 or later, still reads and unwraps frames.

1. Deploy the new build everywhere with `EntryMetadataEnabled` off. Nothing changes on the wire. No node before 4.0 may be left on the key space when step 2 starts. Before step 2, check that the Redis user of each node may run a script that writes (the refresh script, above), and that each node can run `MULTI` and `EXEC` against the master, or that read scripts are on.
2. Turn `EntryMetadataEnabled` on. Each node then advertises `frame1`. Frames are written once every node the transport shows advertises it and `UpgradeHold` has passed. A node that advertises without `frame1`, and a node that advertises nothing but that the transport shows (a node before 4.0, or a 4.0.0 node with the option off), keeps the frames back. With no transport (broadcast off), frames wait until `FormatNegotiation:AssumeAllNodesCanRead` or `Force` says so; both are your word that every node reads frames, so mean it. See [choosing when a format is written](extending.md#choosing-when-a-format-is-written).
3. Enable `FailSafeDistributedEnabled` on the policies that want it.

#### Rollback

Do the steps in this order.

1. Turn `FailSafeDistributedEnabled` off on every policy, on every node, call sites included. Turn off `FailSafeAllowStaleReads` on those policies in the same change. `EntryMetadataEnabled` stays on, so the key commands below keep working. From then on no write stores a window, and every windowed frame ends by its own TTL, since no refresh changes one. Step 1 is complete when every node runs that configuration and the writes that started before it have ended.
2. Wait until the inventory counts no windowed frame: `format_frame_windowed` in `CountFormatsByReasonAsync`, or `frame_windowed` in `CountFormatsAsync` (see [telling when the old format is gone](extending.md#telling-when-the-old-format-is-gone)). Start the scan after step 1 is complete. From then on the set of windowed frames only shrinks, so one full scan that counts none proves there is none. The count is the condition, not a time: a node that still has the option on one policy keeps writing windowed frames for as long as it runs.
   - A timed wait may replace the count only when all three hold. It runs from the moment step 1 is complete, for the longest lifetime any write used under the option plus the largest window. (a) Step 1 is complete on every node, and you checked it: each default or named policy that still has the option logs one startup line, but a policy passed at a call site logs none, so check the code. (b) No key holds a windowed frame without a TTL, which a `PERSIST` from outside the library makes. Such a key never drains by itself, and every read of it is a miss until a fill replaces the bytes. (c) Nothing outside the library raises a TTL or copies keys: no `EXPIRE`, `PERSIST` or `RESTORE`, from a script or a tool. A windowed frame still counted after that time is a case of (a), (b) or (c): find the writer, then remove the key or write it again.
   - Step 2 is required. Until it ends, a node without `EntryMetadataEnabled` can break four things on a windowed frame: `ContainsAsync` and the TTL commands answer from the key, so they over-report by up to the window; a refresh sets the TTL and reads nothing, so it ends a fresh value early and can bring an expired one back; a `PERSIST` turns the frame into a miss; and `TryAddAsync` loses to an expired frame until the key leaves. Value reads and fills are right on such a node. It logs one warning per cache when it reads a windowed frame.
3. Turn `EntryMetadataEnabled` off.

To go back to a binary before 4.0, do steps 1 to 3 first. Then wait until the inventory counts no `frame` at all, or flush the keyspace, before the older binary starts. The count of `frame` is the condition: a refresh of a frame without a window moves the key's TTL and leaves the bytes, on a node without the option too, so a frame that periodic refreshes keep alive never drains by time. Remove such a key or write it again. A downgrade with frames left behaves as the rollout section says of a node before 4.0. Turning the option off does not help here: it stops new frames and leaves the stored ones.

#### The key commands

Every key command below judges a frame by its logical expiration on a node that has `EntryMetadataEnabled`. The last column says which ones a node without the option gets wrong, only when it meets a windowed frame (see rollback step 2).

| Command | On a windowed frame | Needs `EntryMetadataEnabled` |
|---|---|---|
| `ContainsAsync` | `false` once the frame is expired. | yes |
| `TimeToLiveAsync`, `ExpireTimeAsync` | The logical life left, or `null` once expired. A plain value gets the key's own TTL. | yes |
| `RefreshAsync` | `false`; the bytes and the TTL stay as they were. Every other value is refreshed as before, by the script. | yes |
| `TryAddAsync` | After it loses its `NX`, it reads the winner and replaces an expired frame. | yes |
| Fills (`GetOrAdd` generators, fenced and batch fills) | An expired frame counts as absent, and the fill replaces exactly the bytes it read, so a newer value, a removal or a tombstone that landed since wins. | no |
| `SetIfChangedAsync` | An expired frame counts as absent. `Unchanged` reports the logical expiration, not the key's deadline. | no |
| `IMigrationCache.ReadSnapshotAsync` | An expired frame is absent. | no |

### Stale values on plain reads

Set `FailSafeAllowStaleReads: true` on a policy with `FailSafeEnabled: true` to let single-key
`GetAsync` and `GetCacheEntryAsync` return expired values, including the typed, span and key-handler
forms. The option is off by default. Redis-backed caches also require `FailSafeDistributedEnabled` and
`EntryMetadataEnabled`. A layered cache needs peer events and must share the Redis tier's
`TimeProvider`. Default and named policies that enable stale reads log an information message at
startup. Invalid default and named policies fail validation for missing fail-safe settings, entry
metadata or required broadcast. An unsupported policy passed at a call site is ignored for stale
reads, with one warning per cache when the read tries to use it.

| Provider | Where an expired value comes from |
|---|---|
| `InMemory` | The node's kept value once its deadline has passed, when the local tier is readable. A value the local tier evicted early is not stale before its deadline. |
| Redis-only | A windowed frame confirmed by reading the value and its TTL together on the primary. |
| `InMemoryRedis` | The same confirmed Redis copy after a local miss. A failed Redis read or missing copy yields a miss. The shared read may keep the copy for a later generator fallback. |

The value must still be inside the writer's stale window and strictly younger than the caller's
`FailSafeMaxStaleAge`, measured from logical expiration, or from the local deadline for a kept local
value. Redis copies must also meet both bounds on the monotonic clock, including for callers that
join an in-flight read. A value generated with `SkipFailSafe` is ineligible.

`GetCacheEntryAsync` wraps a stale hit in a library entry with `Found` and `IsStale` both `true`.
It carries the expired deadline in `Expiration` and preserves the value and metadata, including
validators. Check `IsStale` before casting to a custom entry type. `GetAsync` returns just the value.
A stale hit starts no generator or background refresh, writes nothing to Redis, publishes no peer
events, creates no live local entry, and neither checks nor starts a fail-safe cooldown.

Batch reads and hash caches exclude stale results. Snapshots, stamped reads and fills treat expired
values as absent so they can drive writes and moves. The migration router excludes stale reads
and refuses `EntryMetadataEnabled`. `ContainsAsync` returns `false` and `TimeToLiveAsync` and `ExpireTimeAsync` return `null`
for an expired value on providers configured to judge its logical expiration.

#### Redis read cost

- Policies without the option use their existing read paths. A fresh local hit makes no Redis call.
  With an open frame gate, a fresh hit on the Redis tier costs the same as under distributed
  fail-safe alone: one round trip runs a read script when available or sends four commands on the
  primary (`MULTI`, `GET`, `PTTL`, `EXEC`). A read script can run on a replica.
- A stale hit usually takes two round trips, the first read and a confirmation on the
  primary (a script, or a transaction without read scripts). On a layered cache, concurrent readers of one key with
  matching local lifetimes share the inner read and confirmation. Redis-only readers each confirm their own copy.
- While the frame gate is closed, the first read uses a script when available or a pipelined `GET`
  and `PTTL`. Without scripts, a Redis-only `GetAsync` under distributed fail-safe alone starts with
  `GET` only, so the option adds `PTTL` to that first read. An entry read starts with `GET` and
  `PTTL` either way. A windowed frame that appears fresh takes another read of its value and TTL. A fresh hit then takes two round trips, or three if it expires by the
  second read and needs confirmation. Finding it expired on the first read still takes two.
- These counts are per resilience attempt. Expired keys repeat the reads until they are refreshed
  or their copy drains, so the option suits keys that a generator usually refreshes.

#### Removals and policy changes

- The confirmation sees what the primary holds, including a newer write, a deletion or a tombstone.
  A layered caller can join an inner read that sampled the primary before the caller began. A
  deletion acknowledged after that sample can be invisible for that one shared read, unless the node
  hears the deletion's peer event before the shared read ends. Failover that
  loses an acknowledged write or delete can expose an older copy for the rest of its stale window.
- On `InMemory`, a removal from a peer takes effect when its event arrives. A delayed event can leave
  the copy readable until the event arrives, the writer's window closes or the caller's stale age
  ends. Lost events and subscription gaps drop kept copies.
- On a layered cache, lost events and subscription gaps drop the node's kept and adopted copies too,
  also a copy a shared read adopts while the gap happens, so a `GetOrAdd` whose generator then fails
  gets the error. A plain stale read still returns the copy its read confirmed on the primary.
- Fresh local hits on a layered cache still last until the peer event or the local deadline. A
  replica that lags can also return a removed value as fresh. Stale Redis hits require primary
  confirmation after the initial read.
- Each call uses its effective policy. Turning off `FailSafeAllowStaleReads` makes expired values
  misses for later plain reads, even if a copy was adopted or a cooldown is active. In-flight reads
  retain their original policy. A caller joining their shared read under a policy with stale reads
  off sees an expired value as a miss.
- During rollback, turn off both stale reads and distributed fail-safe on Redis-backed policies.
  Later calls stop asking for stale copies.
  On `InMemory`, turn off `FailSafeAllowStaleReads` to end stale reads. The option changes no stored
  bytes. Frame-aware builds that predate the option treat expired frames as misses on plain reads.

## Feature decision guide

Use this table to pick the right knob for a given problem.

| Symptom | Recommended feature | Key setting |
|---|---|---|
| Cache miss storm after deploy or after a key expires under load | Stampede protection, single-flight | `LocalSingleFlightEnabled: true` (default) |
| Cross-node miss storms when multiple pods hit the same cold key simultaneously | Stampede protection, distributed lock | `DistributedLockEnabled: true` (the lock impl is already registered by `AddInMemoryRedis()`) |
| Foreground callers occasionally block while waiting for a slow generator | Rehydration | `RehydrateEnabled: true` + `Rehydrate.Threshold` |
| An expired key's generator fails or is slow, and the last value is better than an error or a wait | Fail-safe | `FailSafeEnabled: true`, `FailSafeTimeout` |
| All keys written in a batch expire at the same time, causing periodic spikes | Jitter | `JitterMaxDuration` |
| Redis goes slow or unavailable and callers queue up waiting | Circuit breaker | On by default; tune `ExceptionsAllowedBeforeBreaking` |
| Some caches need different TTLs or rehydrate settings than others | Named policies | `Policies["MyApp.Models.Order"]` |
| Need per-call TTL overrides without a separate cache instance | Per-call expiration | `expiration:` argument on `GetOrAddAsync` / `SetAsync` |
| `It was not possible to connect to the redis server(s) <ip:port>` logged every few seconds after a cluster patch | Stale endpoint detection | `EnableStaleEndpointDetection: true` (default), `StaleEndpointThreshold` |

## Common pitfalls

Rehydrate fires on every node with `NullDistributedLock`. Without a real distributed lock, `NullDistributedLock.TryAcquireAsync` always returns a
non-null handle, so every node treats itself as having acquired the lock. Per-node
`_inFlight` deduplication prevents concurrent rehydrations on the same node, but across N
nodes the factory can run on several nodes after the threshold is crossed. A node that starts later may instead adopt the value an earlier one already stored. For
single-node or dev setups this is acceptable. For multi-node production, register
`RedisDistributedLock`.

`DistributedLockExpiry` set too short. If `DistributedLockExpiry` is shorter than the actual factory execution time, the Redis lock
expires before the factory completes. A second node acquires the lock and runs the factory
concurrently, defeating the point of the distributed lock. Set `DistributedLockExpiry` to
your factory's P99 latency plus a generous cooldown buffer. The `RehydrationCoordinator`
computes lock expiry as the run timeout plus the cooldown, so for rehydration the lock expiry is
managed automatically. It is the foreground `GetOrAddAsync` lock that needs manual tuning via
`InMemoryRedis.DistributedLockExpiry`.

Jitter larger than `DistributedExpiration`. A `JitterMaxDuration` of, say, `1:00:00` on a policy whose `DistributedExpiration` is
`0:10:00` can write entries with TTLs anywhere from 10 to 70 minutes. If the service expects
a maximum staleness bound, the effective bound is now `DistributedExpiration + JitterMaxDuration`,
not `DistributedExpiration` alone. Keep `JitterMaxDuration` to 10 to 30% of `DistributedExpiration`.

Circuit-breaker minimum above the process's traffic. `ExceptionsAllowedBeforeBreaking` is the minimum number of calls in the 30 s window. A process
that makes fewer Redis calls than that in 30 s never trips, and during an outage each of its
calls waits for `RequestTimeout`. Compare the value with the busiest process's calls per 30 s,
not the whole service's.

`RehydrateEnabled: true` without a `Rehydrate` block. `CachePolicy.RehydrateEnabled` is a separate master switch from `CachePolicy.Rehydrate`.
Setting only `RehydrateEnabled: true` without a `Rehydrate` block leaves `Rehydrate` null.
`RehydrationCoordinator.TryTrigger` checks both and returns false immediately, so both fields
must be set.

Fail-safe never acts when the generator does not throw. Fail-safe answers a generator that throws or is late. One that catches its source's error and
returns `null` (or a default) has answered, so the kept value is dropped rather than returned. Let
transient failures throw, and mark a definitive negative result with `SkipFailSafe`.

## See also

- [reference/settings.md](../reference/settings.md): full property reference for all options classes.
- [reference/interfaces.md](../reference/interfaces.md): `IDistributedLock`, `ICachePolicyFactory`.
- [concepts.md](../concepts.md): cache tiers, lifetime model, and the broadcast layer.
