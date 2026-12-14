# Caching docs

UiPath's internal multilayer caching library. L1 in-memory + L2 Redis, cross-node sync over Redis Streams or Pub/Sub, single-flight stampede protection, hydrating cache, jitter, and resilience policies — all behind a small, opinionated DI surface.

## Packages

| Package | When you need it |
|---|---|
| `UiPath.Caching.Abstractions` | Always (transitive). |
| `UiPath.Caching` | Always — Redis, InMemory, multilayer providers, Streams + Pub/Sub topics. |
| `UiPath.Caching.Polly` | Resilience pipelines around cache ops. Recommended. |
| `UiPath.Caching.CloudEvents` | CNCF CloudEvents wrapper around broadcast events. Recommended. |
| `UiPath.Caching.OpenTelemetry` | OpenTelemetry wiring for `ICachingTelemetryProvider` (`ActivitySource` + `Meter` named `UiPath.Caching`). |
| `UiPath.Caching.Azure` | Microsoft Entra ID authentication for Azure Managed Redis / Azure Cache for Redis. |
| `UiPath.Caching.Queue` | Set ("queue") caches on Redis sets — `ISetCache` / `ISetCache<T>`. |
| `UiPath.Caching.MessagePack` | MessagePack value serializer with LZ4 compression above a size threshold. |
| `UiPath.Caching.Migration` | Moves cache groups between an existing Redis client and the library on one shared local tier, and moves their keys to the library's standard keys. |

## Pick your path

**I'm new.** → [quickstart.md](quickstart.md). Five minutes from `dotnet add package` to `ICache<MyDto>` injected.

**I'm on 1.x and moving to 2.0.** → [upgrade-to-2.0.md](upgrade-to-2.0.md). Every source, test and configuration change in one checklist, and what does not change (stored entries).

**I'm building the mental model.** → [concepts.md](concepts.md). Architecture overview: providers, layers, topics, locks, policies, telemetry, and the two surfaces (`ICache<T>` vs `ICache`).

**I need to solve X.**

- Which `GetOrAddAsync` shape to call: lambda, delegate built once, state, span key; what each costs → [how-to/choosing-a-get-or-add-overload.md](how-to/choosing-a-get-or-add-overload.md).
- Single-flight, hydrating cache, jitter, named policies, Polly → [how-to/resilience.md](how-to/resilience.md).
- Cross-node sync, per-topic options, streams notify doorbell, sharded Pub/Sub → [how-to/broadcast.md](how-to/broadcast.md).
- Per-field caching, side-channel metadata, bundled GET+TTL → [how-to/hash-cache.md](how-to/hash-cache.md).
- OpenTelemetry adapter + Redis instrumentation, custom key/channel strategies → [how-to/telemetry-and-strategies.md](how-to/telemetry-and-strategies.md).
- Writing without the event traffic of `SetAsync`: `TryFillAsync` and `SetIfChangedAsync` → [how-to/quiet-fills.md](how-to/quiet-fills.md).
- Routing a cache group between an existing Redis client and the library → [how-to/router.md](how-to/router.md).
- Adding a new cache provider, topic provider, or serializer → [how-to/extending.md](how-to/extending.md).
- Set ("queue") caches: what they are, how they stay coherent → [concepts.md#set-caches](concepts.md#set-caches), [reference/settings.md#queue-caches-uipathcachingqueue](reference/settings.md#queue-caches-uipathcachingqueue).
- Passwordless Azure Managed Redis → [recipes/azure-entra-authentication.md](recipes/azure-entra-authentication.md).
- IAM authentication for AWS ElastiCache, MemoryDB and Google Memorystore → [recipes/cloud-iam-authentication.md](recipes/cloud-iam-authentication.md).

**I need a short pattern I can paste.** → [recipes/](recipes/):

- [configure-caching-extension.md](recipes/configure-caching-extension.md) — the universal DI wiring shape.
- [provider-fallback.md](recipes/provider-fallback.md) — InMemoryRedis when Redis is on, InMemory otherwise.
- [factory-extension-methods.md](recipes/factory-extension-methods.md) — typed `ICache<T>` via `ICacheFactory` extension methods.
- [batch-get-or-add.md](recipes/batch-get-or-add.md) — one source round trip for N cache misses via multi-key `GetOrAddAsync`.
- [conditional-add.md](recipes/conditional-add.md) — claim a key exactly once with `TryAddAsync` (Redis `SET … NX`).
- [app-version-prefix.md](recipes/app-version-prefix.md) — auto-invalidate on deploy via assembly-version key prefix.
- [mediatr-pipeline-behavior.md](recipes/mediatr-pipeline-behavior.md) — generic per-request cache as a MediatR behavior.
- [hash-cache-with-metadata.md](recipes/hash-cache-with-metadata.md) — payload + freshness metadata side-by-side.
- [custom-telemetry-provider.md](recipes/custom-telemetry-provider.md) — bridge `ICachingTelemetryProvider` to a host telemetry surface.
- [opentelemetry-multiplexer-factory.md](recipes/opentelemetry-multiplexer-factory.md) — register OTel Redis instrumentation.
- [redis-health-check.md](recipes/redis-health-check.md) — wire `RedisHealthCheck` into the ASP.NET health probe.
- [second-redis-connection.md](recipes/second-redis-connection.md) — `AddNamedCaching`: a complete second caching stack (caches, sets, locks, broadcast) on its own Redis server, picked by key.
- [azure-entra-authentication.md](recipes/azure-entra-authentication.md) — passwordless Azure Managed Redis via Entra ID, and the custom-auth seam.
- [cloud-iam-authentication.md](recipes/cloud-iam-authentication.md) — IAM tokens for AWS ElastiCache, MemoryDB and Google Memorystore through `IRedisConnectionConfigurator`.
- [avoid-raw-iredisconnector.md](recipes/avoid-raw-iredisconnector.md) — three anti-patterns and their supported alternatives.

**I need the full settings reference.** → [reference/settings.md](reference/settings.md) (one table per options class), [reference/interfaces.md](reference/interfaces.md) (public API surface), [reference/glossary.md](reference/glossary.md) (alphabetical term lookup). Which servers work, with what fallbacks → [reference/server-support.md](reference/server-support.md).

**I want to run the sample.** → [sample-app.md](sample-app.md).

## What's new

See [CHANGELOG.md](../CHANGELOG.md). Recent headliners:

- **Rehydration** — proactive background refresh via `CachePolicy.RehydrateEnabled` + `RehydrateOptions`.
- **Single-flight** — in-process per key (default on) + opt-in `IDistributedLock`.
- **L2 jitter** — `CachePolicy.JitterMaxDuration` to spread cluster-wide expirations after bulk writes.
- **Streams notify doorbell** — on by default, `NotifyEnabled` adds a Pub/Sub channel that wakes consumers immediately, dropping publish-to-deliver latency from `PollInterval` to network RTT.
- **Per-topic broadcast options** — `Topics[]` overlay under `Broadcast:RedisStreams` / `Broadcast:RedisPubSub`.
- **Aspire sample** — `Sample.AspNetCore.AppHost` replaces the older `docker-compose` setup.
