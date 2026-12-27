# UiPath Caching

Multilayer caching for .NET: an in-memory tier in front of Redis, kept in sync across nodes.

[![CI](https://github.com/UiPath/dotnet-caching/actions/workflows/ci.yml/badge.svg)](https://github.com/UiPath/dotnet-caching/actions/workflows/ci.yml) [![.NET](https://img.shields.io/badge/.NET-10.0%20%7C%2011.0-512BD4)](#requirements) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE) [![FOSSA License](https://app.fossa.com/api/projects/custom%2B6060%2Fgithub.com%2FUiPath%2Fdotnet-caching.svg?type=shield&issueType=license)](https://app.fossa.com/projects/custom%2B6060%2Fgithub.com%2FUiPath%2Fdotnet-caching?ref=badge_shield&issueType=license) [![FOSSA Security](https://app.fossa.com/api/projects/custom%2B6060%2Fgithub.com%2FUiPath%2Fdotnet-caching.svg?type=shield&issueType=security)](https://app.fossa.com/projects/custom%2B6060%2Fgithub.com%2FUiPath%2Fdotnet-caching?ref=badge_shield&issueType=security)

The library is built for multi-tenant services that need a fast in-process tier, a shared Redis tier, and nodes that agree on what is cached.

## Install

```bash
dotnet add package UiPath.Caching
dotnet add package UiPath.Caching.CloudEvents
```

## Quick start

Register the services in `Program.cs`:

```csharp
using UiPath.Caching.CloudEvents;
using UiPath.Caching.Config;

builder.Services.AddCaching(
    builder.Configuration,
    b => b.AddRedisConnection().AddBroadcast()
          .AddRedis().AddInMemoryRedis().AddMemory()
          .AddCloudEvents());
```

Add the key namespace and the Redis connection to `appsettings.json`:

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

Inject `ICache<T>` and call it:

```csharp
using UiPath.Caching;

public class UserService(ICache<User> cache, IUserRepository repo)
{
    public ValueTask<User?> GetAsync(int id, CancellationToken ct) =>
        cache.GetOrAddAsync($"user:{id}", c => repo.LoadAsync(id, c),
                            TimeSpan.FromMinutes(5), ct);
}
```

Every other setting has a default. The [quickstart](docs/quickstart.md) explains each step, and the [settings reference](docs/reference/settings.md) lists every option.

## What you get

- Two tiers. A read tries the in-process tier first and then Redis, and each tier has its own expiration. See [Concepts](docs/concepts.md).
- Cross-node invalidation. A write on one node tells the other nodes over Redis Streams or Pub/Sub. See [Broadcast](docs/how-to/broadcast.md).
- Single-flight. One generator runs per key on a miss, and the other callers wait for its result. See [Stampede protection](docs/how-to/resilience.md#stampede-protection).
- Rehydration. A background refresh renews a hot key before it expires. See [Rehydration](docs/how-to/resilience.md#rehydration).
- Fail-safe. When the source fails, the cache can return the last value it held. See [Fail-safe](docs/how-to/resilience.md#fail-safe).
- Retry, timeout and circuit breaker around Redis operations, on by default. See [Timeout, retry and circuit breaker](docs/how-to/resilience.md#timeout-retry-and-circuit-breaker).
- Named policies. A policy sets expiration, jitter, rehydration and locking for one cached type. See [Named policies](docs/how-to/resilience.md#named-policies).
- Hash caches and set caches. See [Hash cache](docs/how-to/hash-cache.md) and [Set caches](docs/concepts.md#set-caches).
- Quiet fills, which send no invalidation event when a write changes nothing for the other nodes. See [Quiet fills](docs/how-to/quiet-fills.md).
- A serializer per policy: JSON by default, MessagePack as a package. See [Extending the library](docs/how-to/extending.md#custom-serializer).
- OpenTelemetry traces and metrics. See [Telemetry and strategies](docs/how-to/telemetry-and-strategies.md).
- Passwordless authentication for Azure Managed Redis, and a seam for other token sources. See the [Entra ID recipe](docs/recipes/azure-entra-authentication.md) and the [cloud IAM recipe](docs/recipes/cloud-iam-authentication.md).
- A second caching stack on another Redis server. See the [second Redis connection recipe](docs/recipes/second-redis-connection.md).
- A router that moves an application from an existing Redis client to the library, one cache group at a time. See [Router](docs/how-to/router.md) and [Key move](docs/how-to/key-move.md).

## Packages

| Package | When you need it |
|---|---|
| `UiPath.Caching.Abstractions` | Always. It comes with `UiPath.Caching`. |
| `UiPath.Caching` | Always. It holds the providers, topics and locks. |
| `UiPath.Caching.Polly` | Optional. The same resilience built on Polly, for pipelines of your own or a Polly strategy chain you change. |
| `UiPath.Caching.CloudEvents` | The CloudEvents envelope for broadcast events. Recommended. |
| `UiPath.Caching.OpenTelemetry` | The OpenTelemetry adapter: an `ActivitySource` and a `Meter` named `UiPath.Caching`. |
| `UiPath.Caching.Azure` | Microsoft Entra ID authentication for Azure Managed Redis and Azure Cache for Redis. |
| `UiPath.Caching.Queue` | Set caches: `ISetCache` and `ISetCache<T>`. |
| `UiPath.Caching.MessagePack` | A MessagePack value serializer with LZ4 compression above a size threshold. |
| `UiPath.Caching.Migration` | The router between an existing Redis client and the library, and key move. |

## Documentation

- [Quickstart](docs/quickstart.md)
- [Concepts](docs/concepts.md)
- [How-to guides](docs/index.md#how-to-guides)
- [Recipes](docs/index.md#recipes)
- [Reference](docs/index.md#reference): settings, interfaces, server support and glossary
- [Upgrading](docs/index.md#upgrading) and the [changelog](CHANGELOG.md)

[docs/index.md](docs/index.md) lists every page.

## Requirements

- .NET 10 or .NET 11.
- Redis 6.2 or later, or one of these: Valkey, Dragonfly, Garnet, Kvrocks, Azure Managed Redis, ElastiCache, MemoryDB, Memorystore, Redis Cloud. See [Server support](docs/reference/server-support.md).
- StackExchange.Redis comes with the package. An application needs no direct reference to it.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE).
