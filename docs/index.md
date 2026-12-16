# Caching docs

UiPath Caching is a multilayer caching library for .NET. A local tier in each process sits in front of a distributed tier in Redis, and nodes tell each other when an entry changes.

## Start here

- [Quickstart](quickstart.md): install the packages, register the services and inject an `ICache<T>`.
- [Concepts](concepts.md): providers, tiers, topics, locks, policies, serializers and telemetry.

## How-to guides

- [Choosing a `GetOrAddAsync` overload](how-to/choosing-a-get-or-add-overload.md): the lambda, delegate, state and interpolated-key forms, and what each costs.
- [Resilience](how-to/resilience.md): single-flight, rehydration, jitter, named policies, the Polly pipelines and fail-safe.
- [Broadcast](how-to/broadcast.md): cross-node invalidation over Redis Streams or Pub/Sub, and per-topic options.
- [Hash cache](how-to/hash-cache.md): one entry with many fields, subset reads and metadata.
- [Quiet fills](how-to/quiet-fills.md): `TryFillAsync` fills an absent key without an event, and `SetIfChangedAsync` skips the write and the event when the value is unchanged.
- [Telemetry and strategies](how-to/telemetry-and-strategies.md): the OpenTelemetry adapter, Redis instrumentation, key masking and custom key strategies.
- [Extending the library](how-to/extending.md): a custom cache provider, topic provider or serializer, and how to roll out a serializer change.
- [Routing between an existing Redis client and the library](how-to/router.md): move a cache group between an existing Redis client and the library, and back.
- [Operating a key move](how-to/key-move.md): move a routed group's keys to the library's standard keys.

## Recipes

Each recipe is a short pattern to copy.

Wiring:

- [Provider fallback](recipes/provider-fallback.md): the two-tier provider when Redis is on, the in-memory provider otherwise.
- [Per-cache factory extension methods](recipes/factory-extension-methods.md): one typed cache per extension method on `ICacheFactory`.
- [Second Redis connection](recipes/second-redis-connection.md): a complete second caching stack on another Redis server.
- [Redis health check](recipes/redis-health-check.md): add `RedisHealthCheck` to the ASP.NET Core health probe.

Reading and writing:

- [Batch get-or-add](recipes/batch-get-or-add.md): one source round trip for many misses.
- [Conditional add](recipes/conditional-add.md): claim a key exactly once with `TryAddAsync`.
- [App-version key prefix](recipes/app-version-prefix.md): a new key prefix on every deploy.
- [MediatR pipeline behavior](recipes/mediatr-pipeline-behavior.md): a per-request cache as a pipeline behavior.
- [Avoid the raw Redis connector](recipes/avoid-raw-iredisconnector.md): three patterns to avoid and what to use for each.

Authentication:

- [Azure Managed Redis with Microsoft Entra ID](recipes/azure-entra-authentication.md): passwordless authentication with a managed identity.
- [AWS and Google Cloud IAM authentication](recipes/cloud-iam-authentication.md): IAM tokens through `IRedisConnectionConfigurator`.

Telemetry:

- [Custom telemetry provider](recipes/custom-telemetry-provider.md): send the library's telemetry to your own sink.
- [OpenTelemetry multiplexer factory](recipes/opentelemetry-multiplexer-factory.md): register the OpenTelemetry Redis instrumentation.

## Reference

- [Settings](reference/settings.md): every option and its default, one table per options class.
- [Interfaces](reference/interfaces.md): the public interfaces and their members.
- [Server support](reference/server-support.md): the Redis-compatible servers that work, and the fallbacks each needs.
- [Format ids](reference/format-ids.md): the ids that mark the serializer of a stored value.
- [Glossary](reference/glossary.md): the terms these pages use.

## Sample and benchmarks

- [Running the sample app](sample-app.md): what the sample shows and how to start it.
- [Benchmarks](../benchmarks/UiPath.Caching.Benchmarks/README.md): how to run the benchmark suite.

## Upgrading

- [Changelog](../CHANGELOG.md): every change by release.
- [Upgrading from 1.x to 2.0](upgrade-to-2.0.md): the source, test and configuration changes for that upgrade.
