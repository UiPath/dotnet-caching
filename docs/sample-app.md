# Running the sample app

The sample is an ASP.NET Core service orchestrated by an Aspire AppHost. It runs one or two machine resources against a Redis backend, so you can watch the library work across nodes. To run it, see the [sample README](../samples/UiPath.Caching.Sample/README.md), which owns the run commands and the configuration flags.

## What the sample shows

- All three cache surfaces: the non-generic `ICache` and `IHashCache`, the typed `ICache<T>` and `IHashCache<T>` on top of them, and the `ISetCache` surface from the Queue package. Each surface has controllers you can call from Swagger.
- An `IDistributedLock` held for a few seconds, so a parallel call can be seen refused.
- Cross-node invalidation. With two machines (the default), read a key on one machine, write it on the other, and read it again on the first. The write's event makes the first machine refresh or drop its local copy, so a read shortly after returns the new value.
- A second caching stack on its own Redis server, registered with `AddNamedCaching("SecondaryRedis", ...)` and reached through keyed services. Both stacks read the same `Caching` section and differ only in the connection. See [recipes/second-redis-connection.md](recipes/second-redis-connection.md).
- A walk-through of moving a cache to a new Redis server, in two steps. See [how-to/key-move.md](how-to/key-move.md).
- OpenTelemetry wiring. The sample adds the `UiPath.Caching` activity source and meter, and a connection multiplexer factory that traces Redis commands. See [recipes/opentelemetry-multiplexer-factory.md](recipes/opentelemetry-multiplexer-factory.md).

The sample serves its endpoint list through Swagger UI at `/swagger`. The UI is enabled in the Development environment only.

## See also

- [quickstart.md](quickstart.md) for the equivalent wiring in your own service.
- [how-to/telemetry-and-strategies.md](how-to/telemetry-and-strategies.md) for the OpenTelemetry adapter and Redis instrumentation.
- [how-to/broadcast.md](how-to/broadcast.md) for the cross-node sync the sample exercises.
