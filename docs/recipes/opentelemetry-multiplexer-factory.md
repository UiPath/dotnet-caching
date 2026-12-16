# OpenTelemetry `IConnectionMultiplexerFactory`

A custom `IConnectionMultiplexerFactory` can register each new `IConnectionMultiplexer` with the OpenTelemetry StackExchange.Redis instrumentation, so Redis commands show up in OpenTelemetry spans.

## When to use

- You want Redis commands to appear as spans (alongside HTTP, database and other spans), on top of the cache signals the `.AddOpenTelemetry()` adapter emits.
- You need a single integration point for Redis instrumentation that survives connection failures and reconnects.

## Code

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using OpenTelemetry.Instrumentation.StackExchangeRedis;
using StackExchange.Redis;
using UiPath.Caching.Redis;

public class OpenTelemetryConnectionMultiplexerFactory(
    IOptions<RedisConnectionOptions> redisOptions,
    IServiceProvider serviceProvider) : IConnectionMultiplexerFactory
{
    public async ValueTask<IConnectionMultiplexer> CreateAsync(ConfigurationOptions configuration, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var connection = redisOptions.Value.ConnectionFactory is { } factory
            ? await factory(configuration, cancellationToken)
            : await ConnectionMultiplexer.ConnectAsync(configuration);
        serviceProvider.GetService<StackExchangeRedisInstrumentation>()
            ?.AddConnection(connection);
        return connection;
    }
}
```

Wire in code:

```csharp
using OpenTelemetry.Trace;
using UiPath.Caching.CloudEvents;
using UiPath.Caching.Config;
using UiPath.Caching.Polly;
using UiPath.Caching.Redis;

builder.Services
    .AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddRedisInstrumentation(opt => opt.SetVerboseDatabaseStatements = true));

var section = builder.Configuration.GetSection("Caching");
builder.Services.AddCaching(
    section,
    b =>
    {
        b.Services.AddTransient<IConnectionMultiplexerFactory,
            OpenTelemetryConnectionMultiplexerFactory>();
        b.AddRedisConnection()
         .AddBroadcast()
         .AddRedis()
         .AddInMemoryRedis()
         .AddMemory()
         .AddResilienceStrategies()
         .AddCloudEvents();
        // .AddOpenTelemetry() (cache signals) is independent; this factory adds Redis command spans.
    },
    options => section.Bind(options));   // bind root CacheOptions (KeyNamespace, DefaultCache, ...)
```

Or set the type in appsettings. The library resolves it with `Type.GetType(string)` and replaces the default factory:

```jsonc
"Caching": {
  "Connections": {
    "Redis": {
      "ConnectionMultiplexerFactoryType":
        "MyApp.Telemetry.OpenTelemetryConnectionMultiplexerFactory, MyApp.Telemetry"
    }
  }
}
```

## Notes

The library calls the factory once per multiplexer it creates. Most apps have one connection. If the library reconnects after a failure (planned maintenance, transient errors), it calls the factory again with new `ConfigurationOptions`. Your `AddConnection` call then fires for each new multiplexer, which keeps the instrumentation current.

The factory resolves `StackExchangeRedisInstrumentation` with `IServiceProvider.GetService<>(...)`, so it works even if OpenTelemetry has not been registered yet (the `?.AddConnection(...)` short-circuits). Normally OpenTelemetry is registered before the caching builder runs, and the null-safe call guards against startup-order bugs.

The factory delegates to `redisOptions.Value.ConnectionFactory` if it is set (usually it is null), and otherwise calls `ConnectionMultiplexer.ConnectAsync(configuration)`. You can therefore layer further connection customization through the `ConnectionFactory` hook without giving up the instrumentation.

The library parses the `ConnectionMultiplexerFactoryType` string with `Type.GetType(string)`, so it must be the assembly-qualified name of your factory class, for example `MyApp.Telemetry.OpenTelemetryConnectionMultiplexerFactory, MyApp.Telemetry`. A name without the assembly does not resolve.

## When not to use

- You only need cache signals (hit and miss, events, exceptions) and not raw Redis command spans. `.AddOpenTelemetry()` on the caching builder covers that on its own. This factory is the optional Redis-command layer.
- You have the StackExchange.Redis profiler enabled (`ProfilerEnabled: true`). Redis command instrumentation and the profiler both claim the single profiler callback per multiplexer, so set `ProfilerEnabled: false` when you use this factory.
- You do not use OpenTelemetry at all. Without an instrumentation to add the connection to, the factory does nothing.

## See also

- [how-to/telemetry-and-strategies.md](../how-to/telemetry-and-strategies.md)
- [recipes/custom-telemetry-provider.md](custom-telemetry-provider.md)
