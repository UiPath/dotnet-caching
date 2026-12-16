# Redis health check

Wire the shipped `RedisHealthCheck` so the ASP.NET Core health endpoint (typically `/healthz`) reports unhealthy when the Redis connection is unhealthy. It stays healthy during routine Azure Redis planned-maintenance windows that the library handles.

## When to use

- Any service that exposes a Kubernetes or load-balancer health probe and uses Redis-backed caching.
- You want the probe to fail when the multiplexer cannot reach Redis, so the orchestrator stops sending traffic. You do not want it to fail during planned-maintenance failovers, where the library has its own grace period.

## Code

```csharp
using Microsoft.Extensions.Diagnostics.HealthChecks;
using UiPath.Caching.Redis;

builder.Services.AddHealthChecks()
    .Add(new HealthCheckRegistration(
        name: "redis",
        factory: sp => new RedisHealthCheck(
            sp.GetRequiredService<IRedisConnector>(),
            sp.GetRequiredService<IRedisPlannedMaintenance>()),
        failureStatus: default,        // HealthStatus.Unhealthy
        tags: default,
        timeout: TimeSpan.FromSeconds(3)));

app.MapHealthChecks("/healthz");
```

## Notes

`RedisHealthCheck` resolves two dependencies registered by `AddRedisConnection()`:

- `IRedisConnector` is the connection multiplexer wrapper. The check pings Redis through it.
- `IRedisPlannedMaintenance` is the planned-maintenance state tracker. During a planned failover the check returns healthy even if the multiplexer is briefly reconnecting, so the orchestrator does not pull traffic during routine maintenance.

A 3-second timeout is a reasonable value. It is longer than a typical ping (under 100 ms) but short enough that a hung Redis does not keep the probe waiting.

A healthy ping result carries these data keys (the planned-maintenance result has none): `Latency` (the ping time in milliseconds) and the multiplexer's `ConnectionMultiplexer.IsConnected`, `ConnectionMultiplexer.IsConnecting`, `ConnectionMultiplexer.OperationCount`, `ConnectionMultiplexer.Status` and `ConnectionMultiplexer.DisconnectedEndPoints` (a `;`-joined `host:port` list). A green probe can therefore still show a node the multiplexer cannot reach. A discovered node that stays in that list after a cluster patch is what [stale endpoint detection](../how-to/resilience.md#redis-connection-self-healing) removes by rebuilding the connection; the health check does not need to fail for that to happen.

`IRedisPlannedMaintenance.InProgress` becomes `true` two ways. Azure Cache for Redis Basic/Standard/Premium publish the `AzureRedisEvents` channel, and a node going away there starts the probe loop that holds the state open. Redis Enterprise and Redis Cloud instead send RESP3 push notifications on the connection carrying commands, and one of those opens a window for as long as the client relaxes its own timeouts; that route is opt-in through `MaintenanceNotifications` (see [resilience.md](../how-to/resilience.md#redis-connection-self-healing)). Azure Managed Redis is recognised as a push provider but its servers do not emit these yet, so until that rollout lands the check there behaves as if no maintenance tracker were registered.

## When not to use

- Services that use `AddMemory()` only (no Redis). `IRedisConnector` is not registered, so use a no-op check instead.
- Services that already publish Redis health through a separate channel, such as a sidecar agent that probes Redis directly. A duplicate signal adds noise.

## See also

- [quickstart.md](../quickstart.md)
- [sample-app.md](../sample-app.md)
