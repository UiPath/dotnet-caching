# Azure Managed Redis with Microsoft Entra ID

Authenticate to Azure Cache for Redis or Azure Managed Redis with a Microsoft Entra ID identity (managed identity, workload identity or service principal) instead of an access key. Use the `UiPath.Caching.Azure` package and call `AddAzureEntraAuthentication()` on the caching builder (the `b` in `services.AddCaching(..., b => ...)`).

## When to use

- Your Redis is Azure Managed Redis / Azure Cache for Redis with Entra (Azure AD) authentication enabled.
- You want passwordless auth via a managed identity, with tokens refreshed automatically.

## Install

```bash
dotnet add package UiPath.Caching.Azure
```

The core `UiPath.Caching` package does not depend on the Azure SDK. The Azure dependency lives only in `UiPath.Caching.Azure`.

`UiPath.Caching.Azure` needs `Microsoft.Azure.StackExchangeRedis` 4.0.0 or later. If your application references that package itself, use 4.0.0 there too. Its [release notes](https://github.com/Azure/Microsoft.Azure.StackExchangeRedis/releases/tag/4.0.0) list the renamed types. The class with the `ConfigureForAzure` methods is renamed too: `AzureCacheForRedis` is now `AzureRedis`.

## Code

Point the connection string at the Azure Redis endpoint (no key) and add Entra auth:

```csharp
using UiPath.Caching.Config;

var section = builder.Configuration.GetSection("Caching");
builder.Services.AddCaching(section, b =>
{
    b.AddRedisConnection()            // Connections:Redis:ConnectionString = "myamr.region.redis.azure.net:10000"
     .AddAzureEntraAuthentication()   // binds Caching:AzureEntra by default; empty section uses DefaultAzureCredential
     .AddRedis()
     .AddInMemoryRedis();
}, o => section.Bind(o));
```

Variants:

```csharp
using Azure.Identity;

// User-assigned managed identity
b.AddAzureEntraAuthentication(o => o.ManagedIdentityClientId = "<client-id>");

// Managed identity with Azure.Identity options, such as a sovereign cloud authority.
// The target identity lives inside ManagedIdentityCredentialOptions: pass a ManagedIdentityId to its
// constructor for a user-assigned identity, or omit it for the system-assigned identity. When
// ManagedIdentityOptions is set it takes precedence over ManagedIdentityClientId.
b.AddAzureEntraAuthentication(o =>
{
    o.ManagedIdentityOptions = new ManagedIdentityCredentialOptions(
        ManagedIdentityId.FromUserAssignedClientId("<client-id>"))
    {
        AuthorityHost = AzureAuthorityHosts.AzureGovernment,
    };
});

// Any Azure.Core TokenCredential (service principal, workload identity, chained, ...)
b.AddAzureEntraAuthentication(o =>
    o.Credential = new ClientSecretCredential("<tenant-id>", "<client-id>", "<client-secret>"));

// Bind from a custom config section name instead of the default "AzureEntra"
b.AddAzureEntraAuthentication("CustomAzureEntra");
```

Default config shape:

```json
{
  "Caching": {
    "AzureEntra": {
      "ManagedIdentityClientId": "<client-id>"
    }
  }
}
```

`ManagedIdentityOptions` is `Azure.Identity.ManagedIdentityCredentialOptions`; see Microsoft Learn
for the full option surface:
[ManagedIdentityCredentialOptions](https://learn.microsoft.com/dotnet/api/azure.identity.managedidentitycredentialoptions).
Binding `ManagedIdentityOptions` from configuration can set tuning such as `AuthorityHost`, but not the target identity. The identity is fixed on the `ManagedIdentityCredentialOptions` at construction, so a user-assigned identity with custom options must be configured in code (as above). From configuration, use `ManagedIdentityClientId` to select a user-assigned identity. Do not also set `ManagedIdentityOptions`, which takes precedence and drops the client id.

By default the start-up warm-up (`Caching:StartupWarmUp`, default `Background`) opens the connection at host startup and acquires an Entra token then, to warm the read paths. With `Caching:StartupWarmUp` set to `Off`, the connection is established lazily on first cache use. Set `RedisConnectionOptions.WarmUpOnStart = true` to open it at host startup either way. This is best-effort and never fails startup, so the first cache call does not pay the connection cost.

## Notes

- Token refresh is automatic. `UiPath.Caching.Azure` delegates to `Microsoft.Azure.StackExchangeRedis`, which refreshes the Entra token about 5 minutes before expiry and re-authenticates live connections. Long-running connections stay alive for days.
- The configurator runs once per connect. It runs each time the library creates a multiplexer, on the initial connect and after a `ForceReconnect`, so a reconnect picks up a freshly configured `ConfigurationOptions`.
- Credential precedence: `AzureEntraOptions.Credential` wins when supplied. Otherwise, if `ManagedIdentityOptions` is set, the library creates a `ManagedIdentityCredential` from that options object and ignores `ManagedIdentityClientId`. The identity is fixed on the `ManagedIdentityCredentialOptions` at construction (a `ManagedIdentityId` for a user-assigned identity, or the system-assigned identity by default). If `ManagedIdentityOptions` is `null`, a non-empty `ManagedIdentityClientId` selects a user-assigned managed identity. Otherwise the library falls back to `DefaultAzureCredential`.
- The CLI reaches the endpoint, but Redis authorizes the identity. If `az redisenterprise test-connection --auth entra` prints `Successfully connected` and then fails `PING` with `invalid username-password pair`, network and TLS work but the database does not accept the Entra object id as a Redis user. Add or verify a database access-policy assignment for the object id printed by the CLI:

  ```powershell
  az redisenterprise database access-policy-assignment list `
    --resource-group <resource-group> `
    --cluster-name <cache-name> `
    --database-name default `
    --output table

  az redisenterprise database access-policy-assignment create `
    --resource-group <resource-group> `
    --cluster-name <cache-name> `
    --database-name default `
    --access-policy-assignment-name <alphanumeric-assignment-name> `
    --access-policy-name default `
    --object-id <object-id>
  ```

  The assignment name is an Azure resource name validated by the CLI. Use only letters and digits, without hyphens. For managed identities, appsettings uses the user-assigned identity client id, while the Redis access policy assignment uses the Entra object id (principal id).
- TLS is on by default (`AzureEntraOptions.RequireSsl`, default `true`), because Azure Managed Redis requires it. Set it to `false` only for non-TLS test endpoints.
- RESP3 is on by default (`AzureEntraOptions.RequireResp3`, default `true`). It sets `Protocol = Resp3` so pub/sub rides the main connection that the Azure extension re-authenticates. Under RESP2, StackExchange.Redis uses a separate subscription connection that cannot be re-authenticated in place. That connection drops when the Entra token expires, and broadcast messages can be missed during the reconnect. Set the option to `false` to keep the StackExchange.Redis connection-string default.
- Entra auth composes with custom factories. Auth is applied to the `ConfigurationOptions` before the `IConnectionMultiplexerFactory` runs, so it works alongside the [OpenTelemetry factory recipe](opentelemetry-multiplexer-factory.md).

## Custom authentication methods

Entra is one implementation of the core `IRedisConnectionConfigurator` extension point. To authenticate another way (AWS IAM, a custom token source, another cloud), implement the interface and register it. This needs no `UiPath.Caching.Azure` reference and no core change:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using StackExchange.Redis;
using UiPath.Caching.Redis;

public sealed class AwsIamRedisConfigurator : IRedisConnectionConfigurator
{
    public async ValueTask ConfigureAsync(ConfigurationOptions options, CancellationToken ct = default)
    {
        options.Ssl = true;
        options.Password = await GenerateAwsIamAuthTokenAsync(ct);
    }
}

// registration (inside your AddCaching builder callback)
b.Services.TryAddEnumerable(
    ServiceDescriptor.Singleton<IRedisConnectionConfigurator, AwsIamRedisConfigurator>());
```

## See also

- [recipes/cloud-iam-authentication.md](cloud-iam-authentication.md#the-seam)
- [recipes/opentelemetry-multiplexer-factory.md](opentelemetry-multiplexer-factory.md)
