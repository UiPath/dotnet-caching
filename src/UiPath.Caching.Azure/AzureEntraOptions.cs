namespace UiPath.Caching.Azure;

/// <summary>Options for Microsoft Entra ID authentication against Azure (Managed) Redis.</summary>
[ExcludeFromCodeCoverage]
public sealed class AzureEntraOptions
{
    /// <summary>The credential used to acquire Entra tokens. Takes precedence over all managed-identity settings below.</summary>
    public TokenCredential? Credential { get; set; }

    /// <summary>Client id of a user-assigned managed identity, used when both <see cref="Credential"/> and <see cref="ManagedIdentityOptions"/> are null. To combine it with other credential options, leave this null and put the identity in <see cref="ManagedIdentityOptions"/>.</summary>
    public string? ManagedIdentityClientId { get; set; }

    /// <summary>Options for the managed identity credential, carrying the target identity itself (system-assigned by default). Used when <see cref="Credential"/> is null; when set, <see cref="ManagedIdentityClientId"/> is ignored.</summary>
    public ManagedIdentityCredentialOptions? ManagedIdentityOptions { get; set; }

    /// <summary>Force TLS on the connection. Defaults to <c>true</c>.</summary>
    public bool RequireSsl { get; set; } = true;

    /// <summary>Negotiate RESP3 so Entra pub/sub stays on the re-authenticated connection. Defaults to <c>true</c>.</summary>
    public bool RequireResp3 { get; set; } = true;
}
