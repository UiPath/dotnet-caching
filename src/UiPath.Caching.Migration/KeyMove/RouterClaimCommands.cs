namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The operator's claim commands on the router claim of an in-place move.</summary>
internal sealed class RouterClaimCommands(ClaimOperator claims, ClaimStore store) : IClaimCommands
{
    public Task<ClaimCommandOutcome> ReleaseAsync(string group, string expected, string confirm, CancellationToken cancellationToken) =>
        claims.ReleaseAsync(RouterMoveClaim.Field(group), expected, confirm, cancellationToken);

    public Task<ClaimCommandOutcome> CertifyAsync(string group, string expected, string confirm, CancellationToken cancellationToken) =>
        claims.CertifyAsync(RouterMoveClaim.Field(group), expected, confirm, cancellationToken);

    public async Task<string?> ReadAsync(string group) => (await store.ReadAsync().ConfigureAwait(false)).ValueOf(RouterMoveClaim.Field(group));
}
