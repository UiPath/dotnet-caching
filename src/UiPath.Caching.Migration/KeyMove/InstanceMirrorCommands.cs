namespace UiPath.Caching.Migration.KeyMove;

// The recovery of an instance move settles its source authority itself; the operator only drops a destination mirror the authority left behind.
/// <summary>The operator's claim commands on the destination mirror of an instance move.</summary>
internal sealed class InstanceMirrorCommands(Func<Task<ClaimRecord>> readAuthority, ClaimStore mirror) : IClaimCommands
{
    private const string AuthorityKind = "im:";
    private const string MirrorKind = "imd:";

    public async Task<ClaimCommandOutcome> ReleaseAsync(string group, string expected, string confirm, CancellationToken cancellationToken)
    {
        if (confirm.Length == 0 || ClaimGrammar.Parse(expected) is not { IsMalformed: false } shown)
        {
            return ClaimCommandOutcome.Refused;
        }

        var authority = (await readAuthority().ConfigureAwait(false)).Moves.GetValueOrDefault(AuthorityKind + group);
        if (authority is null || authority.Token != shown.Token || !Settled(authority))
        {
            return ClaimCommandOutcome.Refused;
        }

        // The drop compares the mirror with the exact value shown, so a claim written after the authority read stays.
        return ClaimOperator.ToOutcome(await mirror.DropAsync(MirrorKind + group, expected, confirm).ConfigureAwait(false));
    }

    public Task<ClaimCommandOutcome> CertifyAsync(string group, string expected, string confirm, CancellationToken cancellationToken) =>
        Task.FromResult(ClaimCommandOutcome.Refused);

    public async Task<string?> ReadAsync(string group) => (await mirror.ReadAsync().ConfigureAwait(false)).ValueOf(MirrorKind + group);

    private static bool Settled(ClaimValue authority) =>
        authority.Status == ClaimGrammar.Idle || (authority.Status == ClaimGrammar.Closed && authority.Cert.Length > 0);
}
