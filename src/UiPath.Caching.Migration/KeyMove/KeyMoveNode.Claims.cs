namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class KeyMoveNode
{
    private const string WaitSkippedAlert = "wait_skipped";
    private const string ClaimWaitDetail = "claim";
    private volatile IClaimCommands? _claims;

    /// <summary>Raises <c>wait_skipped{claim}</c> for an outcome no replica confirmed.</summary>
    internal static ClaimCommandOutcome Reported(string group, ClaimCommandOutcome outcome, Action<KeyMoveAlert>? alert)
    {
        if (outcome == ClaimCommandOutcome.DoneUnconfirmed)
        {
            alert?.Invoke(new KeyMoveAlert(group, WaitSkippedAlert, ClaimWaitDetail));
        }

        return outcome;
    }

    /// <summary>Runs a claim command on <paramref name="claims"/>, refused when the node keeps none.</summary>
    internal static async Task<ClaimCommandOutcome> RunClaimAsync(IClaimCommands? claims, string group, Func<IClaimCommands, Task<ClaimCommandOutcome>> run, Action<KeyMoveAlert>? alert) =>
        claims is not null ? Reported(group, await run(claims).ConfigureAwait(false), alert) : ClaimCommandOutcome.Refused;

    /// <summary>Deletes the group's claim field while it holds <paramref name="expected"/>; refused when the node keeps no claim.</summary>
    internal Task<ClaimCommandOutcome> ReleaseClaimAsync(string group, string expected, string confirm, CancellationToken cancellationToken) =>
        RunClaimAsync(group, claims => claims.ReleaseAsync(group, expected, confirm, cancellationToken));

    /// <summary>Settles the group's open claim field with the end its move shows; refused when the node keeps no claim.</summary>
    internal Task<ClaimCommandOutcome> CertifyClaimAsync(string group, string expected, string confirm, CancellationToken cancellationToken) =>
        RunClaimAsync(group, claims => claims.CertifyAsync(group, expected, confirm, cancellationToken));

    /// <summary>The exact value of the group's claim field the commands act on; null when it is absent or the node keeps no claim.</summary>
    internal async Task<string?> ReadClaimAsync(string group) => _claims is { } claims ? await claims.ReadAsync(group).ConfigureAwait(false) : null;

    private Task<ClaimCommandOutcome> RunClaimAsync(string group, Func<IClaimCommands, Task<ClaimCommandOutcome>> run) => RunClaimAsync(_claims, group, run, Setup.Alert);
}
