namespace UiPath.Caching.Migration.KeyMove;

internal sealed class InstanceMirrorRepair(ClaimStore dstMirror, Func<string, bool> holdsLease, Action<string, string, string>? alert = null)
{
    private const string MirrorKind = "imd:";

    public Task<ClaimOutcome> RestoreOpenAsync(string group, string token, ClaimRecord observed, CancellationToken cancellationToken) =>
        StepAsync(group, () => dstMirror.RestoreOpenAsync(MirrorKind + group, token, InstanceMoveClaim.Descriptor, observed, confirm: false), cancellationToken);

    public Task<ClaimOutcome> CertifyAsync(string group, string token, long ep, bool swept, CancellationToken cancellationToken) =>
        StepAsync(group, () => dstMirror.CertifyAsync(MirrorKind + group, token, ep, swept, confirm: false), cancellationToken);

    public Task<ClaimOutcome> IdleAsync(string group, string token, CancellationToken cancellationToken) =>
        StepAsync(group, () => dstMirror.IdleAsync(MirrorKind + group, token, confirm: false), cancellationToken);

    public Task<ClaimOutcome> CloseAsync(string group, string token, CancellationToken cancellationToken) =>
        StepAsync(group, () => dstMirror.CloseAsync(MirrorKind + group, token, confirm: false), cancellationToken);

    private async Task<ClaimOutcome> StepAsync(string group, Func<Task<ClaimResult>> step, CancellationToken cancellationToken)
    {
        if (!holdsLease(group))
        {
            alert?.Invoke(group, "lease_lost", "the mirror repair was not sent");
            return ClaimOutcome.Failed;
        }

        try
        {
            var result = await step().ConfigureAwait(false);
            var outcome = InstanceMoveClaim.Map(result);
            if (result.Code is ClaimCodes.OtherGroup or ClaimCodes.OtherMove)
            {
                alert?.Invoke(group, "claim_conflict", $"the Dst claim record refused the mirror repair ({result.Code})");
            }
            else if (outcome == ClaimOutcome.Failed)
            {
                alert?.Invoke(group, "claim_mirror_unavailable", "the Dst mirror repair did not apply");
            }

            return outcome;
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            alert?.Invoke(group, "claim_mirror_unavailable", "the Dst mirror repair result could not be read");
            return ClaimOutcome.Failed;
        }
    }
}
