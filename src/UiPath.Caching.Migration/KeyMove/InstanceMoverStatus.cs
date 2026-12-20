namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The drain of an instance group, as its mover's certificate shows it: no inventory scan, and no residue, since the mover fails a key it cannot move.</summary>
internal sealed class InstanceMoverStatus(Func<string, InstanceGroupMover?> movers, IGenerationSource generations) : IMoverStatus
{
    private static readonly IReadOnlyDictionary<string, long> None = new Dictionary<string, long>();

    public async Task<DrainReport?> DrainAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        var residue = state.CacheIds.Distinct(StringComparer.Ordinal).ToDictionary(id => id, _ => 0L, StringComparer.Ordinal);
        return new DrainReport(await CertifiedAsync(group, state, cancellationToken).ConfigureAwait(false), residue, 0);
    }

    public Task<IReadOnlyDictionary<string, long>?> ResidueInventoryAsync(string group, StateRecord state, CancellationToken cancellationToken) => Task.FromResult<IReadOnlyDictionary<string, long>?>(None);

    // The certificate holds only for the instances as they are now: a failover since its confirming pass voids it.
    private async Task<bool> CertifiedAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (movers(group) is not { Certificate: { } certificate } mover)
        {
            return false;
        }

        try
        {
            var allowed = await mover.ReadAllowedAsync(cancellationToken).ConfigureAwait(false);
            return await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is { } now && certificate.IsCurrent(state, now, mover.ScanPlan, allowed?.Signature);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }
}
