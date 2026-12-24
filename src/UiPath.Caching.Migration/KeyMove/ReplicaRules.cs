using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The <see cref="ReplicaRule"/> of each side: from the stored mode, and without one from the node's own probe.</summary>
internal sealed class ReplicaRules(IReplicaModes modes, Func<RecordSide, bool> probed) : IReplicaModes
{
    private readonly ConcurrentDictionary<RecordSide, ReplicaMode?> _read = new();

    public async Task<ReplicaMode?> ReadAsync(RecordSide side, CancellationToken cancellationToken) =>
        _read[side] = await modes.ReadAsync(side, cancellationToken).ConfigureAwait(false);

    public async Task<bool> SwapAsync(RecordSide side, ReplicaMode mode, ReplicaMode? replaces, ReplicaModeClaim claim, CancellationToken cancellationToken)
    {
        var swapped = await modes.SwapAsync(side, mode, replaces, claim, cancellationToken).ConfigureAwait(false);
        if (swapped)
        {
            _read[side] = mode;
        }

        return swapped;
    }

    public async Task<bool> ClearAsync(CancellationToken cancellationToken)
    {
        var cleared = await modes.ClearAsync(cancellationToken).ConfigureAwait(false);
        if (cleared)
        {
            _read.Clear();
        }

        return cleared;
    }

    /// <summary>Whether a write to the side waits for a replica; a mode that cannot be read is thrown.</summary>
    public async Task<bool> WaitsAsync(RecordSide side, CancellationToken cancellationToken) =>
        Waits(side, await ReadAsync(side, cancellationToken).ConfigureAwait(false));

    public Task<ReplicaRule> OfAsync(RecordSide side) => RuleAsync(side, probed);

    /// <summary>As <see cref="OfAsync"/>, but a side read as having no stored mode is not waited for.</summary>
    public Task<ReplicaRule> OfStoredAsync(RecordSide side) => RuleAsync(side, static _ => false);

    // Never throws: a rule that fails would stop a way-back write.
    private async Task<ReplicaRule> RuleAsync(RecordSide side, Func<RecordSide, bool> unstored)
    {
        ReplicaMode? mode;
        try
        {
            mode = await ReadAsync(side, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            KeyMoveTelemetry.CountReplicaModeUnreadable(side, ex.GetType().Name);
            mode = _read.GetValueOrDefault(side);

            // A mode that cannot be read is not a missing one.
            unstored = probed;
        }

        var waits = mode is { } stored ? stored == ReplicaMode.Confirmed : unstored(side);
        return waits ? ReplicaRule.Acknowledged : ReplicaRule.Unconfirmed;
    }

    private bool Waits(RecordSide side, ReplicaMode? mode) => mode is { } stored ? stored == ReplicaMode.Confirmed : probed(side);
}
