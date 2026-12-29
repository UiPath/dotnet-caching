namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class KeyMoveNode
{
    internal const string RebuildRefusedAlert = "rebuild_refused";
    internal const string StateRebuiltAlert = "state_rebuilt";
    internal const string RedisUnavailable = "redis_unavailable";

    /// <summary>Rebuilds the group's lost state from its control records, under the lease and the turn the driver's steps take.</summary>
    internal async Task<KeyMoveRebuildResult> RebuildStateAsync(string group, string operatorId, string reason, CancellationToken cancellationToken)
    {
        var (result, detail) = await RebuildInTurnAsync(group, operatorId, reason, cancellationToken).ConfigureAwait(false);
        if (result == KeyMoveRebuildResult.Refused)
        {
            Alert(group, RebuildRefusedAlert, detail ?? string.Empty);
        }
        else if (result == KeyMoveRebuildResult.Rebuilt)
        {
            KeyMoveTelemetry.CountExceptionOperation(group, ApprovalKinds.RebuildState);
            Alert(group, StateRebuiltAlert, $"Operator {operatorId} rebuilt the state of {group} under {detail}: {reason}");
        }

        return result;
    }

    private async Task<(KeyMoveRebuildResult Result, string? Detail)> RebuildInTurnAsync(string group, string operatorId, string reason, CancellationToken cancellationToken)
    {
        if (!await Groups.TryEnterAsync(group, Setup.State.LeaseRenewInterval, _time, cancellationToken).ConfigureAwait(false))
        {
            return (KeyMoveRebuildResult.LeaseBusy, null);
        }

        try
        {
            var lease = _leases[group];
            if (!await lease.TryHoldAsync().ConfigureAwait(false))
            {
                return (KeyMoveRebuildResult.LeaseBusy, null);
            }

            var rebuild = new StateRebuild(MoveScripts.NewNonce(), operatorId, reason, await KnownEpochAsync(group, cancellationToken).ConfigureAwait(false));
            var sequence = new SequenceOptions(Ledger: _ledger, HoldsLease: () => lease.HoldsLease, Fence: lease.Fence);
            return await _wiring!.Recovery.RebuildAsync(group, rebuild, sequence, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (KeyMoveRebuildResult.Refused, RedisUnavailable);
        }
        finally
        {
            Groups.Exit(group);
        }
    }

    // The highest epoch any node says it acts on, or did before it took its acknowledgement back. Records below it lost steps of the move.
    // A node writes its entry to each server of an instance move on its own, so a later epoch can be left on the source alone.
    private async Task<long> KnownEpochAsync(string group, CancellationToken cancellationToken)
    {
        var nodes = await AdvertsAsync(cancellationToken).ConfigureAwait(false) ?? [];
        if (OnInstances(group) && InstanceParts?.Gates is { } gates)
        {
            nodes = [.. nodes, .. await gates.SourceAdverts.ReadAsync(cancellationToken).ConfigureAwait(false)];
        }

        return nodes.Select(node => Math.Max(node.IdentityOf(group)?.Ep ?? 0, node.LastDurableOf(group) ?? 0)).Append(Monitor.LastDurable(group)?.Ep ?? 0).Max();
    }
}
