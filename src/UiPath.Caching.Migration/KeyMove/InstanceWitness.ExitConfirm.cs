namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceWitness
{
    internal Task<long> ConfirmExitSettleAsync(string group, ExitSettleRecord settle) =>
        ExitCheckpointRecords(group, settle.Kept) is { } keys
            ? scripts(settle.Kept).ConfirmExitSettleAsync(
                keys.Control, settle.CopiedId, settle.FenceEp, settle.KeptGeneration, placement.Marks?.Guard(settle.Kept, group, ServerGeneration.TryParse(settle.KeptGeneration)))
            : Task.FromResult(MoveScripts.ExpectationFailed);

    internal async Task<(ExitReceipt? Receipt, string? Reason)> FenceExitAsync(string group, RecordSide side, CheckpointKeys keys, string expectedId, long expectedEp, long fenceEp)
    {
        var guard = placement.Marks is { } marks ? await marks.GuardNowAsync(side, group, CancellationToken.None).ConfigureAwait(false) : null;
        return await scripts(side).FenceExitAsync(keys, expectedId, expectedEp, fenceEp, guard).ConfigureAwait(false);
    }

    internal Task<long> ReleaseExitSettleAsync(string group, ExitSettleRecord settle, LeaseFence lease, bool keptEntered = false) =>
        ExitCheckpointRecords(group, RecordSide.Dst) is { } keys
            ? scripts(RecordSide.Dst).ExitReleaseAsync(placement.State(group).Key, lease, keys.Control, settle, settle.KeptGeneration, keptEntered)
            : Task.FromResult(MoveScripts.ExpectationFailed);

    internal async Task<bool> ClearDestinationSweepAsync(string group, string id, LeaseFence? lease) =>
        await scripts(RecordSide.Dst).FieldsAsync(placement.State(group).Key, id, [], [StateFields.DestinationSweepPending], lease).ConfigureAwait(false) == MoveScripts.Written;

    /// <summary>Opens the settle of a released exit again on its confirmed generation, so the next pass adopts a new one or stops, under the id and the lease.</summary>
    internal async Task<bool> ReopenExitSettleAsync(string group, string id, LeaseFence lease) =>
        await scripts(RecordSide.Dst).FieldsAsync(
            placement.State(group).Key, id, [(StateFields.ExitSettle, id)], [StateFields.ExitSettleConfirmed], lease).ConfigureAwait(false) == MoveScripts.Written;
}
