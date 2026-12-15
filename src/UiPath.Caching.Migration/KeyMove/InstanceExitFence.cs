namespace UiPath.Caching.Migration.KeyMove;

internal sealed class InstanceExitFence(InstanceWitness witness)
{
    internal const string RequiresSingleControlSlot = "exit_fence_requires_single_control_slot";

    internal Task<(ExitReceipt? Receipt, string? Reason)> FenceAsync(string group, RecordSide side, string expectedId, long expectedEp, long fenceEp)
    {
        if (witness.ExitCheckpointRecords(group, side) is not { } keys)
        {
            return Task.FromResult<(ExitReceipt?, string?)>((null, RequiresSingleControlSlot));
        }

        return witness.ScriptsOf(side).FenceExitAsync(keys, expectedId, expectedEp, fenceEp);
    }
}
