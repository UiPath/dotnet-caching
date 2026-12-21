using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Stores the count of the standard keys a start's purges have reserved, and proves it on a replica of the master that holds the state.
/// The deletes run on other masters, so a state master that fails after them must not come back with the count from before: the next leader would delete what the start accepted a second time.</summary>
internal sealed class PurgeLedger(IStateTopology topology, MoveKeyNames names, KeyMoveStateOptions options, TimeProvider time)
{
    /// <summary>Writes the count under the identity and the lease of <paramref name="guard"/>; true only once a replica has it, or the master is set up with none.</summary>
    public async Task<bool> ReserveAsync(string group, DataGuard guard, long spent, CancellationToken cancellationToken)
    {
        var key = names.State(group);
        var slot = HashSlot.Of(key.ToString());
        void Write(ITransaction transaction)
        {
            transaction.AddCondition(Condition.HashEqual(key, StateFields.Id, guard.Id));
            if (guard.Fence is { } fence)
            {
                transaction.AddCondition(Condition.StringEqual(fence.Key, fence.Token));
            }

            _ = transaction.HashSetAsync(key, StateFields.StandardPurged, spent.ToString(CultureInfo.InvariantCulture), When.Always, CommandFlags.DemandMaster);
        }

        try
        {
            var layout = await topology.ReadLayoutAsync(cancellationToken).ConfigureAwait(false);
            return !layout.Unsettled.Contains(slot)
                && await new ConfirmedWriter(topology, options, time).WriteAsync(layout.MasterAt(layout.OwnerOf(slot)), key, control: false, Write, cancellationToken).ConfigureAwait(false) is not null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }
}
