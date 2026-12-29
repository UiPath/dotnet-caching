namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Stores the count of the standard keys a start's purges have reserved, and proves it on every replica of the master that holds the state.
/// The deletes run on other masters, so a state master that fails after them must not come back with the count from before: the next leader would delete what the start accepted a second time.
/// Every write of the count names the reservation it follows, so a leader that comes back after another one wrote the count changes nothing: a lease keeps its token over a gap, and the token alone does not tell the two apart.</summary>
internal sealed class PurgeLedger(IStateTopology topology, MoveKeyNames names, KeyMoveStateOptions options, TimeProvider time, RedisKey? mark = null)
{
    /// <summary>Writes the count and the reservation that made it, under the identity and the lease of <paramref name="guard"/> and only while the state still holds <paramref name="held"/>; true only once every replica has it, or the master is set up with none.</summary>
    public Task<bool> ReserveAsync(string group, DataGuard guard, PurgeMark held, PurgeMark next, CancellationToken cancellationToken)
    {
        var key = names.State(group);
        void Write(ITransaction transaction)
        {
            Bind(transaction, key, guard);
            transaction.AddCondition(Held(key, StateFields.StandardPurged, held.Count));
            transaction.AddCondition(Held(key, StateFields.StandardReserve, held.Reserve));
            _ = transaction.HashSetAsync(key, [new HashEntry(StateFields.StandardPurged, next.Count), new HashEntry(StateFields.StandardReserve, next.Reserve)], CommandFlags.DemandMaster);
        }

        async Task<bool> Confirmed(MasterLayout master) =>
            await new ConfirmedWriter(topology, options, time, mark: mark).WriteAsync(master, key, control: false, Write, cancellationToken, everyReplica: true).ConfigureAwait(false) is not null;

        return RunAsync(key, Confirmed, cancellationToken);
    }

    /// <summary>Lowers the count to what was deleted, only while the state still holds the reservation <paramref name="reserve"/>; false when it holds another, which a later purge made.
    /// The write is not proved on a replica: a master that loses it comes back with the higher count, under which less is deleted.</summary>
    public Task<bool> ReleaseAsync(string group, DataGuard guard, string reserve, long spent, CancellationToken cancellationToken)
    {
        var key = names.State(group);
        async Task<bool> Written(MasterLayout master)
        {
            await using var channel = await topology.OpenAsync(master.Endpoint, cancellationToken).ConfigureAwait(false);
            var transaction = channel.StateDatabase.CreateTransaction();
            Bind(transaction, key, guard);
            transaction.AddCondition(Condition.HashEqual(key, StateFields.StandardReserve, reserve));
            _ = transaction.HashSetAsync(key, StateFields.StandardPurged, PurgeMark.Text(spent), When.Always, CommandFlags.DemandMaster);
            return await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false);
        }

        return RunAsync(key, Written, cancellationToken);
    }

    private static void Bind(ITransaction transaction, RedisKey key, DataGuard guard)
    {
        transaction.AddCondition(Condition.HashEqual(key, StateFields.Id, guard.Id));
        if (guard.Fence is { } fence)
        {
            transaction.AddCondition(Condition.StringEqual(fence.Key, fence.Token));
        }
    }

    private static Condition Held(RedisKey key, string field, string value) =>
        value.Length == 0 ? Condition.HashNotExists(key, field) : Condition.HashEqual(key, field, value);

    private async Task<bool> RunAsync(RedisKey key, Func<MasterLayout, Task<bool>> write, CancellationToken cancellationToken)
    {
        var slot = names.SlotOf(key.ToString());
        try
        {
            var layout = await topology.ReadLayoutAsync(cancellationToken).ConfigureAwait(false);
            return !layout.Unsettled.Contains(slot) && await write(layout.MasterAt(layout.OwnerOf(slot))).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }
}
