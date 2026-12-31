namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    /// <summary>Stores a mode over <paramref name="expected"/> (null: no key), only while the claim field in its slot holds the status and token, and the state still holds the approval of <paramref name="held"/>.</summary>
    public async Task<bool> SwapReplicaModeAsync(RedisKey claim, RedisKey mode, RedisKey state, ReplicaModeClaim held, RedisValue expected, string value)
    {
        var field = "imd:" + held.Group;
        RedisKey[] keys = held.Approval is null ? [claim, mode] : [claim, mode, state];
        keys = held.Lease is { } lease ? [.. keys, lease.Key] : keys;
        var reply = await EvaluateAsync(ClaimScripts.SwapMode, keys, [field, held.Status, held.Token, expected.IsNull ? "0" : "1", expected.IsNull ? RedisValue.EmptyString : expected, value, held.Approval?.StateId ?? string.Empty, held.Approval?.Modes ?? string.Empty, held.Lease?.Token ?? string.Empty]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == 1;
        }

        return await WatchedAsync(() => SwapWatchedAsync(claim, mode, state, held, expected, value)).ConfigureAwait(false) == 1;
    }

    /// <summary>Deletes both replica modes in one step, and only while the claim in their slot shows no open instance move.</summary>
    public async Task<bool> ClearReplicaModesAsync(RedisKey claim, RedisKey source, RedisKey destination)
    {
        var reply = await EvaluateAsync(ClaimScripts.ClearModes, [claim, source, destination], []).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == 1;
        }

        return await WatchedAsync(async () =>
        {
            var entries = await _db.HashGetAllAsync(claim, Master).ConfigureAwait(false);
            var record = ClaimRecord.From([.. entries.Select(entry => KeyValuePair.Create(entry.Name.ToString(), entry.Value.ToString()))]);
            if (record.Live.Any(move => move.Key.StartsWith("im", StringComparison.Ordinal)))
            {
                return 0;
            }

            // The length and every value: a pend since the read, in a new field or over a settled one, aborts the delete.
            var transaction = _db.CreateTransaction();
            transaction.AddCondition(Condition.HashLengthEqual(claim, entries.Length));
            foreach (var entry in entries)
            {
                transaction.AddCondition(Condition.HashEqual(claim, entry.Name, entry.Value));
            }

            var queued = new List<Task> { transaction.KeyDeleteAsync([source, destination], Master) };
            return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? 1 : null;
        }).ConfigureAwait(false) == 1;
    }

    // The script's checks as reads and then as conditions on the EXEC.
    private async Task<long?> SwapWatchedAsync(RedisKey claim, RedisKey mode, RedisKey state, ReplicaModeClaim held, RedisValue expected, string value)
    {
        var field = "imd:" + held.Group;
        var claimed = await _db.HashGetAsync(claim, field, Master).ConfigureAwait(false);
        var current = await _db.StringGetAsync(mode, Master).ConfigureAwait(false);
        if (ClaimGrammar.Parse((string?)claimed) is not { } row || row.Status != held.Status || row.Token != held.Token || current.IsNull != expected.IsNull || current != expected)
        {
            return 0;
        }

        if (held.Lease is { } lease && !await HoldsFenceAsync(lease).ConfigureAwait(false))
        {
            return 0;
        }

        var transaction = _db.CreateTransaction();
        AddFence(transaction, held.Lease);
        if (held.Approval is { } approval)
        {
            if (!await HoldsApprovalAsync(state, approval).ConfigureAwait(false))
            {
                return 0;
            }

            transaction.AddCondition(Condition.HashEqual(state, StateFields.Id, approval.StateId));
            transaction.AddCondition(Condition.HashNotEqual(state, StateFields.CommitBegun, approval.StateId));
            transaction.AddCondition(Condition.HashEqual(state, StateFields.ApprovedReplicaModes, approval.Modes));
        }

        transaction.AddCondition(Condition.HashEqual(claim, field, claimed));
        transaction.AddCondition(expected.IsNull ? Condition.KeyNotExists(mode) : Condition.StringEqual(mode, expected));
        var queued = new List<Task> { transaction.StringSetAsync(mode, value, flags: Master) };
        return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? 1 : null;
    }

    private async Task<bool> HoldsApprovalAsync(RedisKey state, ReplicaModeApproval approval)
    {
        var fields = await _db.HashGetAsync(state, [StateFields.Id, StateFields.CommitBegun, StateFields.ApprovedReplicaModes], Master).ConfigureAwait(false);
        return fields[0] == approval.StateId && fields[1] != approval.StateId && fields[2] == approval.Modes;
    }
}
