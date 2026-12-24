namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    internal const long StateHeld = -17;

    internal const long CommitAlreadyBegun = -24;

    internal const long FieldChanged = -25;

    // KEYS 1 state, 2 fence (optional). ARGV 1 expected id (empty for none), 2 fence token, 3 a field (empty for none) that must hold ARGV 4 with the commit of that id not begun, 5 number of fields to set, then name and value pairs, then the names to delete. -24 is CommitAlreadyBegun, -25 FieldChanged.
    private const string FieldsScript = $$"""
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[2] then return -7 end
        if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
        if ARGV[1] ~= '' and redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return -1 end
        if ARGV[3] ~= '' then
            if redis.call('HGET', KEYS[1], '{{StateFields.CommitBegun}}') == ARGV[1] then return -24 end
            if redis.call('HGET', KEYS[1], ARGV[3]) ~= ARGV[4] then return -25 end
        end
        local n = tonumber(ARGV[5])
        for i = 1, n do redis.call('HSET', KEYS[1], ARGV[4 + 2 * i], ARGV[5 + 2 * i]) end
        for i = 6 + 2 * n, #ARGV do redis.call('HDEL', KEYS[1], ARGV[i]) end
        return 1
        """;

    // KEYS 1 state, 2 fence (optional). ARGV 1 id, 2 fence token. -17 is StateHeld.
    private const string SweptScript = $$"""
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[2] then return -7 end
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return -1 end
        local op = redis.call('HGET', KEYS[1], '{{StateFields.HoldOp}}')
        local auto = redis.call('HGET', KEYS[1], '{{StateFields.HoldAuto}}')
        if (op and op ~= '') or (auto and auto ~= '') then return -17 end
        redis.call('HSET', KEYS[1], '{{StateFields.Swept}}', ARGV[1])
        return 1
        """;

    private const string GuardScript = $$"""
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return 0 end
        if ARGV[2] ~= '' and redis.call('GET', KEYS[2]) ~= ARGV[2] then return -7 end
        if ARGV[3] == '1' and (redis.call('HGET', KEYS[1], 'st') ~= '{{KeyMoveStates.Off}}' or redis.call('HEXISTS', KEYS[1], 'moveId') == 1) then return -8 end
        return 1
        """;

    /// <summary>Whether the state still holds <paramref name="id"/> and the fence's lease is still the caller's; writes nothing.</summary>
    public async Task<long> GuardAsync(RedisKey state, string id, LeaseFence? fence, bool neverStarted = false)
    {
        var reply = await EvaluateAsync(GuardScript, KeysOf(state, fence), [id, fence?.Token ?? string.Empty, neverStarted ? "1" : "0"]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        if (await _db.HashGetAsync(state, StateFields.Id, Master).ConfigureAwait(false) != id)
        {
            return 0;
        }

        if (fence is not null && !await HoldsFenceAsync(fence).ConfigureAwait(false))
        {
            return LeaseNotHeld;
        }

        if (neverStarted && (await _db.HashGetAsync(state, StateFields.State, Master).ConfigureAwait(false) != KeyMoveStates.Off || await _db.HashExistsAsync(state, StateFields.MoveId, Master).ConfigureAwait(false)))
        {
            return GroupStarted;
        }

        return 1;
    }

    /// <summary>Sets and deletes plain fields of an existing state hash, only while its id is <paramref name="expectedId"/> when one is given, and with <paramref name="uncommittedAt"/> only while that field holds that value and the commit of the id has not begun; never creates the hash.</summary>
    public async Task<long> FieldsAsync(RedisKey state, string expectedId, IReadOnlyList<(string Field, string Value)> set, IReadOnlyList<string> delete, LeaseFence? fence = null, (string Field, string Value)? uncommittedAt = null)
    {
        RedisValue[] arguments = [expectedId, fence?.Token ?? string.Empty, uncommittedAt?.Field ?? string.Empty, uncommittedAt?.Value ?? string.Empty, set.Count, .. set.SelectMany(s => new RedisValue[] { s.Field, s.Value }), .. delete.Select(d => (RedisValue)d)];
        var reply = await EvaluateAsync(FieldsScript, KeysOf(state, fence), arguments).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(() => TryFieldsInTransactionAsync(state, expectedId, set, delete, fence, uncommittedAt)).ConfigureAwait(false);
    }

    /// <summary>Stores <c>lswept</c> under <paramref name="id"/>, only while the state holds that id, no hold is set and the fence's lease is the caller's.</summary>
    public async Task<long> StoreSweptAsync(RedisKey state, string id, LeaseFence? fence)
    {
        var reply = await EvaluateAsync(SweptScript, KeysOf(state, fence), [id, fence?.Token ?? string.Empty]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(async () =>
        {
            if (fence is not null && !await HoldsFenceAsync(fence).ConfigureAwait(false))
            {
                return LeaseNotHeld;
            }

            var fields = await _db.HashGetAsync(state, [StateFields.Id, StateFields.HoldOp, StateFields.HoldAuto], Master).ConfigureAwait(false);
            if (fields[0] != id)
            {
                return IdentityMismatch;
            }

            if (!fields[1].IsNullOrEmpty || !fields[2].IsNullOrEmpty)
            {
                return StateHeld;
            }

            var transaction = _db.CreateTransaction();
            var queued = new List<Task>();
            transaction.AddCondition(Condition.HashEqual(state, StateFields.Id, id));
            transaction.AddCondition(Condition.HashEqual(state, StateFields.HoldOp, fields[1]));
            transaction.AddCondition(Condition.HashEqual(state, StateFields.HoldAuto, fields[2]));
            AddFence(transaction, fence);
            QueueFieldChanges(transaction, state, [(StateFields.Swept, id)], [], queued);
            return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? Written : null;
        }).ConfigureAwait(false);
    }

    private static void QueueFieldChanges(ITransaction transaction, RedisKey state, IReadOnlyList<(string Field, string Value)> set, IReadOnlyList<string> delete, List<Task> queued)
    {
        foreach (var (field, value) in set)
        {
            queued.Add(transaction.HashSetAsync(state, field, value, When.Always, Master));
        }

        if (delete.Count > 0)
        {
            queued.Add(transaction.HashDeleteAsync(state, [.. delete.Select(d => (RedisValue)d)], Master));
        }

    }

    private async Task<long?> RefusedUncommittedAsync(RedisKey state, string expectedId, (string Field, string Value) held)
    {
        if (await _db.HashGetAsync(state, StateFields.CommitBegun, Master).ConfigureAwait(false) == expectedId)
        {
            return CommitAlreadyBegun;
        }

        return await _db.HashGetAsync(state, held.Field, Master).ConfigureAwait(false) != held.Value ? FieldChanged : null;
    }

    // One attempt without scripts; null when the transaction aborted on its conditions.
    private async Task<long?> TryFieldsInTransactionAsync(
        RedisKey state, string expectedId, IReadOnlyList<(string Field, string Value)> set, IReadOnlyList<string> delete, LeaseFence? fence, (string Field, string Value)? uncommittedAt)
    {
        if (fence is not null && !await HoldsFenceAsync(fence).ConfigureAwait(false))
        {
            return LeaseNotHeld;
        }

        if (!await _db.KeyExistsAsync(state, Master).ConfigureAwait(false))
        {
            return 0;
        }

        if (expectedId.Length > 0 && await _db.HashGetAsync(state, StateFields.Id, Master).ConfigureAwait(false) != expectedId)
        {
            return IdentityMismatch;
        }

        if (uncommittedAt is { } held && await RefusedUncommittedAsync(state, expectedId, held).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        var transaction = _db.CreateTransaction();
        var queued = new List<Task>();
        transaction.AddCondition(Condition.KeyExists(state));
        if (uncommittedAt is { } unchanged)
        {
            transaction.AddCondition(Condition.HashNotEqual(state, StateFields.CommitBegun, expectedId));
            transaction.AddCondition(Condition.HashEqual(state, unchanged.Field, unchanged.Value));
        }

        AddFence(transaction, fence);
        if (expectedId.Length > 0)
        {
            transaction.AddCondition(Condition.HashEqual(state, StateFields.Id, expectedId));
        }

        QueueFieldChanges(transaction, state, set, delete, queued);
        return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? Written : null;
    }
}
