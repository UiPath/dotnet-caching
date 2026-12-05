using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    private const string QuarantineReported = "wr:quarantine-reported";

    private const string MarkQuarantineReportedScript = """
        if redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        local state = redis.call('HMGET', KEYS[1], 'id', 'wr:quarantine', ARGV[3])
        if state[1] ~= ARGV[2] or state[2] ~= ARGV[2] then return -1 end
        if state[3] == ARGV[2] then return 2 end
        redis.call('HSET', KEYS[1], ARGV[3], ARGV[2])
        redis.call('HDEL', KEYS[1], 'wr:admitted', 'wr:admitted-id', 'wr:quarantined-repair')
        return 1
        """;

    private const string ReviseReleaseScopeScript = """
        if redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        local state = redis.call('HMGET', KEYS[1], 'id', 'dur', 'wr:quarantine-release', ARGV[3], ARGV[6])
        if state[1] ~= ARGV[2] or state[2] ~= '0' or state[3] ~= ARGV[2] then return 0 end
        if (state[4] or '') ~= ARGV[4] or (state[5] or '') ~= ARGV[7] then return 0 end
        redis.call('HSET', KEYS[1], ARGV[3], ARGV[5], 'wr:id', ARGV[2])
        redis.call('HDEL', KEYS[1], ARGV[6])
        return 1
        """;

    internal static RecordOp ReviseReleaseScopeOp(RedisKey state, string id, InstanceWitness.ReleaseScopeChange change, LeaseFence fence) => new(
        state,
        transaction => transaction.ScriptEvaluateAsync(ReviseReleaseScopeScript, [state, fence.Key], [fence.Token, id, change.Field, change.Previous, change.Next, change.ProgressField, change.Progress], Master),
        held => PlanReleaseScope(state, id, held, change, fence),
        held => IsIdentityPending(held, id, InstanceWitness.QuarantineRelease) && Field(held, change.Field) == change.Next && RawField(held, change.ProgressField).IsNull,
        fence);

    internal async Task<long> MarkQuarantineReportedAsync(RedisKey state, string id, LeaseFence fence)
    {
        var reply = await EvaluateAsync(MarkQuarantineReportedScript, [state, fence.Key], [fence.Token, id, QuarantineReported]).ConfigureAwait(false);
        return reply is not null ? (long)reply : await WatchedAsync(TryMarkAsync).ConfigureAwait(false);

        async Task<long?> TryMarkAsync()
        {
            if (!await HoldsFenceAsync(fence).ConfigureAwait(false))
            {
                return LeaseNotHeld;
            }

            var fields = await _db.HashGetAsync(state, [StateFields.Id, InstanceWitness.QuarantineIdentity, QuarantineReported], Master).ConfigureAwait(false);
            if (fields[0] != id || fields[1] != id)
            {
                return IdentityMismatch;
            }

            if (fields[2] == id)
            {
                return Repeated;
            }

            var transaction = _db.CreateTransaction();
            AddFence(transaction, fence);
            transaction.AddCondition(Condition.HashEqual(state, StateFields.Id, id));
            transaction.AddCondition(Condition.HashEqual(state, InstanceWitness.QuarantineIdentity, id));
            transaction.AddCondition(Condition.HashEqual(state, QuarantineReported, fields[2]));
            var write = transaction.HashSetAsync(state, QuarantineReported, id, When.Always, Master);
            var clear = transaction.HashDeleteAsync(state, [StateFields.RecoveryAdmission, StateFields.RecoveryAdmissionId, InstanceWitness.QuarantinedRepair], Master);
            return await ExecuteAllAsync(transaction, [write, clear]).ConfigureAwait(false) ? Written : null;
        }
    }

    private static ConditionPlan PlanReleaseScope(RedisKey state, string id, HashEntry[] held, InstanceWitness.ReleaseScopeChange change, LeaseFence fence)
    {
        var old = RawField(held, change.Field);
        var progress = RawField(held, change.ProgressField);
        if (!IsIdentityPending(held, id, InstanceWitness.QuarantineRelease) || old.ToString() != change.Previous || progress.ToString() != change.Progress)
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        var conditions = WithFence(
            fence,
            Condition.HashEqual(state, StateFields.Id, id),
            Condition.HashEqual(state, StateFields.Durable, "0"),
            Condition.HashEqual(state, InstanceWitness.QuarantineRelease, id),
            Condition.HashEqual(state, change.Field, old),
            Condition.HashEqual(state, change.ProgressField, progress));
        return new ConditionPlan(Written, conditions, transaction =>
        {
            _ = transaction.HashSetAsync(state, [new(change.Field, change.Next), new(InstanceWitness.RepairIdentity, id)], Master);
            _ = transaction.HashDeleteAsync(state, change.ProgressField, Master);
        });
    }
}
