using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    // KEYS 1 record, 2 lease (optional). ARGV 1 lease token, 2 id, 3 ep, then the fields that must be empty. A record already gone counts as dropped.
    private const string DropPendingScript = """
        -- drop pending bootstrap
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        if redis.call('EXISTS', KEYS[1]) == 0 then return 1 end
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[2] or redis.call('HGET', KEYS[1], 'ep') ~= ARGV[3] or
            redis.call('HGET', KEYS[1], 'dur') ~= '0' then return 0 end
        for i = 4, #ARGV do
          if (redis.call('HGET', KEYS[1], ARGV[i]) or '') ~= '' then return 0 end
        end
        redis.call('DEL', KEYS[1])
        return 1
        """;

    private static readonly string[] PendingStateMarks = [StateFields.CommitBegun];

    private static readonly string[] PendingControlMarks = [InstanceWitness.RepairIdentity, InstanceWitness.QuarantineIdentity, InstanceWitness.QuarantineRelease];

    /// <summary>Deletes the non-durable bootstrap state <paramref name="id"/> at <paramref name="ep"/> while the lease is the caller's and no commit has begun.</summary>
    internal static RecordOp DropPendingStateOp(RedisKey key, string id, long ep, LeaseFence fence) => DropPendingOp(key, id, ep, PendingStateMarks, fence);

    /// <summary>Deletes a non-durable control record of the bootstrap <paramref name="id"/> at <paramref name="ep"/> that carries no repair or quarantine.</summary>
    internal static RecordOp DropPendingControlOp(RedisKey key, string id, long ep) => DropPendingOp(key, id, ep, PendingControlMarks, fence: null);

    private static RecordOp DropPendingOp(RedisKey key, string id, long ep, string[] marks, LeaseFence? fence)
    {
        var epoch = ep.ToString(CultureInfo.InvariantCulture);
        RedisValue[] args = [fence?.Token ?? string.Empty, id, epoch, .. marks.Select(static mark => (RedisValue)mark)];
        return new RecordOp(
            key,
            transaction => transaction.ScriptEvaluateAsync(DropPendingScript, KeysOf(key, fence), args, Master),
            held => PlanDropPending(key, held, id, epoch, marks, fence),
            static held => held.Length == 0,
            fence);
    }

    private static ConditionPlan PlanDropPending(RedisKey key, HashEntry[] held, string id, string epoch, string[] marks, LeaseFence? fence)
    {
        if (held.Length == 0)
        {
            return new ConditionPlan(Written, [], null);
        }

        if (Field(held, StateFields.Id) != id || Field(held, StateFields.Ep) != epoch || Field(held, StateFields.Durable) != "0" ||
            marks.Any(mark => Field(held, mark).Length != 0))
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        Condition[] guards =
        [
            Condition.HashEqual(key, StateFields.Id, id), Condition.HashEqual(key, StateFields.Ep, epoch), Condition.HashEqual(key, StateFields.Durable, "0"),
            .. marks.Select(mark => RawField(held, mark).IsNull ? Condition.HashNotExists(key, mark) : Condition.HashEqual(key, mark, RedisValue.EmptyString)),
        ];
        return new ConditionPlan(Written, WithFence(fence, guards), transaction => _ = transaction.KeyDeleteAsync(key, Master));
    }
}
