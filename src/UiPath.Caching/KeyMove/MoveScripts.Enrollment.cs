using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    internal const string EnrollmentField = "enrollment";
    private const string SourceBootstrap = "bootstrap";

    private const string EnrollmentScript = """
        -- instance enrollment
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        if ARGV[6] ~= '' then
          if redis.call('HGET', KEYS[1], ARGV[5]) ~= ARGV[6] then return 0 end
          if (redis.call('HGET', KEYS[1], ARGV[3]) or '') ~= ARGV[2] then return 0 end
        elseif ARGV[2] == '' then
          if redis.call('EXISTS', KEYS[1]) ~= 0 then return 0 end
        elseif redis.call('HGET', KEYS[1], ARGV[3]) ~= ARGV[2] then
          return 0
        end
        redis.call('HSET', KEYS[1], ARGV[3], ARGV[4])
        return 1
        """;

    private const string SourceBootstrapScript = """
        if (redis.call('HGET', KEYS[1], ARGV[1]) or '') ~= ARGV[2] then return 0 end
        redis.call('HSET', KEYS[1], ARGV[3], ARGV[4])
        return 1
        """;

    private const string PendingIdentityFieldScript = """
        if redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[2] or redis.call('HGET', KEYS[1], 'dur') ~= '0' or
            redis.call('HGET', KEYS[1], ARGV[3]) ~= ARGV[2] then return 0 end
        redis.call('HSET', KEYS[1], ARGV[4], ARGV[2])
        return 1
        """;

    private const string BootstrapReadmissionScript = """
        -- refresh bootstrap admission
        if redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        for i = 3, 2 + ARGV[2] * 2, 2 do
          if (redis.call('HGET', KEYS[1], ARGV[i]) or '') ~= ARGV[i + 1] then return 0 end
        end
        for i = 3 + ARGV[2] * 2, #ARGV, 2 do redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1]) end
        return 1
        """;

    internal static RecordOp BootstrapReadmissionOp(RedisKey key, StateRecord state, string proof, RecoveryAdmission admission, LeaseFence fence)
    {
        HashEntry[] expected =
        [
            new(StateFields.Id, state.Id), new(StateFields.Ep, state.Ep), new(StateFields.Durable, "0"),
            new(StateFields.State, KeyMoveStates.Off), new(StateFields.Direction, "none"), new(StateFields.NPop, "0"),
            new(StateFields.FreshInstance, state.Id), new(StateFields.BootstrapEnrollment, state.Id),
            new(StateFields.RecoveryAdmissionId, state.Id), new(StateFields.CacheSet, state.CacheSet),
            new(StateFields.CommitBegun, string.Empty), new(StateFields.WitnessQuarantine, string.Empty),
            new(StateFields.BootstrapGenerations, state.Field(StateFields.BootstrapGenerations)),
            new(StateFields.RecoveryAdmission, state.Field(StateFields.RecoveryAdmission)),
        ];
        HashEntry[] next =
        [
            new(StateFields.BootstrapGenerations, proof), new(StateFields.RecoveryAdmission, admission.Digest()),
            new(StateFields.RecoverySourceAdmission, admission.SourceDigest),
        ];
        var args = new List<RedisValue> { fence.Token, expected.Length };
        foreach (var entry in expected.Concat(next))
        {
            args.Add(entry.Name);
            args.Add(entry.Value);
        }

        return new RecordOp(
            key,
            transaction => transaction.ScriptEvaluateAsync(BootstrapReadmissionScript, [key, fence.Key], [.. args], Master),
            held => PlanBootstrapReadmission(key, held, expected, next, fence),
            held => next.All(entry => RawField(held, entry.Name) == entry.Value),
            fence);
    }

    internal static RecordOp PendingIdentityFieldOp(RedisKey key, string id, string guard, string field, LeaseFence fence) => new(
        key,
        transaction => transaction.ScriptEvaluateAsync(PendingIdentityFieldScript, [key, fence.Key], [fence.Token, id, guard, field], Master),
        held => PlanPendingIdentityField(key, held, id, guard, field, fence),
        held => IsIdentityPending(held, id, guard) && Field(held, field) == id,
        fence);

    internal static RecordOp SourceBootstrapOp(RedisKey key, RedisValue expected, string id) => new(
        key,
        transaction => transaction.ScriptEvaluateAsync(SourceBootstrapScript, [key], [EnrollmentField, expected.ToString(), SourceBootstrap, id], Master),
        held => RawField(held, EnrollmentField) == expected
            ? new ConditionPlan(Written, [Condition.HashEqual(key, EnrollmentField, expected)], transaction =>
                _ = transaction.HashSetAsync(key, SourceBootstrap, id, When.Always, Master))
            : new ConditionPlan(ExpectationFailed, [], null),
        held => Field(held, SourceBootstrap) == id && RawField(held, EnrollmentField) == expected);

    internal static RecordOp EnrollmentOp(RedisKey key, RedisValue expected, RedisValue next, LeaseFence? fence, string? sourceBootstrap = null) =>
        new(
            key,
            t => t.ScriptEvaluateAsync(EnrollmentScript, KeysOf(key, fence), [fence?.Token ?? string.Empty, expected.ToString(), EnrollmentField, next, SourceBootstrap, sourceBootstrap ?? string.Empty], Master),
            held => PlanEnrollment(key, held, expected, next, fence, sourceBootstrap),
            held => Field(held, EnrollmentField) == next,
            fence);

    private static ConditionPlan PlanBootstrapReadmission(RedisKey key, HashEntry[] held, HashEntry[] expected, HashEntry[] next, LeaseFence fence)
    {
        if (expected.Any(entry => RawField(held, entry.Name).ToString() != entry.Value.ToString()))
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        var conditions = expected.Select(entry => Condition.HashEqual(key, entry.Name, RawField(held, entry.Name))).ToArray();
        return new ConditionPlan(Written, WithFence(fence, conditions), transaction => _ = transaction.HashSetAsync(key, next, Master));
    }

    private static ConditionPlan PlanPendingIdentityField(RedisKey key, HashEntry[] held, string id, string guard, string field, LeaseFence fence)
    {
        if (!IsIdentityPending(held, id, guard))
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        var conditions = WithFence(fence, Condition.HashEqual(key, StateFields.Id, id), Condition.HashEqual(key, StateFields.Durable, "0"), Condition.HashEqual(key, guard, id));
        return new ConditionPlan(Written, conditions, transaction => _ = transaction.HashSetAsync(key, field, id, When.Always, Master));
    }

    private static RedisValue RawField(HashEntry[] held, RedisValue name) => Array.Find(held, entry => entry.Name == name).Value;

    private static bool IsIdentityPending(HashEntry[] held, string id, string guard) =>
        Field(held, StateFields.Id) == id && Field(held, StateFields.Durable) == "0" && Field(held, guard) == id;

    private static ConditionPlan PlanEnrollment(RedisKey key, HashEntry[] held, RedisValue expected, RedisValue next, LeaseFence? fence, string? sourceBootstrap)
    {
        if (sourceBootstrap is not null)
        {
            return Field(held, SourceBootstrap) == sourceBootstrap && RawField(held, EnrollmentField) == expected
                ? new ConditionPlan(Written, [Condition.HashEqual(key, SourceBootstrap, sourceBootstrap), Condition.HashEqual(key, EnrollmentField, expected)], transaction =>
                    _ = transaction.HashSetAsync(key, EnrollmentField, next, When.Always, Master))
                : new ConditionPlan(ExpectationFailed, [], null);
        }

        var matches = expected.IsNull ? held.Length == 0 : RawField(held, EnrollmentField) == expected;
        var guard = expected.IsNull ? Condition.KeyNotExists(key) : Condition.HashEqual(key, EnrollmentField, expected);
        return matches
            ? new ConditionPlan(Written, WithFence(fence, guard), transaction => _ = transaction.HashSetAsync(key, EnrollmentField, next, When.Always, Master))
            : new ConditionPlan(ExpectationFailed, [], null);
    }
}
