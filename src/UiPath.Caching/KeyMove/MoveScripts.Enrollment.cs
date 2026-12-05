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

    private static ConditionPlan PlanPendingIdentityField(RedisKey key, HashEntry[] held, string id, string guard, string field, LeaseFence fence)
    {
        if (!IsIdentityPending(held, id, guard))
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        var conditions = WithFence(fence, Condition.HashEqual(key, StateFields.Id, id), Condition.HashEqual(key, StateFields.Durable, "0"), Condition.HashEqual(key, guard, id));
        return new ConditionPlan(Written, conditions, transaction => _ = transaction.HashSetAsync(key, field, id, When.Always, Master));
    }

    private static RedisValue RawField(HashEntry[] held, string name) => Array.Find(held, entry => entry.Name == name).Value;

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
