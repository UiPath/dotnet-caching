namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    internal const long GateExpired = DurableExpired;

    // The guard is appended to the ordinary arguments. The last argument points to its deadline.
    private const string InstanceGateScript = """
        local guard = tonumber(ARGV[#ARGV])
        local holds = redis.call('HMGET', KEYS[1], 'hold:op', 'hold:auto')
        if (holds[1] and holds[1] ~= '') or (holds[2] and holds[2] ~= '') then return 0 end
        if allowed_key and redis.call('HGET', allowed_key, 'sum') ~= ARGV[guard + 2] then return 0 end
        local residueCount = tonumber(ARGV[guard + 3])
        if residueCount >= 0 then
          local actualCount = 0
          for _, field in ipairs(redis.call('HKEYS', KEYS[1])) do
            if string.sub(field, 1, 4) == 'res:' then actualCount = actualCount + 1 end
          end
          if actualCount ~= residueCount then return 0 end
          for i = guard + 4, #ARGV - 1, 2 do
            local stored = redis.call('HGET', KEYS[1], ARGV[i])
            if not stored and string.sub(ARGV[i], 1, 4) == 'res:' then return 0 end
            if (stored or '') ~= ARGV[i + 1] then return 0 end
          end
        end
        local now = redis.call('TIME')
        if now[1] * 1000 + math.floor(now[2] / 1000) >= tonumber(ARGV[guard]) then return -11 end
        for i = #ARGV, guard, -1 do ARGV[i] = nil end
        """ + "\n";

    // The allowed-keys record, when the write is bound to one, is the last key. A gated script takes it off KEYS before anything else reads them, so the lease and fence checks
    // that count the keys, and a bound control key that follows the state keys, see the keys an ungated script is given.
    private const string GatePrologue = """
        local allowed_key = nil
        do
          local at = tonumber(ARGV[tonumber(ARGV[#ARGV]) + 1])
          if at then
            allowed_key = KEYS[at]
            KEYS[at] = nil
          end
        end
        """ + "\n";

    // A repeat only reports an already-applied write. It must not change the hash under a hold.
    private const string GatedTransitRepeat = """
        if state[4] == ARGV[9] and state[5] == ARGV[10] then return 2 end
        """ + "\n";

    private const string GatedCommitBeginRepeat = """
        if ARGV[4] ~= '1' and redis.call('HGET', KEYS[1], 'cmt') == ARGV[1] then return 2 end
        """ + "\n";

    private const string GatedTransitScript = GatePrologue + TransitLease + BoundPredecessor + GatedTransitRepeat + ExitPublicationCheck + InstanceGateScript + TransitMutation;
    private const string GatedCommitBeginScript = GatePrologue + CommitBeginExpectation + GatedCommitBeginRepeat + InstanceGateScript + CommitBeginMutation;
    private const string GatedDurableBody = DurableLease + DurableChecks + InstanceGateScript + DurableMutation;
    private const string GatedDurableScript = GatePrologue + GatedDurableBody;

    // The allowed-keys record, when the write is bound to one, is the last key; the guard names its place in KEYS.
    private static RedisKey[] GateKeys(RedisKey[] keys, InstanceGateWrite? gate) =>
        gate?.AllowedRecord is { } record ? [.. keys, record.Key] : keys;

    private static RedisValue[] GateArguments(RedisValue[] basic, InstanceGateWrite? gate, int keyCount)
    {
        if (gate is null)
        {
            return basic;
        }

        var fields = gate.CloseFields;
        var residueCount = fields is null ? -1 : fields.Length - 2;
        return [.. basic, gate.Deadline, gate.AllowedRecord is null ? RedisValue.EmptyString : (RedisValue)(keyCount + 1), gate.AllowedRecord?.Sum ?? string.Empty, residueCount, .. (fields ?? []).SelectMany(field => new[] { field.Name, field.Value }), basic.Length + 1];
    }

    private static ConditionPlan GuardStateWrite(ConditionPlan plan, RedisKey state, HashEntry[] held, InstanceGateWrite? gate)
    {
        if (gate is null || plan.Writes is null)
        {
            return plan;
        }

        if (plan.Code == Repeated)
        {
            return new ConditionPlan(Repeated, [], null);
        }

        if (Field(held, StateFields.HoldOp).Length != 0 || Field(held, StateFields.HoldAuto).Length != 0)
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        var conditions = gate.CloseFields is { } close ? CloseStateConditions(state, held, close) :
            new[] { FieldCondition(state, held, StateFields.HoldOp), FieldCondition(state, held, StateFields.HoldAuto) };
        // The checksum is fixed for the move's life, so a record that is missing or changed fails the commit, as on the script path.
        conditions = gate.AllowedRecord is not { } record || conditions is null ? conditions : [.. conditions, Condition.HashEqual(record.Key, InstanceAllowedKeys.SumField, record.Sum)];
        return conditions is null
            ? new ConditionPlan(ExpectationFailed, [], null)
            : plan with { Conditions = [.. plan.Conditions, .. conditions] };
    }

    private static Condition[]? CloseStateConditions(RedisKey state, HashEntry[] held, HashEntry[] close)
    {
        var count = held.Count(field => field.Name.StartsWith(StateFields.ResiduePrefix));
        if (count != close.Length - 2 || close.Any(field => !MatchesCloseField(held, field)))
        {
            return null;
        }

        // WATCH must also catch a new residue field. Bind the read's hash length and fields so replacing
        // an unrelated field with a residue field cannot preserve the length and evade the check.
        return
        [
            Condition.HashLengthEqual(state, held.Length),
            .. held.Select(field => Condition.HashEqual(state, field.Name, field.Value)),
            FieldCondition(state, held, StateFields.HoldOp),
            FieldCondition(state, held, StateFields.HoldAuto),
        ];
    }

    private static bool MatchesCloseField(HashEntry[] held, HashEntry field)
    {
        var name = field.Name.ToString();
        return Field(held, name) == field.Value && (!name.StartsWith(StateFields.ResiduePrefix, StringComparison.Ordinal) || Has(held, name));
    }

    private static Condition FieldCondition(RedisKey key, HashEntry[] held, string field) =>
        Has(held, field) ? Condition.HashEqual(key, field, Field(held, field)) : Condition.HashNotExists(key, field);
}
