namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    // KEYS 1 control record. ARGV 1 id, 2 stage, 3 durable flag, 4 the generation proof of the server (empty checks none). A record already gone counts as cleared.
    private const string ClearFinishedControlScript = """
        -- clear finished control
        if ARGV[4] ~= '' then
          local info = redis.call('INFO')
          local run_id = string.match(info, '[\r\n]run_id:([^\r\n]+)')
          local repl_id = string.match(info, '[\r\n]master_replid:([^\r\n]+)')
          local role = string.match(info, '[\r\n]role:([^\r\n]+)')
          if role ~= 'master' or not run_id or not repl_id or
            not string.find(ARGV[4], '|' .. run_id .. ':' .. repl_id .. '|', 1, true) then return -6 end
        end
        """ + "\n" + ClearFinishedControlBody;

    private const string ClearFinishedControlBody = """
        if redis.call('EXISTS', KEYS[1]) == 0 then return 1 end
        local held = redis.call('HMGET', KEYS[1], 'id', 'st', 'dur')
        if held[1] ~= ARGV[1] or held[2] ~= ARGV[2] or held[3] ~= ARGV[3] then return 0 end
        redis.call('DEL', KEYS[1])
        return 1
        """;

    /// <summary>Deletes the control record of a finished move when it still shows <paramref name="id"/> at the last stage, durable, on the server of <paramref name="generationProof"/>.</summary>
    internal static RecordOp ClearFinishedControlOp(RedisKey key, string id, string generationProof)
    {
        RedisValue[] args = [id, KeyMoveStates.Done, "1", generationProof];
        return new RecordOp(
            key,
            new ScriptCall(ClearFinishedControlScript, [key], args, MarkedClearFinishedControl),
            held => PlanClearFinished(key, held, id),
            static held => held.Length == 0);
    }

    /// <summary>The identity of a control record, its stage and the one before it, all null when there is none.</summary>
    internal async Task<(string? Id, string? State, string? Previous)> ReadRecordHeadAsync(RedisKey control)
    {
        var head = await _db.HashGetAsync(control, [StateFields.Id, StateFields.State, StateFields.RecordPreviousState], Master).ConfigureAwait(false);
        return (head[0], head[1], head[2]);
    }

    private static ConditionPlan PlanClearFinished(RedisKey key, HashEntry[] held, string id)
    {
        if (held.Length == 0)
        {
            return new ConditionPlan(Written, [], null);
        }

        if (Field(held, StateFields.Id) != id || Field(held, StateFields.State) != KeyMoveStates.Done || Field(held, StateFields.Durable) != "1")
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        Condition[] guards =
        [
            Condition.HashEqual(key, StateFields.Id, id),
            Condition.HashEqual(key, StateFields.State, KeyMoveStates.Done),
            Condition.HashEqual(key, StateFields.Durable, "1"),
        ];
        return new ConditionPlan(Written, guards, transaction => _ = transaction.KeyDeleteAsync(key, Master));
    }
}
