using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    // KEYS 1 kept control. ARGV 1 Copied id, 2 fence epoch, 3 settled generation.
    private const string ConfirmExitSettleScript = $$"""
        local info = redis.call('INFO')
        local run_id = string.match(info, '[\r\n]run_id:([^\r\n]+)')
        local repl_id = string.match(info, '[\r\n]master_replid:([^\r\n]+)')
        local role = string.match(info, '[\r\n]role:([^\r\n]+)')
        if role ~= 'master' or not run_id or not repl_id or run_id .. ':' .. repl_id ~= ARGV[3] then return -6 end
        local ctl = redis.call('HMGET', KEYS[1], 'id', '{{ExitFenceEpochField}}')
        if ctl[1] ~= ARGV[1] or ctl[2] ~= ARGV[2] then return 0 end
        return 1
        """;

    // KEYS 1 state, 2 lease fence, 3 Dst control. ARGV 1 lease token, 2 target id, 3 Copied id, 4 fence epoch (the target epoch), 5 settled generation,
    // 6 '1' when the kept control already holds the target: then the Dst control may have lost its fence or entered the target too.
    private const string ExitReleaseScript = $$"""
        if redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        local s = redis.call('HMGET', KEYS[1], 'id', 'ep', 'dur', '{{StateFields.ExitSettle}}', '{{StateFields.HoldOp}}')
        if s[5] and s[5] ~= '' then return -17 end
        if s[1] ~= ARGV[2] or tonumber(s[2]) ~= tonumber(ARGV[4]) or s[3] == '1' or s[4] ~= ARGV[2] then return 0 end
        local ctl = redis.call('HMGET', KEYS[3], 'id', '{{ExitFenceEpochField}}', 'ep')
        local fenced = ctl[1] == ARGV[3] and ctl[2] == ARGV[4]
        local entered = ARGV[6] == '1' and (ctl[1] == ARGV[3] or (ctl[1] == ARGV[2] and ctl[3] == ARGV[4]))
        if not fenced and not entered then return 0 end
        redis.call('HDEL', KEYS[1], '{{StateFields.ExitSettle}}')
        redis.call('HSET', KEYS[1], '{{StateFields.ExitSettleConfirmed}}', ARGV[2] .. '|' .. ARGV[5])
        return 1
        """;

    /// <summary>Reads, on the kept primary, that its live generation is the settled one and its control is still fenced at the Copied identity.</summary>
    /// <returns>1 confirmed; 0 when the control moved or lost its fence; <see cref="ControlGenerationChanged"/> when the generation is not the settled one.</returns>
    internal async Task<long> ConfirmExitSettleAsync(RedisKey control, string copiedId, long fenceEp, string generation)
    {
        if (!UsesScripts)
        {
            return ExpectationFailed;
        }

        return (long)await _db.ScriptEvaluateAsync(ConfirmExitSettleScript, [control], [copiedId, fenceEp, generation], Master).ConfigureAwait(false);
    }

    /// <summary>Closes the settle and records the confirmed generation, while the state and the Dst control still hold the settle's identities and fence.</summary>
    /// <returns>1 released; 0 when an identity or the fence changed; <see cref="LeaseNotHeld"/>; <see cref="StateHeld"/> under an operator hold.</returns>
    internal async Task<long> ExitReleaseAsync(RedisKey state, LeaseFence fence, RedisKey control, ExitSettleRecord settle, string generation, bool keptEntered)
    {
        if (!UsesScripts)
        {
            return ExpectationFailed;
        }

        RedisValue[] arguments = [fence.Token, settle.Id, settle.CopiedId, settle.FenceEp, generation, keptEntered ? "1" : "0"];
        return (long)await _db.ScriptEvaluateAsync(ExitReleaseScript, [state, fence.Key, control], arguments, Master).ConfigureAwait(false);
    }
}
