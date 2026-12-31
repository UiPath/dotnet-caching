namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    // A pending two-copy exit published with a settle record commits only once a released settle names its id.
    private const string ExitCommitProof = $$"""
        local exit = redis.call('HMGET', KEYS[1], '{{StateFields.State}}', '{{StateFields.Direction}}', '{{StateFields.Prev}}', '{{StateFields.ExitSettleConfirmed}}', '{{StateFields.ExitSettleKept}}')
        local function two_copy(st, dir)
          return st == '{{KeyMoveStates.Copying}}' or st == '{{KeyMoveStates.Copied}}' or (dir == 'rev' and (st == '{{KeyMoveStates.Preparing}}' or st == '{{KeyMoveStates.Switching}}'))
        end
        local prior, prior_dir = string.match(exit[3] or '', '^([^:]*):([^:]*):')
        if exit[5] and exit[5] ~= '' and prior and two_copy(prior, prior_dir) and not two_copy(exit[1], exit[2]) and string.sub(exit[4] or '', 1, #ARGV[1] + 1) ~= ARGV[1] .. '|' then return 0 end
        """ + "\n";

    // KEYS 1 kept control. ARGV 1 Copied id, 2 fence epoch, 3 settled generation.
    private const string ConfirmExitSettleScript = """
        local info = redis.call('INFO')
        local run_id = string.match(info, '[\r\n]run_id:([^\r\n]+)')
        local repl_id = string.match(info, '[\r\n]master_replid:([^\r\n]+)')
        local role = string.match(info, '[\r\n]role:([^\r\n]+)')
        if role ~= 'master' or not run_id or not repl_id or run_id .. ':' .. repl_id ~= ARGV[3] then return -6 end
        """ + "\n" + ConfirmExitSettleBody;

    private const string ConfirmExitSettleBody = $$"""
        local ctl = redis.call('HMGET', KEYS[1], 'id', '{{ExitFenceEpochField}}')
        if ctl[1] ~= ARGV[1] or ctl[2] ~= ARGV[2] then return 0 end
        return 1
        """;

    // Of the automatic holds only a broken contract stops the release: a failure pause would keep the writes closed, and the settle reads the generations again.
    // KEYS 1 state, 2 lease fence, 3 Dst control. ARGV 1 lease token, 2 target id, 3 Copied id, 4 fence epoch (the target epoch), 5 settled generation,
    // 6 '1' when the kept control already holds the target: then the Dst control may have lost its fence or entered the target too.
    private const string ExitReleaseScript = InstanceHold.OperatorHoldStops + $$"""
        if redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        local s = redis.call('HMGET', KEYS[1], 'id', 'ep', 'dur', '{{StateFields.ExitSettle}}', '{{StateFields.HoldOp}}', '{{StateFields.State}}', '{{StateFields.HoldAuto}}')
        if operator_hold_stops(s[5], s[6] == '{{KeyMoveStates.Off}}') then return -17 end
        if string.find(s[7] or '', '{{StateFields.ContractHoldPrefix}}', 1, true) == 1 then return -17 end
        if s[1] ~= ARGV[2] or tonumber(s[2]) ~= tonumber(ARGV[4]) or s[3] == '1' or s[4] ~= ARGV[2] then return 0 end
        local ctl = redis.call('HMGET', KEYS[3], 'id', '{{ExitFenceEpochField}}', 'ep')
        local fenced = ctl[1] == ARGV[3] and ctl[2] == ARGV[4]
        local entered = ARGV[6] == '1' and (ctl[1] == ARGV[3] or (ctl[1] == ARGV[2] and ctl[3] == ARGV[4]))
        if not fenced and not entered then return 0 end
        redis.call('HDEL', KEYS[1], '{{StateFields.ExitSettle}}')
        redis.call('HSET', KEYS[1], '{{StateFields.ExitSettleConfirmed}}', ARGV[2] .. '|' .. ARGV[5])
        return 1
        """;

    // The same rule for the WATCH paths: a published exit shape whose settle release does not name the id.
    internal static bool IsUnprovenExit(string state, string direction, string previous, string confirmed, string kept, string id) =>
        kept.Length > 0 &&
        previous.Split(':') is [var prior, var priorDirection, ..] && InstanceWitness.IsTwoCopyStage(prior, priorDirection) &&
        !InstanceWitness.IsTwoCopyStage(state, direction) && !confirmed.StartsWith(id + "|", StringComparison.Ordinal);

    /// <summary>Reads, on the kept primary, that its live generation is the settled one and its control is still fenced at the Copied identity.</summary>
    internal async Task<long> ConfirmExitSettleAsync(RedisKey control, string copiedId, long fenceEp, string generation, MarkGuard? guard = null)
    {
        if (!UsesScripts)
        {
            return ExpectationFailed;
        }

        return (long)await SendAsync(new ScriptCall(ConfirmExitSettleScript, [control], [copiedId, fenceEp, generation], MarkedConfirmExitSettle), guard).ConfigureAwait(false);
    }

    /// <summary>Closes the settle and records the confirmed generation, while the state and the Dst control still hold the settle's identities and fence.</summary>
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
