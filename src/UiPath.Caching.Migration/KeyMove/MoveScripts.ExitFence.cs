namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    internal const long ExitFenced = -18;
    internal const string ExitFenceEpochField = "xf";
    internal const string ExitFenceGenerationField = "xg";
    internal const string ExitFenceRequiresScripts = "exit_fence_requires_scripts";

    internal const string FenceExitScript = """
        local info = redis.call('INFO')
        local run_id = string.match(info, '[\r\n]run_id:([^\r\n]+)')
        local repl_id = string.match(info, '[\r\n]master_replid:([^\r\n]+)')
        local role = string.match(info, '[\r\n]role:([^\r\n]+)')
        if role ~= 'master' or not run_id or not repl_id then return {-6} end
        """ + "\n" + FenceExitBody;

    internal const string ExitFenceControlRefused = "exit_fence_control_refused";
    private const string ExitFenceRequiresPrimary = "exit_fence_requires_primary";

    private const string FenceExitBody = $$"""
        local ctl = redis.call('HMGET', KEYS[1], 'id', 'ep', 'dur', '{{ExitFenceEpochField}}', '{{ExitFenceGenerationField}}')
        if ctl[1] ~= ARGV[1] or ctl[2] ~= ARGV[2] or ctl[3] ~= '1' or
          tonumber(ARGV[3]) ~= tonumber(ctl[2]) + 1 then return {0} end
        local tokens = redis.call('SMEMBERS', KEYS[2])
        local witnesses = redis.call('SMEMBERS', KEYS[3])
        local generation = run_id .. ':' .. repl_id
        local fenced = ctl[5]
        if ctl[4] ~= ARGV[3] then
          fenced = generation
          redis.call('HSET', KEYS[1], '{{ExitFenceEpochField}}', ARGV[3], '{{ExitFenceGenerationField}}', fenced)
        end
        return {1, ctl[2], ctl[1], fenced, generation, tokens, witnesses}
        """;

    private const string ControlLiveLua = $$"""
        local exit_fenced = -18
        local function live(ctl, id)
          local fields = redis.call('HMGET', ctl, 'id', '{{ExitFenceEpochField}}', 'ep')
          if fields[1] ~= id then return 'changed' end
          if fields[2] and tonumber(fields[2]) > (tonumber(fields[3]) or 0) then return 'fenced' end
          return 'live'
        end

        """;

    private static readonly RedisValue[] ExitGuardFields = [StateFields.Id, ExitFenceEpochField];

    internal async Task<(ExitReceipt? Receipt, string? Reason)> FenceExitAsync(CheckpointKeys keys, string expectedId, long expectedEp, long fenceEp, MarkGuard? guard = null)
    {
        if (!UsesScripts)
        {
            return (null, ExitFenceRequiresScripts);
        }

        if (expectedEp == long.MaxValue || fenceEp != expectedEp + 1)
        {
            return (null, ExitFenceControlRefused);
        }

        RedisResult[] parts;
        try
        {
            RedisValue[] arguments = guard is null ? [expectedId, expectedEp, fenceEp] : [expectedId, expectedEp, fenceEp, guard.Expected?.RunId ?? string.Empty];
            var call = new ScriptCall(FenceExitScript, [keys.Control, keys.Tokens, keys.PeerWitnesses], arguments, MarkedFenceExit);
            var reply = await SendAsync(call, guard).ConfigureAwait(false);
            parts = ((RedisResult[]?)reply)!;
        }
        catch (Exception ex) when (RedisUtils.ScriptNeverRan(ex))
        {
            return (null, ExitFenceRequiresScripts);
        }

        return (long)parts[0] switch
        {
            Written => (new ExitReceipt((long)parts[1], ((string?)parts[2])!, ((string?)parts[3])!, ((string?)parts[4])!, ((RedisValue[]?)parts[5])!, ((RedisValue[]?)parts[6])!), null),
            ControlGenerationChanged => (null, ExitFenceRequiresPrimary),
            _ => (null, ExitFenceControlRefused),
        };
    }

    internal async Task<long> ControlStandingAsync(RedisKey control, string id) =>
        WatchedExitGuard(await _db.HashGetAsync(control, ExitGuardFields, Master).ConfigureAwait(false), id);

    private static ConditionResult RequireUnfenced(ITransaction transaction, RedisKey control) =>
        transaction.AddCondition(Condition.HashNotExists(control, ExitFenceEpochField));

    private static long WatchedExitGuard(RedisValue[] fields, string id)
    {
        if (fields[0] != id)
        {
            return IdentityMismatch;
        }

        return fields[1].IsNull ? Written : ExitFenced;
    }
}
