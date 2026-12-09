using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    // KEYS 1 control, 2 token set, 3 token digest, 4 on: keys to delete.
    // ARGV 1 id, 2 epoch, 3 fence epoch, 4 on: tokens to add.
    private const string ExitRepairScript = WitnessDigestLua + $$"""
        -- exit settle repair
        local ctl = redis.call('HMGET', KEYS[1], 'id', 'ep', 'dur', '{{ExitFenceEpochField}}')
        if ctl[1] ~= ARGV[1] or ctl[2] ~= ARGV[2] or ctl[3] ~= '1' or ctl[4] ~= ARGV[3] then return 0 end
        for i = 4, #KEYS do redis.call('DEL', KEYS[i]) end
        for i = 4, #ARGV do redis.call('SADD', KEYS[2], ARGV[i]) end
        rebuild_digest(KEYS[2], KEYS[3])
        return 1
        """;

    /// <summary>Writes a miss on a side fenced for an exit and adds the tokens its peer witnessed; only under the fenced durable identity.</summary>
    internal async Task<bool> ExitRepairAsync(RedisKey control, RedisKey tokens, RedisKey digest, RedisKey[] remove, string id, long ep, long fenceEp, RedisValue[] add)
    {
        if (!UsesScripts)
        {
            return false;
        }

        RedisKey[] keys = [control, tokens, digest, .. remove];
        var reply = await _db.ScriptEvaluateAsync(ExitRepairScript, keys, [id, ep, fenceEp, .. add], Master).ConfigureAwait(false);
        return (long)reply == Written;
    }
}
