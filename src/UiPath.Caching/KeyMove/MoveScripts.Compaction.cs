using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

// Compaction of a key's evidence: once a write's own effect on a side is proven, the proven tokens of earlier writes on that side detect no rollback
// the newer token does not, so they leave the peer's witness set first and then the side's own token set.
internal sealed partial class MoveScripts
{
    /// <summary>Proven tokens of a side at which a writer takes them for compaction.</summary>
    internal const int CompactAt = 64;

    // KEYS 1 control, 2 the set, 3 its digest, 4 the proven set and 5 the marker when given. ARGV 1 id, then the tokens.
    // The digest follows each member that leaves, as track_added follows each member that joins. The token that is the marker stays, and goes back to the proven set.
    private const string RetireTokensScript = ControlLiveLua + WitnessDigestLua + """
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control == 'changed' then return 0 end
        local digested = redis.call('HEXISTS', KEYS[3], 'n') == 1
        local marker = KEYS[5] and redis.call('GET', KEYS[5])
        for i = 2, #ARGV do
            if ARGV[i] == marker then
                redis.call('SADD', KEYS[4], ARGV[i])
            else
                if redis.call('SREM', KEYS[2], ARGV[i]) == 1 and digested then
                    redis.call('HINCRBY', KEYS[3], 'n', -1)
                    redis.call('HINCRBY', KEYS[3], 's', -tonumber(member_hash(ARGV[i])))
                end
                if KEYS[4] then redis.call('SREM', KEYS[4], ARGV[i]) end
            end
        end
        return 1
        """;

    // KEYS 1 control, 2 tokens, 3 peer witnesses, 4 proven. ARGV 1 id, 2 the limit of a set, 3 the proven size at which they are taken.
    // The proven tokens are taken, and deleted, only by the one writer that finds the sets with room, so no other writer retires them.
    private const string WitnessRoomScript = ControlLiveLua + """
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return {exit_fenced} end
        if control == 'changed' then return {-1} end
        local limit = tonumber(ARGV[2])
        local room = redis.call('SCARD', KEYS[2]) < limit and redis.call('SCARD', KEYS[3]) < limit
        local taken = {}
        if room and redis.call('SCARD', KEYS[4]) >= tonumber(ARGV[3]) then
            taken = redis.call('SMEMBERS', KEYS[4])
            redis.call('DEL', KEYS[4])
        end
        return {room and 1 or 0, taken}
        """;

    /// <summary>Whether a key's token set and the peer witness set held here can each take one more member, and the proven tokens once <see cref="CompactAt"/> of them are due, which it takes out of the proven set.</summary>
    internal async Task<WitnessRoom> WitnessRoomAsync(RedisKey control, RedisKey tokens, RedisKey peerWitnesses, RedisKey proven, string id)
    {
        var reply = await EvaluateAsync(WitnessRoomScript, [control, tokens, peerWitnesses, proven], [id, WitnessTokenLimit, CompactAt]).ConfigureAwait(false);
        if (reply is not null)
        {
            var parts = (RedisResult[])reply!;
            return (long)parts[0] switch
            {
                Written => new WitnessRoom(true, (RedisValue[]?)parts[1] ?? []),
                var code => RefusedRoom(code),
            };
        }

        return await WitnessRoomWatchedAsync(control, tokens, peerWitnesses, proven, id).ConfigureAwait(false);
    }

    /// <summary>Adds tokens a write took back to the proven set, while the control identity holds.</summary>
    internal async Task<bool> ReturnProvenAsync(RedisKey control, RedisKey proven, string id, RedisValue[] tokens) =>
        await ReturnProvenResultAsync(control, proven, id, tokens).ConfigureAwait(false) == Written;

    internal async Task<long> ReturnProvenResultAsync(RedisKey control, RedisKey proven, string id, RedisValue[] tokens)
    {
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
        var unfenced = RequireUnfenced(transaction, control);
        return await ExecuteAllAsync(transaction, [transaction.SetAddAsync(proven, tokens, Master)]).ConfigureAwait(false)
            ? Written
            : Refusal(unfenced);
    }

    /// <summary>Removes tokens from one set of a key, its digest kept in step, and from the proven set when one is given, while the control identity holds.</summary>
    /// <remarks>The token that is the given marker stays in the set and goes back to the proven set. Without scripts the digest is deleted instead, so samples read the full sets until it is rebuilt.</remarks>
    internal async Task<bool> RetireTokensAsync(RedisKey control, RedisKey set, RedisKey digest, RedisKey proven, RedisKey marker, string id, RedisValue[] tokens) =>
        await RetireTokensResultAsync(control, set, digest, proven, marker, id, tokens).ConfigureAwait(false) == Written;

    internal async Task<long> RetireTokensResultAsync(RedisKey control, RedisKey set, RedisKey digest, RedisKey proven, RedisKey marker, string id, RedisValue[] tokens)
    {
        var keys = new List<RedisKey>(5) { control, set, digest };
        if (proven != default(RedisKey))
        {
            keys.Add(proven);
            if (marker != default(RedisKey))
            {
                keys.Add(marker);
            }
        }

        var reply = await EvaluateAsync(RetireTokensScript, [.. keys], [id, .. tokens]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await RetireWatchedAsync(control, set, digest, proven, marker, id, tokens).ConfigureAwait(false);
    }

    private static long Refusal(ConditionResult unfenced) => unfenced.WasSatisfied ? ExpectationFailed : ExitFenced;

    private static WitnessRoom RefusedRoom(long code) =>
        new(false, [], Fenced: code == ExitFenced, IdentityChanged: code == IdentityMismatch);

    private async Task<WitnessRoom> WitnessRoomWatchedAsync(RedisKey control, RedisKey tokens, RedisKey peerWitnesses, RedisKey proven, string id)
    {
        var batch = _db.CreateBatch();
        var identity = batch.HashGetAsync(control, ExitGuardFields, Master);
        var held = batch.SetLengthAsync(tokens, Master);
        var witnessed = batch.SetLengthAsync(peerWitnesses, Master);
        var due = batch.SetLengthAsync(proven, Master);
        batch.Execute();
        await Task.WhenAll(identity, held, witnessed, due).ConfigureAwait(false);
        var status = WatchedExitGuard(identity.Result, id);
        if (status != Written)
        {
            return RefusedRoom(status);
        }

        if (held.Result >= WitnessTokenLimit || witnessed.Result >= WitnessTokenLimit)
        {
            return RefusedRoom(ExpectationFailed);
        }

        return due.Result < CompactAt ? new WitnessRoom(true, []) : await TakeProvenAsync(control, proven, id).ConfigureAwait(false);
    }

    private async Task<long> RetireWatchedAsync(RedisKey control, RedisKey set, RedisKey digest, RedisKey proven, RedisKey marker, string id, RedisValue[] tokens)
    {
        var marked = marker == default(RedisKey) ? RedisValue.Null : await _db.StringGetAsync(marker, Master).ConfigureAwait(false);
        var removed = tokens.Where(token => token != marked).ToArray();
        var proving = proven != default(RedisKey);
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
        var unfenced = RequireUnfenced(transaction, control);
        if (marker != default(RedisKey))
        {
            transaction.AddCondition(Condition.StringEqual(marker, marked));
        }

        List<Task> queued = [transaction.KeyDeleteAsync(digest, Master)];
        if (removed.Length > 0)
        {
            queued.Add(transaction.SetRemoveAsync(set, removed, Master));
            queued.Add(proving ? transaction.SetRemoveAsync(proven, removed, Master) : Task.CompletedTask);
        }

        if (proving && removed.Length < tokens.Length)
        {
            queued.Add(transaction.SetAddAsync(proven, marked, Master));
        }

        return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false)
            ? Written
            : Refusal(unfenced);
    }

    // The proven tokens and their deletion in one transaction, so only one writer takes them, and never from a fenced side.
    private async Task<WitnessRoom> TakeProvenAsync(RedisKey control, RedisKey proven, string id)
    {
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
        var unfenced = RequireUnfenced(transaction, control);
        var members = transaction.SetMembersAsync(proven, Master);
        if (!await ExecuteAllAsync(transaction, [members, transaction.KeyDeleteAsync(proven, Master)]).ConfigureAwait(false))
        {
            return RefusedRoom(unfenced.WasSatisfied ? IdentityMismatch : ExitFenced);
        }

        return new WitnessRoom(true, await members.ConfigureAwait(false));
    }
}
