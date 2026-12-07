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
    private const string RetireTokensScript = WitnessDigestLua + """
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return 0 end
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

    // KEYS 1 tokens, 2 peer witnesses, 3 proven. ARGV 1 the limit of a set, 2 the proven size at which they are taken.
    // The proven tokens are taken, and deleted, only by the one writer that finds the sets with room, so no other writer retires them.
    private const string WitnessRoomScript = """
        local limit = tonumber(ARGV[1])
        local room = redis.call('SCARD', KEYS[1]) < limit and redis.call('SCARD', KEYS[2]) < limit
        local taken = {}
        if room and redis.call('SCARD', KEYS[3]) >= tonumber(ARGV[2]) then
            taken = redis.call('SMEMBERS', KEYS[3])
            redis.call('DEL', KEYS[3])
        end
        return {room and 1 or 0, taken}
        """;

    /// <summary>Whether a key's token set and the peer witness set held here can each take one more member, and the proven tokens once <see cref="CompactAt"/> of them are due, which it takes out of the proven set.</summary>
    internal async Task<WitnessRoom> WitnessRoomAsync(RedisKey tokens, RedisKey peerWitnesses, RedisKey proven)
    {
        var reply = await EvaluateAsync(WitnessRoomScript, [tokens, peerWitnesses, proven], [WitnessTokenLimit, CompactAt]).ConfigureAwait(false);
        if (reply is not null)
        {
            var parts = (RedisResult[])reply!;
            return new WitnessRoom((long)parts[0] == Written, (RedisValue[]?)parts[1] ?? []);
        }

        var held = _db.SetLengthAsync(tokens, Master);
        var witnessed = _db.SetLengthAsync(peerWitnesses, Master);
        var due = _db.SetLengthAsync(proven, Master);
        await Task.WhenAll(held, witnessed, due).ConfigureAwait(false);
        if (held.Result >= WitnessTokenLimit || witnessed.Result >= WitnessTokenLimit)
        {
            return new WitnessRoom(false, []);
        }

        return new WitnessRoom(true, due.Result < CompactAt ? [] : await TakeProvenAsync(proven).ConfigureAwait(false));
    }

    /// <summary>Adds tokens a write took back to the proven set, while the control identity holds.</summary>
    internal async Task<bool> ReturnProvenAsync(RedisKey control, RedisKey proven, string id, RedisValue[] tokens)
    {
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
        return await ExecuteAllAsync(transaction, [transaction.SetAddAsync(proven, tokens, Master)]).ConfigureAwait(false);
    }

    /// <summary>Removes tokens from one set of a key, its digest kept in step, and from the proven set when one is given, while the control identity holds.</summary>
    /// <remarks>The token that is the given marker stays in the set and goes back to the proven set. Without scripts the digest is deleted instead, so samples read the full sets until it is rebuilt.</remarks>
    internal async Task<bool> RetireTokensAsync(RedisKey control, RedisKey set, RedisKey digest, RedisKey proven, RedisKey marker, string id, RedisValue[] tokens)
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
            return (long)reply == Written;
        }

        return await RetireWatchedAsync(control, set, digest, proven, marker, id, tokens).ConfigureAwait(false);
    }

    private async Task<bool> RetireWatchedAsync(RedisKey control, RedisKey set, RedisKey digest, RedisKey proven, RedisKey marker, string id, RedisValue[] tokens)
    {
        var marked = marker == default(RedisKey) ? RedisValue.Null : await _db.StringGetAsync(marker, Master).ConfigureAwait(false);
        var removed = tokens.Where(token => token != marked).ToArray();
        var proving = proven != default(RedisKey);
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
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

        return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false);
    }

    // The proven tokens and their deletion in one transaction, so only one writer takes them.
    private async Task<RedisValue[]> TakeProvenAsync(RedisKey proven)
    {
        var transaction = _db.CreateTransaction();
        var members = transaction.SetMembersAsync(proven, Master);
        await ExecuteAllAsync(transaction, [members, transaction.KeyDeleteAsync(proven, Master)]).ConfigureAwait(false);
        return await members.ConfigureAwait(false);
    }
}
