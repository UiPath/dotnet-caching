using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    // KEYS 1 data, 2 control. ARGV 1 id, 2 life, 3 'nx' or 'set', 4 the hash effect, then its arguments. -1 identity, 2 a key held under nx, 1.
    private const string SrcHashSetScript = HashEffectLua + """
        if redis.call('HGET', KEYS[2], 'id') ~= ARGV[1] then return -1 end
        if ARGV[3] == 'nx' and redis.call('EXISTS', KEYS[1]) == 1 then return 2 end
        hash_effect(KEYS[1], ARGV[4], 5, #ARGV, ARGV[2])
        return 1
        """;

    /// <summary>SRCSET of a hash: the hash effect on a source key under the identity; with <paramref name="onlyIfAbsent"/> an existing key is left alone.</summary>
    /// <returns>-1, 2 when <paramref name="onlyIfAbsent"/> found the key, <see cref="HashScriptsRequired"/> on a side without scripts, 1.</returns>
    internal async Task<long> SourceHashSetAsync(RedisKey key, RedisKey control, string id, InstanceHashEffect effect, long px, bool onlyIfAbsent)
    {
        CheckLife(px, nameof(px));
        var reply = await EvaluateAsync(SrcHashSetScript, [key, control], [id, Ttl(px), onlyIfAbsent ? "nx" : "set", effect.Letter, .. effect.ScriptArguments()]).ConfigureAwait(false);
        return reply is null ? HashScriptsRequired : (long)reply;
    }

    /// <summary>PHSET: the hash effect of a one-copy state in one transaction, with no identity; with <paramref name="onlyIfAbsent"/>, false when the key held a value.</summary>
    internal Task<bool> PlainHashAsync(RedisKey key, InstanceHashEffect effect, long px, bool onlyIfAbsent = false)
    {
        CheckLife(px, nameof(px));
        var transaction = _db.CreateTransaction();
        if (onlyIfAbsent)
        {
            transaction.AddCondition(Condition.KeyNotExists(key));
        }

        if (effect.Op == InstanceHashOp.DeleteFields)
        {
            return PlainHashDeleteFieldsAsync(transaction, key, effect);
        }

        if (effect.Op == InstanceHashOp.Replace)
        {
            _ = transaction.KeyDeleteAsync(key, Master);
        }

        var args = effect.Args;
        for (var first = 0; first < args.Length; first += HashChunk * 2)
        {
            var chunk = new HashEntry[Math.Min(HashChunk * 2, args.Length - first) / 2];
            for (var i = 0; i < chunk.Length; i++)
            {
                chunk[i] = new HashEntry(args[first + (2 * i)], args[first + (2 * i) + 1]);
            }

            _ = transaction.HashSetAsync(key, chunk, Master);
        }

        CountWrite(transaction, key, effect.Seed);
        if (px != NoExpiry)
        {
            _ = transaction.KeyExpireAsync(key, TimeSpan.FromMilliseconds(px), ExpireWhen.Always, Master);
        }
        else if (effect.Op == InstanceHashOp.Merge)
        {
            _ = transaction.KeyPersistAsync(key, Master);
        }

        return transaction.ExecuteAsync(Master);
    }

    /// <summary>PHGET: the fields and the remaining life of a one-copy hash, in one transaction on the primary.</summary>
    internal async Task<(HashEntry[] Entries, TimeSpan? Left)> PlainHashGetAsync(RedisKey key)
    {
        var transaction = _db.CreateTransaction();
        var entries = transaction.HashGetAllAsync(key, Master);
        var left = transaction.KeyTimeToLiveAsync(key, Master);
        if (!await transaction.ExecuteAsync(Master).ConfigureAwait(false))
        {
            throw new RedisException(HashReadDiscarded);
        }

        return (await entries.ConfigureAwait(false), await left.ConfigureAwait(false));
    }

    /// <summary>PHEXP: sets the life of a one-copy hash that exists, after deleting the fields in <paramref name="deleted"/> and setting those in <paramref name="set"/>; false when the hash is absent.</summary>
    internal Task<bool> PlainHashRefreshAsync(RedisKey key, long px, RedisValue[] deleted, HashEntry[] set)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(px, 1);
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.KeyExists(key));
        if (deleted.Length > 0)
        {
            _ = transaction.HashDeleteAsync(key, deleted, Master);
        }

        if (set.Length > 0)
        {
            _ = transaction.HashSetAsync(key, set, Master);
        }

        _ = transaction.KeyExpireAsync(key, TimeSpan.FromMilliseconds(px), ExpireWhen.Always, Master);
        return transaction.ExecuteAsync(Master);
    }

    // As the library counts a write: a seed for a hash that has no count, then one more.
    private static void CountWrite(ITransaction transaction, RedisKey key, long seed)
    {
        _ = transaction.HashSetAsync(key, KnownFieldNames.VersionKey, seed, When.NotExists, Master);
        _ = transaction.HashIncrementAsync(key, KnownFieldNames.VersionKey, 1, Master);
    }

    // A field delete counts on a hash that exists; a hash left with only its count is then removed, as the library removes it.
    private async Task<bool> PlainHashDeleteFieldsAsync(ITransaction transaction, RedisKey key, InstanceHashEffect effect)
    {
        transaction.AddCondition(Condition.KeyExists(key));
        CountWrite(transaction, key, effect.Seed);
        _ = transaction.HashDeleteAsync(key, effect.Args, Master);
        if (!await transaction.ExecuteAsync(Master).ConfigureAwait(false))
        {
            return true;
        }

        var emptied = _db.CreateTransaction();
        emptied.AddCondition(Condition.HashLengthEqual(key, 1));
        emptied.AddCondition(Condition.HashExists(key, KnownFieldNames.VersionKey));
        _ = emptied.HashDeleteAsync(key, KnownFieldNames.VersionKey, Master);
        _ = await emptied.ExecuteAsync(Master).ConfigureAwait(false);
        return true;
    }
}
