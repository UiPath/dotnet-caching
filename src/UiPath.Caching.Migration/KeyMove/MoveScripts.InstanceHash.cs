namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    /// <summary>A hash publish found its staging key gone or holding another field count: it expired before the publish. Nothing is published.</summary>
    internal const long StagingLost = -19;

    /// <summary>A hash copy needs scripts on both sides; a side without them copies no hash.</summary>
    internal const long HashScriptsRequired = -20;

    /// <summary>The fields one HSET of a staging write or one HPTTL of a snapshot carries.</summary>
    internal const int HashChunk = 512;

    private const string HashLetter = "h";
    private const string HashReadNeedsScripts = "A hash is read with its evidence only through scripts.";
    private const string HashReadDiscarded = "The server discarded the read of a hash.";
    private const string DigestLetter = "d";

    // The value a hash over the field limit reads as, before its field count: never a digest, and never proof of content.
    private const string OverLimitPrefix = "h2:over:";

    // The value of a data key as the instance scripts compare it: the bytes of a string, the digest of a hash, false when absent.
    // The digest is the field count and the word-wise sum mod 2^32 of the SHA1 of each field and value, each prefixed by its length, so the
    // same fields give the same digest on either server whatever order HGETALL returns them in. It tells content apart; it guards nothing.
    // A hash over the limit reads as 'h2:over:' and its count, with no HGETALL: callers pass the field count of the digest they compare with.
    private const string HeldValueLua = $$"""
        local function hash_digest(entries)
          local words = {0, 0, 0, 0, 0}
          for i = 1, #entries, 2 do
            local h = redis.sha1hex(#entries[i] .. ':' .. entries[i] .. #entries[i + 1] .. ':' .. entries[i + 1])
            for w = 1, 5 do words[w] = (words[w] + tonumber(string.sub(h, w * 8 - 7, w * 8), 16)) % 4294967296 end
          end
          return string.format('h2:%.0f:%08x%08x%08x%08x%08x', #entries / 2, words[1], words[2], words[3], words[4], words[5])
        end
        local function digest_count(digest)
          if type(digest) ~= 'string' then return 0 end
          return tonumber(string.match(digest, '^h2:(%d+):')) or 0
        end
        local function held_value(key, limit)
          local kind = redis.call('TYPE', key)['ok']
          if kind == 'hash' then
            local n = redis.call('HLEN', key)
            if n > limit then return '{{OverLimitPrefix}}' .. n end
            return hash_digest(redis.call('HGETALL', key))
          end
          if kind == 'none' then return false end
          return redis.call('GET', key)
        end
        local function field_ttl(key, entries)
          local names = {}
          for i = 1, #entries, 2 do names[#names + 1] = entries[i] end
          for first = 1, #names, 512 do
            local last = math.min(first + 511, #names)
            for _, ttl in ipairs(redis.call('HPTTL', key, 'FIELDS', last - first + 1, unpack(names, first, last))) do
              if ttl >= 0 then return true end
            end
          end
          return false
        end
        local function hash_fields(key, cap, ttls)
          local kind = redis.call('TYPE', key)['ok']
          if kind == 'none' then return false, {0} end
          if kind ~= 'hash' then return false, {3} end
          local n = redis.call('HLEN', key)
          if n > cap then return false, {1, n} end
          local entries = redis.call('HGETALL', key)
          if ttls and field_ttl(key, entries) then return false, {2} end
          return hash_digest(entries), {0, entries}
        end
        """ + "\n";

    // The hash effect of an instance write on a key, from ARGV first to last: the count field, its seed, then r replaces the hash, m merges fields, f deletes fields.
    // Each counts the write in the count field, as the library's writes do, and a field delete that leaves only the count removes the key.
    // A replace or a merge then takes the life in milliseconds; '-1' leaves a replaced hash with none and takes the expiry off a merged one, as the library's merge does.
    // A life that starts with '@' is an absolute deadline in Unix milliseconds, so a command that runs after it deletes the hash instead of giving it a new life. The time left is read before the first write, so a server that refuses the clock fails the script before anything has changed, and again right before the expiry is set, because a server before 7.0 lets its clock run while a script does; a caller that writes before the effect passes the first reading in as the last argument.
    private const string HashEffectLua = """
        local function count_write(key, version, seed)
          redis.call('HSETNX', key, version, seed)
          redis.pcall('HINCRBY', key, version, 1)
        end
        local function life_left(life)
          if string.sub(life, 1, 1) ~= '@' then return nil end
          local t = redis.call('TIME')
          return tonumber(string.sub(life, 2)) - (t[1] * 1000 + math.floor(t[2] / 1000))
        end
        local function hash_effect(key, op, first, last, life, resolved)
          local version, seed = ARGV[first], ARGV[first + 1]
          first = first + 2
          if op == 'f' then
            if redis.call('EXISTS', key) == 0 then return end
            count_write(key, version, seed)
            for i = first, last, 512 do redis.call('HDEL', key, unpack(ARGV, i, math.min(i + 511, last))) end
            if redis.call('HLEN', key) == 1 and redis.call('HEXISTS', key, version) == 1 then redis.call('HDEL', key, version) end
            return
          end
          local left = resolved or life_left(life)
          if left and left <= 0 then
            redis.call('DEL', key)
            return
          end
          if op == 'r' then redis.call('DEL', key) end
          for i = first, last, 1024 do redis.call('HSET', key, unpack(ARGV, i, math.min(i + 1023, last))) end
          count_write(key, version, seed)
          if life == '-2' then return end
          if left then
            left = life_left(life)
            if left > 0 then redis.call('PEXPIRE', key, string.format('%.0f', left)) else redis.call('DEL', key) end
          elseif life ~= '-1' then redis.call('PEXPIRE', key, life)
          elseif op == 'm' then redis.call('PERSIST', key) end
        end
        """ + "\n";

    // KEYS 1 control, 2 fence, 3 data, 4 tokens, 5 the witness held here of the source, 6 the copy record, 7 the staging hash, then the witness index and the token digest.
    // ARGV 1 to 13 as the string publish, with 4 the digest of the source hash, 14 the field count of the staging hash, then the members of the witness VCHK compared.
    // The string publish's rules hold; the copy is the staging hash renamed over the data key, which then takes the deadline. Every refusal deletes the staging hash.
    private const string InstanceHashPublishScript = ControlLiveLua + WitnessDigestLua + HeldValueLua + """
        local staging = KEYS[7]
        local function refuse(code)
          redis.call('DEL', staging)
          return code
        end
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return refuse(exit_fenced) end
        if control == 'changed' then return refuse(-1) end
        if redis.call('GET', KEYS[2]) ~= ARGV[2] then return refuse(0) end
        if redis.call('SCARD', KEYS[5]) ~= #ARGV - 14 then return refuse(-14) end
        for i = 15, #ARGV do
          if redis.call('SISMEMBER', KEYS[5], ARGV[i]) == 0 then return refuse(-14) end
        end
        local function now()
          local t = redis.call('TIME')
          return t[1] * 1000 + math.floor(t[2] / 1000)
        end
        local timed = ARGV[5] ~= '-1'
        local capture, source = tonumber(ARGV[6]), tonumber(ARGV[13])
        local deadline = capture + tonumber(ARGV[5])
        if timed and now() < capture then return refuse(-15) end
        local function full() return redis.call('SCARD', KEYS[4]) >= tonumber(ARGV[11]) end
        local function record(code)
          redis.call('SADD', KEYS[4], ARGV[9])
          redis.call('PERSIST', KEYS[4])
          if KEYS[8] then
            redis.call('SADD', KEYS[8], ARGV[10])
            if KEYS[9] then track_added(redis.call, KEYS[4], KEYS[9], ARGV[9]) end
          end
          return code
        end
        local function bounded()
          local left = redis.call('PTTL', KEYS[3])
          if left < 0 then return false end
          if left <= deadline - now() then return true end
          local recorded = tonumber(redis.call('GET', KEYS[6]))
          if source < 0 or not recorded or recorded > source then return false end
          for _ = 1, 3 do
            local before = redis.call('PTTL', KEYS[6])
            local copy = redis.call('PTTL', KEYS[3])
            if redis.call('PTTL', KEYS[6]) == before then return before >= 0 and copy <= before end
          end
          return false
        end
        if ARGV[3] == 'nx' then
          local held = held_value(KEYS[3], digest_count(ARGV[4]))
          if held then
            if held ~= ARGV[4] or (timed and not bounded()) then return refuse(3) end
            if full() then return refuse(-6) end
            return refuse(record(2))
          end
          if redis.call('SCARD', KEYS[4]) > 0 then
            if full() then return refuse(-6) end
            return refuse(record(4))
          end
        end
        if full() then return refuse(-6) end
        if redis.call('HLEN', staging) ~= tonumber(ARGV[14]) then return refuse(-19) end
        if not timed then
          redis.call('RENAME', staging, KEYS[3])
          redis.call('PERSIST', KEYS[3])
        else
          local left = deadline - now()
          if left < 1 then return refuse(-3) end
          local at = string.format('%.0f', deadline)
          local copied = ARGV[3] == 'nx' and source >= 0
          redis.call('RENAME', staging, KEYS[3])
          if ARGV[12] == '1' then
            redis.call('PEXPIREAT', KEYS[3], at)
            if copied then redis.call('SET', KEYS[6], ARGV[13], 'PXAT', at) end
          else
            redis.call('PEXPIRE', KEYS[3], string.format('%.0f', left))
            if copied then redis.call('SET', KEYS[6], ARGV[13], 'PX', string.format('%.0f', left)) end
          end
        end
        redis.call('SET', KEYS[2], ARGV[7], 'PX', ARGV[8])
        return record(1)
        """;

    private static readonly Version HashFieldTtlMinimum = new(7, 4);

    // HPTTL, from Redis 7.4.
    private bool HashFieldTtl => _serverVersion is { } version && version >= HashFieldTtlMinimum;

    /// <summary>Whether a hash unit's value read over the field limit: it carries no digest, so no compare may rest on it.</summary>
    internal static bool IsOverLimit(RedisValue value) => value.StartsWith(OverLimitPrefix);

    /// <summary>SNAP of a hash: <see cref="InstanceSnapshotAsync"/> with the fields of the hash as raw bytes and its digest as the value. A hash over <paramref name="maxFields"/>, one with a field TTL, or a key of another type is refused with no fields; null when the identity refuses.</summary>
    internal async Task<InstanceHashSnapshot?> InstanceHashSnapshotAsync(InstanceWitnessKeys keys, string id, int maxFields)
    {
        if (!UsesScripts)
        {
            return InstanceHashSnapshot.Refused(InstanceHashRefusal.NoScripts);
        }

        var effect = keys.Key.Effect;
        var sets = SnapshotSets(keys, InstanceReads.Snapshot);
        var fields = SnapshotFields(InstanceReads.Snapshot & ~InstanceReads.Value) + HashLetter;
        var reply = await EvaluateAsync(
            InstanceSnapshotScript, [effect.Control, effect.Data, effect.Fence, effect.Marker, .. sets], [id, fields, ExpiryTime ? "1" : "0", maxFields, HashFieldTtl ? "1" : "0"])
            .ConfigureAwait(false);
        if (reply is null)
        {
            return InstanceHashSnapshot.Refused(InstanceHashRefusal.NoScripts);
        }

        if (reply.IsNull || (RedisResult[]?)reply is not { } parts)
        {
            return null;
        }

        if ((RedisResult[]?)parts[^1] is not [var code, .. var rest])
        {
            return null;
        }

        var refusal = (InstanceHashRefusal)(long)code;
        var entries = refusal == InstanceHashRefusal.None && rest is [var read, ..] ? (RedisValue[]?)read ?? [] : [];
        var setsRead = parts[6..^1].Select(static part => (RedisValue[]?)part ?? []).ToArray();
        var snapshot = ReadSnapshot((RedisValue)parts[0], (RedisValue)parts[1], ((long)parts[2], (long)parts[5]), (RedisValue)parts[3], (RedisValue)parts[4], setsRead);
        return new InstanceHashSnapshot(snapshot, entries, refusal);
    }

    /// <summary>STAGE: writes the fields to a staging hash that lives <paramref name="lifeMilliseconds"/>, in one transaction.</summary>
    internal Task<bool> InstanceStageAsync(RedisKey staging, RedisValue[] entries, long lifeMilliseconds)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(lifeMilliseconds, 1);
        var transaction = _db.CreateTransaction();
        _ = transaction.KeyDeleteAsync(staging, Master);
        for (var first = 0; first < entries.Length; first += HashChunk * 2)
        {
            var count = Math.Min(HashChunk * 2, entries.Length - first);
            var chunk = new HashEntry[count / 2];
            for (var i = 0; i < chunk.Length; i++)
            {
                chunk[i] = new HashEntry(entries[first + (2 * i)], entries[first + (2 * i) + 1]);
            }

            _ = transaction.HashSetAsync(staging, chunk, Master);
        }

        _ = transaction.KeyExpireAsync(staging, TimeSpan.FromMilliseconds(lifeMilliseconds), ExpireWhen.Always, Master);
        return transaction.ExecuteAsync(Master);
    }

    /// <summary>PUB of a hash: <see cref="InstancePublishAsync"/> with the staging hash renamed over the data key; <see cref="StagingLost"/> when the staging hash expired.</summary>
    internal async Task<long> InstanceHashPublishAsync(
        CheckedMoveKeys keys, RedisKey witnesses, RedisKey staging, long fieldCount, string id, InstancePublication publication, WitnessIndex index, Func<bool>? owned = null)
    {
        RequireIndexName(index);
        var p = publication;
        CheckLife(p.Life, nameof(publication));
        RequireOwnership(owned);
        var reply = await EvaluateAsync(
            InstanceHashPublishScript,
            [keys.Control, keys.Fence, keys.Data, keys.Tokens, witnesses, CopyRecord(keys), staging, .. IndexKeys(index)],
            [
                id, p.Fence, p.OnlyIfAbsent ? "nx" : "set", p.Value, Ttl(p.Life), p.CapturedAt, p.NewFence, p.FenceTtlMilliseconds, p.Token, index.Member, WitnessTokenLimit,
                AbsoluteExpiry ? "1" : "0", p.SourceExpiry, fieldCount, .. p.Witnessed,
            ]).ConfigureAwait(false);
        return reply is null ? HashScriptsRequired : (long)reply;
    }
}
