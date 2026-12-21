namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    // KEYS 1 data. ARGV 1 guard field, 2 guard bytes, 3 life ('-2' leaves the life the hash has, '-1' takes the expiry off, a number sets it, '@' and Unix milliseconds is an absolute deadline), 4 the tag field, 5 the hash effect, then its arguments. 0 the guard did not hold, 1 applied.
    // The guard compares the stored bytes of one field exactly; a missing key, a key that is not a hash and a missing field never match. A merge that carries no life (-2) sends no expiry command at all, so a persistent hash stays so and one about to expire still does.
    // A merge clears the tag field in the same step, as the library's own merge does: a hash that kept its marker would read as unreadable right after the write.
    private const string PlainHashIfScript = HashEffectLua + """
        if redis.call('TYPE', KEYS[1])['ok'] ~= 'hash' then return 0 end
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        local life = ARGV[3]
        hash_effect(KEYS[1], ARGV[5], 6, #ARGV, life)
        if ARGV[5] == 'm' then redis.call('HDEL', KEYS[1], ARGV[4]) end
        return 1
        """;

    // KEYS 1 data, 2 control, 3 fence. ARGV 1 id, 2 guard field, 3 guard bytes, 4 life as above, 5 the tag field, 6 the fence nonce, 7 the fence life in milliseconds, 8 the hash effect ('x' deletes the key), then its arguments. -1 the identity changed, 0 the guard did not hold, 1 applied.
    // A change that applies replaces the fence, so a step of an earlier write that is retried under the fence finds it moved and ends there instead of landing over this change.
    // The delete deletes the data and the old fence in one command, so the server checks the user's rights on both keys before it removes either (which allocates nothing, and an absent fence makes a retry drop), and then tries to leave its own, so a full server that refuses the new key still ends with no token that an older retry could match. A deadline is turned into the time left before the fence is written.
    private const string ControlledHashIfScript = HashEffectLua + """
        if redis.call('HGET', KEYS[2], 'id') ~= ARGV[1] then return -1 end
        if redis.call('TYPE', KEYS[1])['ok'] ~= 'hash' then return 0 end
        if redis.call('HGET', KEYS[1], ARGV[2]) ~= ARGV[3] then return 0 end
        if ARGV[8] == 'x' then
          redis.call('DEL', KEYS[1], KEYS[3])
          redis.pcall('SET', KEYS[3], ARGV[6], 'PX', ARGV[7])
          return 1
        end
        local life = ARGV[4]
        local left = life_left(life)
        redis.call('SET', KEYS[3], ARGV[6], 'PX', ARGV[7])
        hash_effect(KEYS[1], ARGV[8], 9, #ARGV, life, left)
        if ARGV[8] == 'm' then redis.call('HDEL', KEYS[1], ARGV[5]) end
        return 1
        """;

    // KEYS 1 data. ARGV 1 guard field, 2 guard bytes. 0 the guard did not hold, 1 deleted.
    private const string PlainDeleteIfScript = """
        if redis.call('TYPE', KEYS[1])['ok'] ~= 'hash' then return 0 end
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        redis.call('DEL', KEYS[1])
        return 1
        """;

    /// <summary>The hash effect of a one-copy state in one script, applied only while the guard field holds exactly the guard bytes. Null when scripts are off. False when the guard did not hold. <paramref name="px"/> is a life in milliseconds, <see cref="NoExpiry"/> to take the expiry off, or <see cref="KeepLife"/> to leave it; with <paramref name="absolute"/> it is a deadline in Unix milliseconds, which the server judges on its own clock.</summary>
    internal async Task<bool?> PlainHashIfAsync(RedisKey key, string guardField, RedisValue guard, InstanceHashEffect effect, long px, bool absolute = false)
    {
        if (px != KeepLife)
        {
            CheckLife(px, nameof(px));
        }

        var reply = await EvaluateAsync(PlainHashIfScript, [key], [guardField, guard, IfLife(px, absolute), KnownFieldNames.TagsKey, effect.Letter, .. effect.ScriptArguments()]).ConfigureAwait(false);
        return reply is null ? null : (long)reply == 1;
    }

    /// <summary>The hash effect (or, with a null effect, the delete) on a key under the identity, applied only while the guard field holds exactly the guard bytes, and replacing <paramref name="fence"/> when it applies. Null when scripts are off; -1 when the identity changed, 0 when the guard did not hold, 1 when applied. <paramref name="px"/> and <paramref name="absolute"/> are as for <see cref="PlainHashIfAsync"/>.</summary>
    internal async Task<long?> ControlledHashIfAsync(RedisKey key, RedisKey control, FenceBump fence, string id, string guardField, RedisValue guard, InstanceHashEffect? effect, long px, bool absolute = false)
    {
        if (px != KeepLife)
        {
            CheckLife(px, nameof(px));
        }

        RedisValue[] arguments = [id, guardField, guard, IfLife(px, absolute), KnownFieldNames.TagsKey, fence.Nonce, fence.TtlMilliseconds, effect?.Letter ?? "x", .. effect?.ScriptArguments() ?? []];
        var reply = await EvaluateAsync(ControlledHashIfScript, [key, control, fence.Fence], arguments).ConfigureAwait(false);
        return reply is null ? null : (long)reply;
    }

    /// <summary>The delete of a one-copy state, applied only while the guard field holds exactly the guard bytes. Null when scripts are off. False when the guard did not hold.</summary>
    internal async Task<bool?> PlainDeleteIfAsync(RedisKey key, string guardField, RedisValue guard)
    {
        var reply = await EvaluateAsync(PlainDeleteIfScript, [key], [guardField, guard]).ConfigureAwait(false);
        return reply is null ? null : (long)reply == 1;
    }

    private static RedisValue IfLife(long px, bool absolute)
    {
        if (px == KeepLife)
        {
            return "-2";
        }

        if (absolute)
        {
            return "@" + px.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        return Ttl(px);
    }
}