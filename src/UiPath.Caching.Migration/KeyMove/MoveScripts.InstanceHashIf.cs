namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    // KEYS 1 data. ARGV 1 guard field, 2 guard bytes, 3 life ('-2' leaves the life the hash has, '-1' takes the expiry off, a number sets it), 4 the tag field, 5 the hash effect, then its arguments. 0 the guard did not hold, 1 applied.
    // The guard compares the stored bytes of one field exactly; a missing key or field never matches. A merge that carries no life never touches the expiry: it passes the life the hash has, so a persistent hash stays so and one about to expire still does.
    // A merge clears the tag field in the same step, as the library's own merge does: a hash that kept its marker would read as unreadable right after the write.
    private const string PlainHashIfScript = HashEffectLua + """
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        local life = ARGV[3]
        if life == '-2' then
          local kept = redis.call('PTTL', KEYS[1])
          life = tostring(kept)
          if kept == 0 then life = '1' end
        end
        hash_effect(KEYS[1], ARGV[5], 6, #ARGV, life)
        if ARGV[5] == 'm' then redis.call('HDEL', KEYS[1], ARGV[4]) end
        return 1
        """;

    // KEYS 1 data, 2 control. ARGV 1 id, 2 guard field, 3 guard bytes, 4 life as above, 5 the tag field, 6 the hash effect ('x' deletes the key), then its arguments. -1 the identity changed, 0 the guard did not hold, 1 applied.
    private const string ControlledHashIfScript = HashEffectLua + """
        if redis.call('HGET', KEYS[2], 'id') ~= ARGV[1] then return -1 end
        if redis.call('HGET', KEYS[1], ARGV[2]) ~= ARGV[3] then return 0 end
        if ARGV[6] == 'x' then
          redis.call('DEL', KEYS[1])
          return 1
        end
        local life = ARGV[4]
        if life == '-2' then
          local kept = redis.call('PTTL', KEYS[1])
          life = tostring(kept)
          if kept == 0 then life = '1' end
        end
        hash_effect(KEYS[1], ARGV[6], 7, #ARGV, life)
        if ARGV[6] == 'm' then redis.call('HDEL', KEYS[1], ARGV[5]) end
        return 1
        """;

    // KEYS 1 data. ARGV 1 guard field, 2 guard bytes. 0 the guard did not hold, 1 deleted.
    private const string PlainDeleteIfScript = """
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        redis.call('DEL', KEYS[1])
        return 1
        """;

    /// <summary>The hash effect of a one-copy state in one script, applied only while the guard field holds exactly the guard bytes. Null when scripts are off. False when the guard did not hold. <paramref name="px"/> is a life in milliseconds, <see cref="NoExpiry"/> to take the expiry off, or <see cref="KeepLife"/> to leave it.</summary>
    internal async Task<bool?> PlainHashIfAsync(RedisKey key, string guardField, RedisValue guard, InstanceHashEffect effect, long px)
    {
        if (px != KeepLife)
        {
            CheckLife(px, nameof(px));
        }

        var reply = await EvaluateAsync(PlainHashIfScript, [key], [guardField, guard, px == KeepLife ? "-2" : Ttl(px), KnownFieldNames.TagsKey, effect.Letter, .. effect.ScriptArguments()]).ConfigureAwait(false);
        return reply is null ? null : (long)reply == 1;
    }

    /// <summary>The hash effect (or, with a null effect, the delete) on a key under the identity, applied only while the guard field holds exactly the guard bytes. Null when scripts are off; -1 when the identity changed, 0 when the guard did not hold, 1 when applied. <paramref name="px"/> is as for <see cref="PlainHashIfAsync"/>.</summary>
    internal async Task<long?> ControlledHashIfAsync(RedisKey key, RedisKey control, string id, string guardField, RedisValue guard, InstanceHashEffect? effect, long px)
    {
        if (px != KeepLife)
        {
            CheckLife(px, nameof(px));
        }

        RedisValue[] arguments = [id, guardField, guard, px == KeepLife ? "-2" : Ttl(px), KnownFieldNames.TagsKey, effect?.Letter ?? "x", .. effect?.ScriptArguments() ?? []];
        var reply = await EvaluateAsync(ControlledHashIfScript, [key, control], arguments).ConfigureAwait(false);
        return reply is null ? null : (long)reply;
    }

    /// <summary>The delete of a one-copy state, applied only while the guard field holds exactly the guard bytes. Null when scripts are off. False when the guard did not hold.</summary>
    internal async Task<bool?> PlainDeleteIfAsync(RedisKey key, string guardField, RedisValue guard)
    {
        var reply = await EvaluateAsync(PlainDeleteIfScript, [key], [guardField, guard]).ConfigureAwait(false);
        return reply is null ? null : (long)reply == 1;
    }
}
