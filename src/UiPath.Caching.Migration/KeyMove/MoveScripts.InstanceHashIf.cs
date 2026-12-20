namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    // KEYS 1 data. ARGV 1 guard field, 2 guard bytes, 3 life ('-1' leaves the life the hash has, a number sets it), 4 the hash effect, then its arguments. 0 the guard did not hold, 1 applied.
    // The guard compares the stored bytes of one field exactly; a missing key or field never matches. A merge that carries no life never touches the expiry: it passes the life the hash has, so a persistent hash stays so and one about to expire still does.
    private const string PlainHashIfScript = HashEffectLua + """
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        local kept = redis.call('PTTL', KEYS[1])
        if ARGV[3] == '-1' then
          local life = tostring(kept)
          if kept == 0 then life = '1' end
          hash_effect(KEYS[1], ARGV[4], 5, #ARGV, life)
        else
          hash_effect(KEYS[1], ARGV[4], 5, #ARGV, ARGV[3])
        end
        return 1
        """;

    // KEYS 1 data. ARGV 1 guard field, 2 guard bytes. 0 the guard did not hold, 1 deleted.
    private const string PlainDeleteIfScript = """
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        redis.call('DEL', KEYS[1])
        return 1
        """;

    /// <summary>The hash effect of a one-copy state in one script, applied only while the guard field holds exactly the guard bytes. Null when scripts are off. False when the guard did not hold.</summary>
    internal async Task<bool?> PlainHashIfAsync(RedisKey key, string guardField, RedisValue guard, InstanceHashEffect effect, long px)
    {
        CheckLife(px, nameof(px));
        var reply = await EvaluateAsync(PlainHashIfScript, [key], [guardField, guard, Ttl(px), effect.Letter, .. effect.ScriptArguments()]).ConfigureAwait(false);
        return reply is null ? null : (long)reply == 1;
    }

    /// <summary>The delete of a one-copy state, applied only while the guard field holds exactly the guard bytes. Null when scripts are off. False when the guard did not hold.</summary>
    internal async Task<bool?> PlainDeleteIfAsync(RedisKey key, string guardField, RedisValue guard)
    {
        var reply = await EvaluateAsync(PlainDeleteIfScript, [key], [guardField, guard]).ConfigureAwait(false);
        return reply is null ? null : (long)reply == 1;
    }
}
