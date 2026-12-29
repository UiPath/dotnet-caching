namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    /// <summary>PSET: a plain write of a one-copy state, with no identity, token or witness.</summary>
    internal Task<bool> PlainSetAsync(RedisKey key, RedisValue value, long px)
    {
        CheckLife(px, nameof(px));
        TimeSpan? expiry = px == NoExpiry ? null : TimeSpan.FromMilliseconds(px);
        return _db.StringSetAsync(key, value, expiry, When.Always, Master);
    }

    /// <summary>PGET: a plain read of a one-copy state, from the primary.</summary>
    internal Task<RedisValue> PlainGetAsync(RedisKey key) => _db.StringGetAsync(key, Master);

    /// <summary>PMGET: as <see cref="PlainGetAsync"/> for many keys in one command; on a cluster they share a slot.</summary>
    internal Task<RedisValue[]> PlainGetManyAsync(RedisKey[] keys) => _db.StringGetAsync(keys, Master);

    /// <summary>The identity a control record holds, from the primary.</summary>
    internal Task<RedisValue> ControlIdAsync(RedisKey control) => _db.HashGetAsync(control, StateFields.Id, Master);

    /// <summary>PSETNX: a plain write of a one-copy state that never replaces a value; false when the key held one.</summary>
    internal Task<bool> PlainSetIfAbsentAsync(RedisKey key, RedisValue value, long px)
    {
        CheckLife(px, nameof(px));
        TimeSpan? expiry = px == NoExpiry ? null : TimeSpan.FromMilliseconds(px);
        return _db.StringSetAsync(key, value, expiry, When.NotExists, Master);
    }

    /// <summary>PSWAP: replaces the value of a one-copy state only while it still holds <paramref name="expected"/>; false when it changed first.</summary>
    internal async Task<bool> PlainSwapAsync(RedisKey key, RedisValue expected, RedisValue value, long px)
    {
        CheckLife(px, nameof(px));
        TimeSpan? expiry = px == NoExpiry ? null : TimeSpan.FromMilliseconds(px);
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.StringEqual(key, expected));
        _ = transaction.StringSetAsync(key, value, expiry, When.Always);
        return await transaction.ExecuteAsync(Master).ConfigureAwait(false);
    }

    /// <summary>PPTTL: the remaining life of a one-copy state, from the primary; null for an absent key and for one with no expiry.</summary>
    internal Task<TimeSpan?> PlainTimeToLiveAsync(RedisKey key) => _db.KeyTimeToLiveAsync(key, Master);

    /// <summary>PEXPIRE: sets the remaining life of a one-copy state; false when the key is absent.</summary>
    internal Task<bool> PlainExpireAsync(RedisKey key, long px)
    {
        CheckLife(px, nameof(px));
        return _db.KeyExpireAsync(key, TimeSpan.FromMilliseconds(px), Master);
    }

    /// <summary>PEXISTS: whether a key exists, from the primary.</summary>
    internal Task<bool> PlainExistsAsync(RedisKey key) => _db.KeyExistsAsync(key, Master);

    /// <summary>PDEL: a plain delete of a one-copy state.</summary>
    internal Task<bool> PlainDeleteAsync(RedisKey key) => _db.KeyDeleteAsync(key, Master);

    /// <summary>CHKC: whether this side's control record still names the identity.</summary>
    internal Task<bool> HoldsControlAsync(RedisKey control, string id) => HoldsIdentityAsync(control, id);
}
