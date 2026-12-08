using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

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

    /// <summary>PDEL: a plain delete of a one-copy state.</summary>
    internal Task<bool> PlainDeleteAsync(RedisKey key) => _db.KeyDeleteAsync(key, Master);

    /// <summary>CHKC: whether this side's control record still names the identity.</summary>
    internal Task<bool> HoldsControlAsync(RedisKey control, string id) => HoldsIdentityAsync(control, id);
}
