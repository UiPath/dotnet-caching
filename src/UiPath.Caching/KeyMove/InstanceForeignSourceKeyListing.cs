using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Retains distinct foreign source keys within a budget for their encoded names and entries.</summary>
internal sealed class InstanceForeignSourceKeyListing(long limit)
{
    public const long DefaultForeignSourceKeyListingMaxBytes = 64 * 1024 * 1024;

    private readonly HashSet<InstanceForeignSourceKey> _keys = [];
    private long _used;

    public IReadOnlyCollection<InstanceForeignSourceKey> Keys => _keys;

    public void Add(int database, RedisKey key)
    {
        ReadOnlySpan<byte> physical = (byte[]?)key;
        var entry = new InstanceForeignSourceKey(database, Convert.ToHexString(physical));
        if (_keys.Contains(entry))
        {
            return;
        }

        var bytes = 128L + (4L * physical.Length);
        if (bytes > limit - _used)
        {
            throw new InstanceForeignSourceKeyListingLimitException(limit);
        }

        _keys.Add(entry);
        _used += bytes;
    }
}
