namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Retains the distinct leftover in-place keys of an inventory within a budget for their encoded names and entries, charged as the foreign source key listing charges them.</summary>
internal sealed class InstanceLeftoverListing(long limit)
{
    private readonly Dictionary<string, (string Cache, bool WasInvalid, bool NoTtl)> _keys = [with(StringComparer.Ordinal)];
    private long _used;

    public void Add(RedisKey key, string cache, bool wasInvalid, bool noTtl = false)
    {
        ReadOnlySpan<byte> physical = (byte[]?)key;
        var name = Convert.ToHexString(physical);
        if (_keys.ContainsKey(name))
        {
            return;
        }

        var bytes = 128L + (4L * physical.Length);
        if (bytes > limit - _used)
        {
            throw new InstanceForeignSourceKeyListingLimitException(limit);
        }

        _keys.Add(name, (cache, wasInvalid, noTtl));
        _used += bytes;
    }

    public InstanceLeftovers ToLeftovers()
    {
        if (_keys.Count == 0)
        {
            return InstanceLeftovers.None;
        }

        var perCache = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var (_, (cache, _, _)) in _keys)
        {
            perCache[cache] = perCache.GetValueOrDefault(cache) + 1;
        }

        return new InstanceLeftovers(
            [.. _keys.Keys.Order(StringComparer.Ordinal)],
            [.. _keys.Where(entry => entry.Value.WasInvalid).Select(entry => entry.Key).Order(StringComparer.Ordinal)],
            perCache)
        {
            NoTtlKeys = [.. _keys.Where(entry => entry.Value.NoTtl).Select(entry => entry.Key).Order(StringComparer.Ordinal)],
        };
    }
}
