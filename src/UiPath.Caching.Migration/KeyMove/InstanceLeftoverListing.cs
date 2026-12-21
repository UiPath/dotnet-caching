namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Retains the distinct leftover in-place keys of an inventory within a budget for their encoded names and entries, charged as the foreign source key listing charges them. The listing is evidence for the operator: a key past the budget is still counted, with a 64-bit hash of its name for its distinctness, but its name is not kept, and the read never fails on it.</summary>
internal sealed class InstanceLeftoverListing(long limit)
{
    /// <summary>How many of the smallest names are kept apart from the listing, for the start report.</summary>
    public const int SmallestKept = 20;

    private readonly Dictionary<string, (string Cache, bool WasInvalid, bool NoTtl)> _keys = [with(StringComparer.Ordinal)];
    private readonly Dictionary<ulong, (string Cache, bool NoTtl)> _unlisted = [];
    private readonly SortedSet<string> _smallest = [with(StringComparer.Ordinal)];
    private long _used;

    public void Add(RedisKey key, string cache, bool wasInvalid, bool noTtl = false)
    {
        var physical = (byte[]?)key ?? [];
        var name = Convert.ToHexString(physical);
        KeepIfSmall(name);
        if (_keys.TryGetValue(name, out var seen))
        {
            // A key a SCAN returns twice is one key, and any read that found it without an expiry is the one that counts.
            if (noTtl && !seen.NoTtl)
            {
                _keys[name] = (seen.Cache, seen.WasInvalid, true);
            }

            return;
        }

        var bytes = InstanceForeignSourceKeyListing.EntryBytes(physical.Length);
        if (bytes <= limit - _used && _unlisted.Count == 0)
        {
            _keys.Add(name, (cache, wasInvalid, noTtl));
            _used += bytes;
            return;
        }

        var hash = NameHash(physical);
        _unlisted[hash] = _unlisted.TryGetValue(hash, out var earlier) ? (earlier.Cache, earlier.NoTtl || noTtl) : (cache, noTtl);
    }

    public InstanceLeftovers ToLeftovers()
    {
        if (_keys.Count == 0 && _unlisted.Count == 0)
        {
            return InstanceLeftovers.None;
        }

        var perCache = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var (_, (cache, _, _)) in _keys)
        {
            perCache[cache] = perCache.GetValueOrDefault(cache) + 1;
        }

        foreach (var (_, (cache, _)) in _unlisted)
        {
            perCache[cache] = perCache.GetValueOrDefault(cache) + 1;
        }

        return new InstanceLeftovers(
            [.. _keys.Keys.Order(StringComparer.Ordinal)],
            [.. _keys.Where(entry => entry.Value.WasInvalid).Select(entry => entry.Key).Order(StringComparer.Ordinal)],
            perCache)
        {
            NoTtlKeys = [.. _keys.Where(entry => entry.Value.NoTtl).Select(entry => entry.Key).Order(StringComparer.Ordinal)],
            Unlisted = _unlisted.Count,
            UnlistedNoTtl = _unlisted.Count(entry => entry.Value.NoTtl),
            Smallest = [.. _smallest],
        };
    }

    // FNV-1a over the bytes of the physical name.
    private static ulong NameHash(byte[] name)
    {
        var hash = 14695981039346656037UL;
        foreach (var value in name)
        {
            hash = unchecked((hash ^ value) * 1099511628211UL);
        }

        return hash;
    }

    // Every distinct name is offered, whether or not the listing keeps it, so the report's names are the smallest of all and not of those the scan met first.
    private void KeepIfSmall(string name)
    {
        if (_smallest.Count < SmallestKept || string.CompareOrdinal(name, _smallest.Max) < 0)
        {
            if (_smallest.Add(name) && _smallest.Count > SmallestKept)
            {
                _smallest.Remove(_smallest.Max!);
            }
        }
    }
}
