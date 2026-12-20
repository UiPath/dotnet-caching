namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Literal byte prefixes compiled once: a prefix another one already starts is dropped, and the rest are sorted, so a key matches with one binary search over its bytes.</summary>
internal sealed class KeyPrefixSet
{
    public static readonly KeyPrefixSet Empty = new([]);

    private readonly byte[][] _sorted;

    private KeyPrefixSet(byte[][] sorted) => _sorted = sorted;

    public int Count => _sorted.Length;

    /// <summary>The prefixes kept, in byte order.</summary>
    public IReadOnlyList<byte[]> Prefixes => _sorted;

    public static KeyPrefixSet Of(IEnumerable<byte[]> prefixes)
    {
        var sorted = prefixes.Where(prefix => prefix.Length > 0).Distinct(ByteArrayComparer.Instance).OrderBy(prefix => prefix, ByteOrder.Instance).ToArray();
        var kept = new List<byte[]>(sorted.Length);
        foreach (var prefix in sorted)
        {
            // In byte order a prefix comes right before the keys it starts, so only the last one kept can cover the next.
            if (kept.Count == 0 || !prefix.AsSpan().StartsWith(kept[^1]))
            {
                kept.Add(prefix);
            }
        }

        return kept.Count == 0 ? Empty : new KeyPrefixSet([.. kept]);
    }

    /// <summary>Whether one of the prefixes starts <paramref name="key"/>.</summary>
    public bool Matches(ReadOnlySpan<byte> key)
    {
        // No kept prefix starts another, so the only one that can start the key is the greatest one not above it.
        var low = 0;
        var high = _sorted.Length - 1;
        var candidate = -1;
        while (low <= high)
        {
            var middle = low + ((high - low) >> 1);
            if (_sorted[middle].AsSpan().SequenceCompareTo(key) <= 0)
            {
                candidate = middle;
                low = middle + 1;
            }
            else
            {
                high = middle - 1;
            }
        }

        return candidate >= 0 && key.StartsWith(_sorted[candidate]);
    }

    private sealed class ByteOrder : IComparer<byte[]>
    {
        public static readonly ByteOrder Instance = new();

        public int Compare(byte[]? x, byte[]? y) => x.AsSpan().SequenceCompareTo(y);
    }

    private sealed class ByteArrayComparer : IEqualityComparer<byte[]>
    {
        public static readonly ByteArrayComparer Instance = new();

        public bool Equals(byte[]? x, byte[]? y) => x.AsSpan().SequenceEqual(y);

        public int GetHashCode(byte[] obj)
        {
            var hash = new HashCode();
            hash.AddBytes(obj);
            return hash.ToHashCode();
        }
    }
}
