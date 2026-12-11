namespace UiPath.Caching;

/// <summary>Structural equality for <c>byte[]</c> members: <see cref="MemorySetCache"/> keys its snapshot on serialized members, and by-reference equality would make every lookup miss and report that as authoritative.</summary>
internal sealed class ByteArrayEqualityComparer : IEqualityComparer<byte[]>
{
    public static readonly ByteArrayEqualityComparer Instance = new();

    private ByteArrayEqualityComparer()
    {
    }

    public bool Equals(byte[]? x, byte[]? y) =>
        ReferenceEquals(x, y) || (x is not null && y is not null && x.AsSpan().SequenceEqual(y));

    public int GetHashCode(byte[]? obj)
    {
        if (obj is null)
        {
            return 0;
        }
        var hash = new HashCode();
        hash.AddBytes(obj);
        return hash.ToHashCode();
    }
}
