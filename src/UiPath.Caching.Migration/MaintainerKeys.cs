namespace UiPath.Caching.Migration;

/// <summary>The exact lock key of a stream maintainer and the exact quarantine hash key it writes for a stream.</summary>
/// <param name="LockKey">The lock key.</param>
/// <param name="QuarantineKeyOf">The quarantine key the maintainer writes for a stream key, as the stack's key strategy renders it.</param>
internal sealed record MaintainerKeys(string LockKey, Func<string, string> QuarantineKeyOf, Func<string, string, bool>? InScope = null)
{
    private const string ProbeA = "a0a";
    private const string ProbeB = "b1b";

    private readonly Lazy<(string Head, string Tail)> _shape = new(() => ShapeOf(QuarantineKeyOf));

    /// <summary>A quarantine hash of this maintainer is its own only when it carries the owner marker; the maintainer with its lock scoped to a namespace writes one into every hash it makes, and works only on a hash that has it.</summary>
    public bool RequiresOwnerMarker { get; init; }

    /// <summary>Whether the maintainer these keys describe runs at all, asked when the keys are used; null for always.</summary>
    public Func<bool>? WhenActive { get; init; }

    public bool Active => WhenActive?.Invoke() ?? true;

    /// <summary>The literal text every quarantine key of this maintainer starts with.</summary>
    public string QuarantineHead => _shape.Value.Head;

    /// <summary>Whether the key is exactly the quarantine key of some stream: the marker, the stream key with its braces escaped, and the terminator, and nothing else.</summary>
    /// <param name="key">The logical key.</param>
    /// <param name="connectionPrefix">The connection prefix of the side the key is on, which the stream's physical key carries.</param>
    public bool IsQuarantineKey(string key, string connectionPrefix = "")
    {
        // The strategy's own rendering of a sample names what goes before and after the stream key (a sharded one wraps the name in braces); the stream key is what lies between, with its escapes undone, and a key of any other shape does not give itself back.
        // Two probes that differ at both ends: what their renderings share at the start and at the end is the strategy's, whatever text the namespace holds.
        var (head, tail) = _shape.Value;
        if (key.Length < head.Length + tail.Length || !key.StartsWith(head, StringComparison.Ordinal) || !key.EndsWith(tail, StringComparison.Ordinal))
        {
            return false;
        }

        // The stream it names must be one the maintainer scans, so another application's quarantine hash on a shared destination is not taken for this one's.
        var stream = Unescape(key[head.Length..^tail.Length]);
        return QuarantineKeyOf(stream) == key && (InScope?.Invoke(connectionPrefix, stream) ?? true);
    }

    private static (string Head, string Tail) ShapeOf(Func<string, string> quarantineKeyOf)
    {
        var first = quarantineKeyOf(ProbeA);
        var second = quarantineKeyOf(ProbeB);
        return (first[..CommonPrefix(first, second)], first[^CommonSuffix(first, second)..]);
    }

    private static int CommonPrefix(string a, string b)
    {
        var length = 0;
        while (length < a.Length && length < b.Length && a[length] == b[length])
        {
            length++;
        }

        return length;
    }

    private static int CommonSuffix(string a, string b)
    {
        var length = 0;
        while (length < a.Length && length < b.Length && a[^(length + 1)] == b[^(length + 1)])
        {
            length++;
        }

        return length;
    }

    private static string Unescape(string name) =>
        name.Replace("%7B", "{", StringComparison.Ordinal).Replace("%7D", "}", StringComparison.Ordinal).Replace("%25", "%", StringComparison.Ordinal);
}
