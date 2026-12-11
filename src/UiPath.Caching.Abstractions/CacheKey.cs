using System.Buffers;
using System.Globalization;
using System.Text;

namespace UiPath.Caching;

public readonly struct CacheKey : IEquatable<CacheKey>
{
    /// <summary>Longest name normalized on the stack; a longer one rents a buffer.</summary>
    private const int StackBufferLength = 256;
    private static readonly SearchValues<char> UpperAscii = SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZ");

    private static CacheKeyCasing _defaultCasing = CacheKeyCasing.Insensitive;

    public CacheKey()
    : this(string.Empty)
    {
    }

    public CacheKey(string? name)
    : this(name, DefaultCasing)
    {
    }

    /// <summary>
    /// Builds a key. <see cref="CacheKeyCasing.Insensitive"/> trims and lowercases the name, <see cref="CacheKeyCasing.Sensitive"/> only trims,
    /// <see cref="CacheKeyCasing.Verbatim"/> keeps it exactly (null or empty is the empty key, whitespace-only throws; <see cref="Verbatim(string)"/> throws for all three).
    /// An unrecognized value is rejected rather than treated as sensitive, which would silently stop lowercasing and relocate every key built with it.
    /// </summary>
    public CacheKey(string? name, CacheKeyCasing casing)
    {
        Casing = casing;
        Name = casing switch
        {
            CacheKeyCasing.Insensitive => name?.Trim().ToLowerInvariant() ?? string.Empty,
            CacheKeyCasing.Sensitive => name?.Trim() ?? string.Empty,
            _ => RareName(name, casing),
        };
    }

    /// <summary>Builds a key from text that is not yet a string, normalized as the string constructor normalizes it, into one new string.</summary>
    public CacheKey(ReadOnlySpan<char> name)
    : this(name, DefaultCasing)
    {
    }

    /// <inheritdoc cref="CacheKey(ReadOnlySpan{char})"/>
    public CacheKey(ReadOnlySpan<char> name, CacheKeyCasing casing)
    {
        Casing = casing;
        Name = casing switch
        {
            CacheKeyCasing.Insensitive or CacheKeyCasing.Sensitive => Normalize(name, casing),
            _ => RareName(name, casing),
        };
    }

    /// <summary>
    /// Process-global casing for keys built without an explicit mode; seeded from <c>CacheOptions.KeyCasing</c>.
    /// Set only at startup. Rejects a value outside the enum on assignment rather than at the next key built,
    /// since this is global state and the throw would otherwise surface far from the assignment that caused it.
    /// </summary>
    public static CacheKeyCasing DefaultCasing
    {
        get => _defaultCasing;
        set => _defaultCasing = value is CacheKeyCasing.Insensitive or CacheKeyCasing.Sensitive
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), value, $"Unsupported {nameof(CacheKeyCasing)} value.");
    }

    public static CacheKey Null { get; } = new CacheKey(null);

    public string Name { get; }

    /// <summary>Normalization mode this key was built with; not part of equality.</summary>
    public CacheKeyCasing Casing { get; }

    public bool IsNull => string.IsNullOrEmpty(Name);

    public static implicit operator string(CacheKey cacheKey) =>
        cacheKey.Name;

    public static implicit operator CacheKey(string? cacheKey)
    {
        if (cacheKey == null)
        {
            return default;
        }

        return new CacheKey(cacheKey);
    }

    public static implicit operator CacheKey(int value) =>
        new(value.ToString(CultureInfo.InvariantCulture));

    public static implicit operator CacheKey(long value) =>
        new(value.ToString(CultureInfo.InvariantCulture));

    public static implicit operator CacheKey(Guid value) =>
        new(value.ToString());

    public static bool operator ==(CacheKey left, CacheKey right) =>
        left.Equals(right);

    public static bool operator !=(CacheKey left, CacheKey right) =>
        !(left == right);

    /// <summary>A key whose name is exactly <paramref name="name"/>: not trimmed, not lowercased, whatever <see cref="DefaultCasing"/> is.</summary>
    /// <exception cref="ArgumentException"><paramref name="name"/> is null, empty or only whitespace.</exception>
    public static CacheKey Verbatim(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return new CacheKey(name, CacheKeyCasing.Verbatim);
    }

    /// <summary>New key from <paramref name="name"/>, preserving this key's casing mode.</summary>
    public CacheKey WithName(string? name) => new(name, Casing);

    public override bool Equals(object? obj) =>
        obj is CacheKey cacheKey && Equals(cacheKey);

    public bool Equals(CacheKey other) =>
        string.Equals(Name, other.Name, StringComparison.Ordinal);

    public override string ToString() =>
        Name;

    public override int GetHashCode() =>
        HashCode.Combine(Name, IsNull);

    /// <summary>Trims <paramref name="name"/> (not for <see cref="CacheKeyCasing.Verbatim"/>), lowercasing it for <see cref="CacheKeyCasing.Insensitive"/>, into <paramref name="destination"/>; false when it does not fit.</summary>
    internal static bool TryNormalize(ReadOnlySpan<char> name, Span<char> destination, CacheKeyCasing casing, out int written)
    {
        if (casing != CacheKeyCasing.Verbatim)
        {
            name = name.Trim();
        }

        if (name.Length > destination.Length)
        {
            written = 0;
            return false;
        }

        // Lowercasing always copies and is slow under invariant globalization; ASCII with no capitals is already what it would write.
        if (casing != CacheKeyCasing.Insensitive || IsLowerAscii(name))
        {
            name.CopyTo(destination);
            written = name.Length;
        }
        else
        {
            written = name.ToLowerInvariant(destination);
        }

        return true;
    }

    // Out of line so the string constructor stays small enough to inline into every string-key call.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static string RareName(string? name, CacheKeyCasing casing) =>
        casing == CacheKeyCasing.Verbatim ? VerbatimName(name) : throw Unsupported(casing);

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static string RareName(ReadOnlySpan<char> name, CacheKeyCasing casing)
    {
        if (casing != CacheKeyCasing.Verbatim)
        {
            throw Unsupported(casing);
        }

        return VerbatimName(name.IsEmpty ? null : name.ToString());
    }

    private static ArgumentOutOfRangeException Unsupported(CacheKeyCasing casing) =>
        new(nameof(casing), casing, $"Unsupported {nameof(CacheKeyCasing)} value.");

    private static string VerbatimName(string? name)
    {
        if (string.IsNullOrEmpty(name))
        {
            return string.Empty;
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return name;
    }

    private static bool IsLowerAscii(ReadOnlySpan<char> name) =>
        !name.ContainsAny(UpperAscii) && Ascii.IsValid(name);

    private static string Normalize(ReadOnlySpan<char> name, CacheKeyCasing casing)
    {
        name = name.Trim();
        if (name.IsEmpty)
        {
            return string.Empty;
        }

        char[]? rented = name.Length <= StackBufferLength ? null : ArrayPool<char>.Shared.Rent(name.Length);
        Span<char> buffer = rented is null ? stackalloc char[StackBufferLength] : rented;
        TryNormalize(name, buffer, casing, out var written);
        var normalized = new string(buffer[..written]);
        if (rented is not null)
        {
            ArrayPool<char>.Shared.Return(rented);
        }

        return normalized;
    }
}
