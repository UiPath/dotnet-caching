using System.Buffers;

namespace UiPath.Caching.Migration;

/// <summary>An immutable set of native key part values in the order declared by a format.</summary>
public readonly struct NativeKeyParts : IEquatable<NativeKeyParts>
{
    private static readonly SearchValues<char> Allowed = SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-");
    private readonly string[]? _names;
    private readonly string?[]? _values;

    /// <summary>Copies the part names and their values, using null for an unset part.</summary>
    public NativeKeyParts(IReadOnlyList<string> names, params string?[] values)
    {
        if (names.Count != values.Length || values.Any(value => value is not null && !IsValidValue(value)))
        {
            throw new ArgumentException("Provide one value per part, each null or 1–64 characters from [A-Za-z0-9._-].", nameof(values));
        }

        if (names.Any(string.IsNullOrWhiteSpace) || names.Distinct(StringComparer.Ordinal).Count() != names.Count)
        {
            throw new ArgumentException("Part names must be nonblank and unique.", nameof(names));
        }

        _names = values.Any(value => value is not null) ? [.. names] : null;
        _values = _names is null ? null : [.. values];
    }

    /// <summary>Represents all parts unset, regardless of the format.</summary>
    public static NativeKeyParts None => default;

    /// <summary>The value at the declared position.</summary>
    public string? this[int index] => _values?[index];

    /// <summary>The value of a named part, or null when it is unset or absent.</summary>
    public string? this[string name] =>
        _names is not null && Array.IndexOf(_names, name) is var index and >= 0 ? this[index] : null;

    public static bool operator ==(NativeKeyParts left, NativeKeyParts right) => left.Equals(right);

    public static bool operator !=(NativeKeyParts left, NativeKeyParts right) => !left.Equals(right);

    public bool Equals(NativeKeyParts other) =>
        _names.AsSpan().SequenceEqual(other._names) && _values.AsSpan().SequenceEqual(other._values);

    public override bool Equals(object? obj) => obj is NativeKeyParts other && Equals(other);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        foreach (var value in _values.AsSpan())
        {
            hash.Add(value, StringComparer.Ordinal);
        }

        return hash.ToHashCode();
    }

    internal static bool IsValidValue(ReadOnlySpan<char> value) => value.Length is >= 1 and <= 64 && !value.ContainsAnyExcept(Allowed);

    internal bool IsFor(IReadOnlyList<string> names) => _names is null || _names.SequenceEqual(names, StringComparer.Ordinal);
}
