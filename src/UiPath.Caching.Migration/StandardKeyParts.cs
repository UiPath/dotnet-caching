using System.Buffers;

namespace UiPath.Caching.Migration;

/// <summary>An immutable set of standard key part values in the order declared by a format.</summary>
public readonly struct StandardKeyParts : IEquatable<StandardKeyParts>
{
    private static readonly SearchValues<char> Allowed = SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-");
    private readonly string[]? _names;
    private readonly string?[]? _values;

    /// <summary>Copies the part names and their values, using null for an unset part.</summary>
    public StandardKeyParts(IReadOnlyList<string> names, params string?[] values)
    {
        if (names.Count != values.Length || values.Any(value => value is not null && !IsValidValue(value)))
        {
            throw new ArgumentException("Provide one value per part, each null or 1–64 characters from [A-Za-z0-9._-].", nameof(values));
        }

        if (names.Any(string.IsNullOrWhiteSpace) || names.Distinct(StringComparer.Ordinal).Count() != names.Count)
        {
            throw new ArgumentException("Part names must be nonblank and unique.", nameof(names));
        }

        _names = names.Count == 0 ? null : [.. names];
        _values = _names is null ? null : [.. values];
    }

    private StandardKeyParts(string[] names, string?[] values)
    {
        _names = names;
        _values = values;
    }

    /// <summary>Represents a format with no parts or a scan across all parts.</summary>
    public static StandardKeyParts None => default;

    /// <summary>The value at the declared position.</summary>
    public string? this[int index] => _values?[index];

    /// <summary>The value of a declared part, or null when it is unset.</summary>
    public string? this[string name] =>
        TryGet(name, out var value) ? value : throw new KeyNotFoundException($"No standard key part named '{name}' is declared.");

    public static bool operator ==(StandardKeyParts left, StandardKeyParts right) => left.Equals(right);

    public static bool operator !=(StandardKeyParts left, StandardKeyParts right) => !left.Equals(right);

    /// <summary>Reads a declared part, returning false for an unknown name.</summary>
    public bool TryGet(string name, out string? value)
    {
        var index = _names is null ? -1 : Array.IndexOf(_names, name);
        value = index < 0 ? null : this[index];
        return index >= 0;
    }

    public bool Equals(StandardKeyParts other) =>
        _names.AsSpan().SequenceEqual(other._names) && _values.AsSpan().SequenceEqual(other._values);

    public override bool Equals(object? obj) => obj is StandardKeyParts other && Equals(other);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        foreach (var value in _values.AsSpan())
        {
            hash.Add(value, StringComparer.Ordinal);
        }

        return hash.ToHashCode();
    }

    internal static StandardKeyParts Wrap(string[] names, string?[] values) => new(names, values);

    internal static bool IsValidValue(ReadOnlySpan<char> value) => value.Length is >= 1 and <= 64 && !value.ContainsAnyExcept(Allowed);

    internal bool IsFor(IReadOnlyList<string> names)
    {
        if ((_names?.Length ?? 0) != names.Count)
        {
            return false;
        }

        for (var i = 0; i < names.Count; i++)
        {
            if (_names![i] != names[i])
            {
                return false;
            }
        }

        return true;
    }
}
