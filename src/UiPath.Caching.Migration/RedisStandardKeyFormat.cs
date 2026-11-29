using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>A Redis key format that writes named parts between the application separator and the keyspace.</summary>
/// <remarks>With parts, a ~ marker precedes the ~-terminated values. A hash tag that encloses the entire caller key is treated as shard wrapping on parse.</remarks>
public sealed class RedisStandardKeyFormat : IStandardKeyFormat
{
    private const char Delimiter = '~';
    private readonly RedisKeyFormat _format;
    private readonly string _head;
    private readonly string _tail;
    private readonly string[] _names;

    /// <summary>Uses the Redis format's case normalization, separator and shard key rules for an application and keyspace.</summary>
    public RedisStandardKeyFormat(RedisKeyFormat format, string app, string keyspace, params string[] parts)
    {
        _format = format;
        ValidateName(keyspace, format.Separator, nameof(keyspace));
        foreach (var name in parts)
        {
            ValidateName(name, format.Separator, nameof(parts));
        }

        if (parts.Distinct(StringComparer.Ordinal).Count() != parts.Length)
        {
            throw new ArgumentException("Part names must be unique.", nameof(parts));
        }

        var names = (string[])parts.Clone();
        _names = names;
        Parts = Array.AsReadOnly(names);
        UnversionedPrefix = format.Prefix(app, keyspace).ToString();
        var boundary = app.Length + 1;
        _head = Parts.Count == 0 ? UnversionedPrefix : UnversionedPrefix[..boundary] + Delimiter;
        _tail = Parts.Count == 0 ? string.Empty : UnversionedPrefix[boundary..];
        Identity = (_head, _tail, format.ShardKey, string.Join(Delimiter, names));
    }

    public IReadOnlyList<string> Parts { get; }

    internal string UnversionedPrefix { get; }

    internal (string Head, string Tail, bool ShardKey, string PartNames) Identity { get; }

    public string Format(string key, StandardKeyParts parts)
    {
        ValidateParts(parts);
        var wrap = NeedsTag(key);
        var length = _head.Length + _tail.Length + key.Length + Parts.Count + (wrap ? 2 : 0);
        for (var i = 0; i < Parts.Count; i++)
        {
            length += parts[i]?.Length ?? 0;
        }

        return string.Create(
            length,
            (Format: this, Key: key, Parts: parts, Wrap: wrap),
            static (buffer, state) => state.Format.Write(buffer, state.Key, state.Parts, state.Wrap));
    }

    public bool TryParse(string standardKey, out string key, out StandardKeyParts parts)
    {
        key = string.Empty;
        parts = StandardKeyParts.None;
        if (!standardKey.StartsWith(_head, StringComparison.Ordinal))
        {
            return false;
        }

        var rest = standardKey.AsSpan(_head.Length);
        var values = Parts.Count == 0 ? Array.Empty<string?>() : new string?[Parts.Count];
        if (!ReadParts(ref rest, values) || !rest.StartsWith(_tail, StringComparison.Ordinal))
        {
            return false;
        }

        var name = rest[_tail.Length..].ToString();
        if (_format.ShardKey && !RedisHashTag.HasValidTag(name))
        {
            return false;
        }

        key = _format.ShardKey && name[0] == '{' && name[^1] == '}' && name.AsSpan(1, name.Length - 2).IndexOfAny('{', '}') < 0
            ? name[1..^1]
            : name;
        parts = values.Length == 0 ? StandardKeyParts.None : StandardKeyParts.Wrap(_names, values);
        return true;
    }

    public string Pattern(StandardKeyParts parts)
    {
        if (parts != StandardKeyParts.None)
        {
            ValidateParts(parts);
        }

        return MasterScanner.EscapeGlob(_head)
            + string.Concat(Enumerable.Range(0, Parts.Count).Select(i => (parts[i] ?? "*") + Delimiter))
            + MasterScanner.EscapeGlob(_tail) + "*";
    }

    /// <inheritdoc/>
    public bool IsInKeyspace(string standardKey)
    {
        if (!standardKey.StartsWith(_head, StringComparison.Ordinal))
        {
            return false;
        }

        var rest = standardKey.AsSpan(_head.Length);
        for (var i = 0; i < Parts.Count; i++)
        {
            var end = rest.IndexOf(Delimiter);
            if (end < 0)
            {
                return false;
            }

            rest = rest[(end + 1)..];
        }

        return rest.StartsWith(_tail, StringComparison.Ordinal);
    }

    private static void ValidateName(string name, char separator, string paramName)
    {
        if (string.IsNullOrWhiteSpace(name) || name.Contains(separator, StringComparison.OrdinalIgnoreCase) || name.Contains(Delimiter))
        {
            throw new ArgumentException("A keyspace or part name must be nonblank and cannot contain the key separator or '~'.", paramName);
        }
    }

    private static bool ReadParts(ref ReadOnlySpan<char> rest, string?[] values)
    {
        for (var i = 0; i < values.Length; i++)
        {
            var end = rest.IndexOf(Delimiter);
            if (end < 0 || (end != 0 && !StandardKeyParts.IsValidValue(rest[..end])))
            {
                return false;
            }

            values[i] = end == 0 ? null : rest[..end].ToString();
            rest = rest[(end + 1)..];
        }

        return true;
    }

    private void ValidateParts(StandardKeyParts parts)
    {
        if (!parts.IsFor(Parts))
        {
            throw new ArgumentException("The parts must follow the format's declared names and order.", nameof(parts));
        }
    }

    private bool NeedsTag(string key)
    {
        if (!_format.ShardKey || RedisHashTag.HasValidTag(key))
        {
            return false;
        }

        if (key.Length == 0 || !RedisHashTag.ContainsNoBraces(key))
        {
            _ = RedisHashTag.EnsureTag(key, nameof(RedisStandardKeyFormat));
        }

        return true;
    }

    private void Write(Span<char> buffer, string key, StandardKeyParts parts, bool wrap)
    {
        _head.AsSpan().CopyTo(buffer);
        buffer = buffer[_head.Length..];
        for (var i = 0; i < Parts.Count; i++)
        {
            var value = parts[i].AsSpan();
            value.CopyTo(buffer);
            buffer[value.Length] = Delimiter;
            buffer = buffer[(value.Length + 1)..];
        }

        _tail.AsSpan().CopyTo(buffer);
        buffer = buffer[_tail.Length..];
        if (wrap)
        {
            buffer[0] = '{';
            buffer[^1] = '}';
            buffer = buffer[1..^1];
        }

        key.AsSpan().CopyTo(buffer);
    }
}
