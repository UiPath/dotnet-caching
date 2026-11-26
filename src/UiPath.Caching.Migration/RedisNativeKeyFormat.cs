using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>A Redis key format that writes named parts between the application separator and the keyspace.</summary>
/// <remarks>With parts, a marker (~, or ! when the keyspace starts with ~) precedes the ~-terminated values. With shard keys the canonical caller key includes its hash tag.</remarks>
public sealed class RedisNativeKeyFormat : INativeKeyFormat
{
    private const char Delimiter = '~';
    private readonly RedisKeyFormat _format;
    private readonly string _head;
    private readonly string _tail;

    /// <summary>Uses the Redis format's case normalization, separator and shard key rules for an application and keyspace.</summary>
    public RedisNativeKeyFormat(RedisKeyFormat format, string app, string keyspace, params string[] parts)
    {
        _format = format;
        Parts = Array.AsReadOnly((string[])parts.Clone());
        var prefix = format.Prefix(app, keyspace).ToString();
        var boundary = app.Length + 1;
        var marker = prefix[boundary] == Delimiter ? '!' : Delimiter;
        _head = Parts.Count == 0 ? prefix : prefix[..boundary] + marker;
        _tail = Parts.Count == 0 ? string.Empty : prefix[boundary..];
    }

    public IReadOnlyList<string> Parts { get; }

    public string Format(string key, NativeKeyParts parts)
    {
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

    public bool TryParse(string nativeKey, out string key, out NativeKeyParts parts)
    {
        key = string.Empty;
        parts = NativeKeyParts.None;
        if (!nativeKey.StartsWith(_head, StringComparison.Ordinal))
        {
            return false;
        }

        var rest = nativeKey.AsSpan(_head.Length);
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

        key = name;
        parts = values.Length == 0 ? NativeKeyParts.None : new NativeKeyParts(Parts, values);
        return true;
    }

    public string Pattern(NativeKeyParts parts) => MasterScanner.EscapeGlob(_head)
        + string.Concat(Enumerable.Range(0, Parts.Count).Select(i => (parts[i] ?? "*") + Delimiter))
        + MasterScanner.EscapeGlob(_tail) + "*";

    private static bool ReadParts(ref ReadOnlySpan<char> rest, string?[] values)
    {
        for (var i = 0; i < values.Length; i++)
        {
            var end = rest.IndexOf(Delimiter);
            if (end < 0 || (end != 0 && !NativeKeyParts.IsValidValue(rest[..end])))
            {
                return false;
            }

            values[i] = end == 0 ? null : rest[..end].ToString();
            rest = rest[(end + 1)..];
        }

        return true;
    }

    private bool NeedsTag(string key)
    {
        if (!_format.ShardKey || RedisHashTag.HasValidTag(key))
        {
            return false;
        }

        if (key.Length == 0 || !RedisHashTag.ContainsNoBraces(key))
        {
            _ = RedisHashTag.EnsureTag(key, nameof(RedisNativeKeyFormat));
        }

        return true;
    }

    private void Write(Span<char> buffer, string key, NativeKeyParts parts, bool wrap)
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
