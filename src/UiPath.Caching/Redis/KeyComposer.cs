namespace UiPath.Caching.Redis;

/// <summary>
/// The one place that knows how a cache key name is put together and taken apart: the separator, whether the cache part leads or trails the name,
/// the segment join, the parse, the hash tag of a sharded name, the casing and the glob that matches a cache's keys.
/// </summary>
/// <remarks>
/// The composer holds no layout of its own: it is built from the layout a key strategy reports (<see cref="KeyLayout"/>, through <see cref="From"/>), and joins with exactly the separator it is given. The cache part is lowercased and the name kept verbatim, as the key strategies have always done. An <em>affix</em> is the literal text the cache part
/// adds to a name: <c>app:keyspace:</c> ahead of it for <see cref="KeyPlacement.Prefix"/>, <c>:app:keyspace</c> behind it for <see cref="KeyPlacement.Suffix"/>.
/// The checks that reason about ownership and overlap take the affix, so they hold for either placement.
/// </remarks>
internal sealed class KeyComposer(char separator, KeyPlacement placement, bool shardKey)
{
    private const string GlobSpecials = "\\*?[]";

    /// <summary>The separator exactly as it is written in the keys. A strategy that lowercases its separator passes the lowercase form.</summary>
    public char Separator => separator;

    public KeyPlacement Placement => placement;

    /// <summary>Wraps a name that carries no hash tag in one, so every key of the name sits in one cluster slot.</summary>
    public bool ShardKey => shardKey;

    /// <summary>The affix the layout this composer was built from adds to a name, as <see cref="KeyLayout.Affix"/> gives it; empty for a composer not built from a layout.</summary>
    public string LayoutAffix { get; init; } = string.Empty;

    /// <summary>A composer for a separator a key strategy accepts: not whitespace, and not a surrogate once lowercased. Keys are joined with the lowercase separator.</summary>
    /// <exception cref="ArgumentException">The separator is whitespace or a surrogate.</exception>
    public static KeyComposer Checked(char separator, KeyPlacement placement, bool shardKey)
    {
        var lowered = char.ToLowerInvariant(Guard.NotWhiteSpace(separator, nameof(separator)));
        if (char.IsSurrogate(lowered))
        {
            // Encoded apart from the name, a high surrogate could no longer pair with a name that starts with its low half.
            throw new ArgumentException("Value cannot be a surrogate.", nameof(separator));
        }

        return new KeyComposer(lowered, placement, shardKey);
    }

    /// <summary>The composer of a layout a strategy reports.</summary>
    /// <exception cref="InvalidOperationException">The layout is <see cref="KeyLayout.Opaque"/>.</exception>
    public static KeyComposer From(KeyLayout layout) =>
        layout.IsOpaque
            ? throw new InvalidOperationException("An opaque key layout has no composer.")
            : new KeyComposer(layout.Separator, layout.Placement, layout.ShardKey) { LayoutAffix = layout.Affix };

    /// <summary>Escapes the characters a SCAN pattern reads as syntax, so the text matches only itself.</summary>
    public static string EscapeGlob(string text)
    {
        if (text.AsSpan().IndexOfAny(GlobSpecials) < 0)
        {
            return text;
        }

        var escaped = new System.Text.StringBuilder(text.Length + 4);
        foreach (var c in text)
        {
            if (c is '\\' or '*' or '?' or '[' or ']')
            {
                escaped.Append('\\');
            }

            escaped.Append(c);
        }

        return escaped.ToString();
    }

    /// <summary>The segments joined with a separator as given and the case they have: the form of a name the library gives itself. It reads no layout, so it takes the separator from the options.</summary>
    public static string Join(char separator, params string[] segments) => string.Join(separator, segments);

    /// <summary>The segments joined with <see cref="Separator"/> and the case they have.</summary>
    public string Compose(params string[] segments) => Join(Separator, segments);

    /// <summary>The cache part of a key: the segments joined and lowercased.</summary>
    public string CachePart(params string[] segments) => string.Join(Separator, segments).ToLowerInvariant();

    /// <summary>The literal text a cache part adds to a name: the cache part and a separator for <see cref="KeyPlacement.Prefix"/>, a separator and the cache part for <see cref="KeyPlacement.Suffix"/>.</summary>
    public string Affix(string cachePart)
    {
        if (cachePart.Length == 0)
        {
            return string.Empty;
        }

        return Placement == KeyPlacement.Prefix ? cachePart + Separator : Separator + cachePart;
    }

    /// <summary>The key of a name under a cache part. A sharded composer wraps the name in a hash tag first, unless it already has one.</summary>
    /// <exception cref="ArgumentException">The composer is sharded and the name has braces that form no tag.</exception>
    public string Key(string cachePart, string name, string tagPurpose = nameof(KeyComposer))
    {
        var tagged = ShardKey ? RedisHashTag.EnsureTag(name, tagPurpose) : name;
        return Placement == KeyPlacement.Prefix ? Affix(cachePart) + tagged : tagged + Affix(cachePart);
    }

    /// <summary>True only for a key of the cache part: the affix in its place (none for an empty cache part), and for a sharded composer a name with a valid hash tag.</summary>
    public bool TryParse(string key, string cachePart, [NotNullWhen(true)] out string? name)
    {
        name = null;
        var affix = Affix(cachePart);
        if (!Owns(key, affix))
        {
            return false;
        }

        var rest = Placement == KeyPlacement.Prefix ? key[affix.Length..] : key[..^affix.Length];
        if (ShardKey && !RedisHashTag.HasValidTag(rest))
        {
            return false;
        }

        name = rest;
        return true;
    }

    /// <summary>Whether a key carries the affix in its place, behind <paramref name="head"/> (a connection prefix the affix sits inside).</summary>
    public bool Owns(string key, string affix, string head = "") =>
        key.StartsWith(head, StringComparison.Ordinal)
        && (Placement == KeyPlacement.Prefix
            ? key.AsSpan(head.Length).StartsWith(affix, StringComparison.Ordinal)
            : key.Length >= head.Length + affix.Length && key.EndsWith(affix, StringComparison.Ordinal));

    /// <summary>The literal text every key of the affix starts with: the head (and affix) for <see cref="KeyPlacement.Prefix"/>, just the head for <see cref="KeyPlacement.Suffix"/>.</summary>
    public string LiteralHead(string affix, string head = "") => Placement == KeyPlacement.Prefix ? head + affix : head;

    /// <summary>The literal text every key of the affix ends with: the affix for <see cref="KeyPlacement.Suffix"/>, nothing for <see cref="KeyPlacement.Prefix"/>.</summary>
    public string LiteralTail(string affix) => Placement == KeyPlacement.Suffix ? affix : string.Empty;

    /// <summary>A SCAN pattern for the names of the affix, behind <paramref name="head"/>: the literals escaped, <paramref name="name"/> read as a pattern.</summary>
    public string Glob(string affix, string head = "", string name = "*") =>
        EscapeGlob(LiteralHead(affix, head)) + name + EscapeGlob(LiteralTail(affix));

    /// <summary>Whether a glob stays inside the affix: it starts with the escaped literal head and ends with the escaped literal tail, so it can match no key outside.</summary>
    public bool GlobStaysIn(string pattern, string affix, string head = "")
    {
        var headText = LiteralHead(affix, head);
        var tailText = LiteralTail(affix);
        if (!pattern.StartsWith(EscapeGlob(headText), StringComparison.Ordinal))
        {
            return false;
        }

        if (tailText.Length == 0)
        {
            return true;
        }

        // The tail is compared token by token, as Redis reads the pattern: a bare '*' or '?', a set, or a set left open that swallows the tail is no literal.
        if (!TryTokenize(pattern, out var tokens) || tokens.Count < headText.Length + tailText.Length)
        {
            return false;
        }

        for (var i = 0; i < tailText.Length; i++)
        {
            var (c, literal) = tokens[tokens.Count - tailText.Length + i];
            if (!literal || c != tailText[i])
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Reads a glob as Redis stringmatchlen does. A backslash makes the next character a literal (a lone trailing one is a literal itself), '*' and '?' match, and '[' opens a set. False when a set is left open, as it then runs to the end of the pattern, or holds a character outside ASCII, which Redis would read as several bytes.</summary>
    private static bool TryTokenize(string pattern, out List<(char Char, bool Literal)> tokens)
    {
        tokens = [];
        var i = 0;
        while (i < pattern.Length)
        {
            var c = pattern[i];
            if (c == '\\' && i + 1 < pattern.Length)
            {
                tokens.Add((pattern[i + 1], true));
                i += 2;
            }
            else if (c is '*' or '?')
            {
                tokens.Add((c, false));
                i++;
            }
            else if (c == '[')
            {
                var end = SkipSet(pattern, i + 1);
                if (end < 0)
                {
                    return false;
                }

                tokens.Add((c, false));
                i = end;
            }
            else
            {
                tokens.Add((c, true));
                i++;
            }
        }

        return true;
    }

    /// <summary>The index after the set whose body starts at <paramref name="start"/>, or -1 when it is never closed. Follows Redis: an optional '^', then per step an escaped character (two characters), a ']' that closes, a range (three characters, any ends, so ']' or '\' can end one), or a single character.</summary>
    private static int SkipSet(string pattern, int start)
    {
        var j = start;
        if (j < pattern.Length && pattern[j] == '^')
        {
            j++;
        }

        while (j < pattern.Length)
        {
            var left = pattern.Length - j;
            if (pattern[j] == '\\' && left >= 2)
            {
                j += 2;
            }
            else if (pattern[j] == ']')
            {
                // Redis reads the set byte by byte, so a character outside ASCII would shift the ranges and the end this reads by character: such a set is refused.
                return pattern.AsSpan(start, j - start).IndexOfAnyExceptInRange('\0', '\u007f') < 0 ? j + 1 : -1;
            }
            else if (left >= 3 && pattern[j + 1] == '-')
            {
                j += 3;
            }
            else
            {
                j++;
            }
        }

        return -1;
    }
}