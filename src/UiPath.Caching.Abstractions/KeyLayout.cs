namespace UiPath.Caching;

/// <summary>
/// How a key strategy lays a name out: the separator that joins the cache part and the name, where the cache part sits, the cache part itself, and whether a
/// name without a hash tag is wrapped in one. A strategy whose names cannot be described this way reports <see cref="Opaque"/>.
/// </summary>
/// <remarks>The library reads the layout to tell which keys belong to a cache, so a key move can refuse a strategy it cannot reason about instead of guessing.</remarks>
public sealed class KeyLayout
{
    private string? _affix;

    /// <summary>Describes the names a strategy builds as the cache part joined to the name by the separator.</summary>
    /// <param name="separator">The character between the cache part and the name, as it is written in the key.</param>
    /// <param name="placement">Whether the cache part leads or trails the name.</param>
    /// <param name="cachePart">The cache part as it is written in the key, without a separator; empty when the strategy adds none.</param>
    /// <param name="shardKey">True when the strategy wraps a name that has no hash tag in one.</param>
    public KeyLayout(char separator, KeyPlacement placement, string cachePart, bool shardKey = false)
    {
        ArgumentNullException.ThrowIfNull(cachePart);
        Separator = separator;
        Placement = placement;
        CachePart = cachePart;
        ShardKey = shardKey;
    }

    private KeyLayout()
    {
        IsOpaque = true;
        CachePart = string.Empty;
        _affix = string.Empty;
    }

    /// <summary>The layout of a strategy that adds no cache part: the name is the key, or the strategy joins segments of the name itself.</summary>
    public static KeyLayout Verbatim { get; } = new(CacheOptions.KeySeparator, KeyPlacement.Prefix, string.Empty);

    /// <summary>The layout of a strategy whose names cannot be described by a separator, a placement and a cache part. A key move refuses it.</summary>
    public static KeyLayout Opaque { get; } = new();

    public bool IsOpaque { get; }

    public char Separator { get; }

    public KeyPlacement Placement { get; }

    public string CachePart { get; }

    public bool ShardKey { get; }

    /// <summary>The literal text the cache part adds to a name: the cache part and a separator ahead of the name, or a separator and the cache part behind it. Empty when there is none.</summary>
    /// <remarks>Joined on the first read and kept, so a layout that is never asked for its affix allocates none.</remarks>
    public string Affix => _affix ??= CachePart.Length == 0 ? string.Empty : JoinAffix();

    private string JoinAffix() => Placement == KeyPlacement.Prefix ? CachePart + Separator : Separator + CachePart;
}