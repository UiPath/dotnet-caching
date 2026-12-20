namespace UiPath.Caching.Migration.KeyMove;

/// <summary>
/// The move's checks on cache key names, asked of the composer that the key strategy's layout gives. A caller that knows no layout passes none, and the
/// checks then read the affix as a leading prefix, as the move did before the placement was reported.
/// </summary>
internal static class KeyOwnership
{
    /// <summary>Whether the key carries the affix in its place, behind <paramref name="head"/>.</summary>
    public static bool OwnsKey(this KeyComposer? composer, string key, string affix, string head = "") =>
        composer is null ? key.StartsWith(head + affix, StringComparison.Ordinal) : composer.Owns(key, affix, head);

    /// <summary>Whether a glob can match no key outside the affix.</summary>
    public static bool GlobStaysInside(this KeyComposer? composer, string pattern, string affix, string head = "") =>
        composer is null ? pattern.StartsWith(KeyComposer.EscapeGlob(head + affix), StringComparison.Ordinal) : composer.GlobStaysIn(pattern, affix, head);

    /// <summary>The glob over every key of the affix.</summary>
    public static string GlobOf(this KeyComposer? composer, string affix, string head = "") =>
        composer is null ? KeyComposer.EscapeGlob(head + affix) + "*" : composer.Glob(affix, head);

    /// <summary>The text the library's data keys carry: the layout's affix for a suffix layout, where the library prefix names only the move's own records, and the library prefix otherwise.</summary>
    public static string DataAffix(this KeyComposer? composer, string libraryPrefix) =>
        composer is { Placement: KeyPlacement.Suffix, LayoutAffix.Length: > 0 } ? composer.LayoutAffix : libraryPrefix;

    /// <summary>The composer of the layout a key strategy reports.</summary>
    /// <exception cref="InvalidOperationException">The layout is opaque: the move cannot tell which keys belong to the library, so it refuses.</exception>
    public static KeyComposer ComposerOf(IKeyLayoutSource strategy)
    {
        ArgumentNullException.ThrowIfNull(strategy);
        return strategy.Layout is { IsOpaque: false } layout
            ? KeyComposer.From(layout)
            : throw new InvalidOperationException($"The key strategy {strategy.GetType().Name} reports an opaque key layout, so the key move cannot tell which keys belong to the library. Make it report its separator, placement and cache part through IKeyLayoutSource.Layout.");
    }
}
