namespace UiPath.Caching.KeyMove;

/// <summary>One registered cache of a key move group: its traits and the key map of each side, in logical names with no connector prefix.</summary>
/// <param name="InPlacePattern">Glob that covers every in-place key of the cache.</param>
/// <param name="FormatInPlace">the caller key to the in-place key.</param>
/// <param name="ParseInPlace">the in-place key to the caller key, or null when the key is not one of the cache.</param>
/// <param name="StandardPattern">Glob that covers every standard key of the cache.</param>
/// <param name="FormatStandard">Maps the caller key to the standard key.</param>
/// <param name="ParseStandard">Maps the standard key to the caller key or returns null if the cache does not own it.</param>
/// <param name="OwnsInPlace">The ownership predicate for in-place keys; null accepts a key that <paramref name="ParseInPlace"/> reads.</param>
/// <param name="OwnsStandard">The ownership predicate for standard keys; null accepts a key that <paramref name="ParseStandard"/> reads.</param>
/// <param name="MoveMinTtl">The cache's own minimum remaining life for the mover; null follows the group's, which defaults to <see cref="IGroupKeySpace.DefaultMoveMinTtl"/>.</param>
/// <param name="Kind">What the cache stores under each key.</param>
internal sealed record KeyMoveCache(
    string Name,
    string Group,
    bool NoOrigin,
    bool AtMostOnce,
    bool AcceptRefill,
    TimeSpan? MaxSourceTtl,
    string InPlacePattern,
    Func<string, string> FormatInPlace,
    Func<string, string?> ParseInPlace,
    string StandardPattern,
    Func<string, string> FormatStandard,
    Func<string, string?> ParseStandard,
    Func<string, bool>? OwnsInPlace = null,
    Func<string, bool>? OwnsStandard = null,
    TimeSpan? MoveMinTtl = null,
    KeyMoveKind Kind = KeyMoveKind.String)
{
    public StandardKeyBinding? StandardBinding { get; init; }

    public bool HasStandardParts { get; init; }

    /// <summary>The version this node writes, for a cache whose keys carry one; null otherwise.</summary>
    public string? Version { get; init; }

    /// <summary>The version the release before this one wrote, which the durable version set is seeded with once.</summary>
    public string? PreviousVersion { get; init; }

    /// <summary>The glob over the standard keys of one version, or null when the standard keys carry no version.</summary>
    public Func<string, string>? StandardPatternOf { get; init; }

    /// <summary>The glob over the keys the router writes in place for one version, under the connector prefix, or null when the router keys carry no version.</summary>
    public Func<string, string>? InPlacePatternOf { get; init; }

    /// <summary>The caller key and a version to the standard key of that version, or null when the standard keys carry no version.</summary>
    public Func<string, string, string>? FormatStandardOf { get; init; }

    public string PatternOf(MoveSide side) => side == MoveSide.Standard ? StandardPattern : InPlacePattern;

    public string? Parse(MoveSide side, string key) => side == MoveSide.Standard ? ParseStandard(key) : ParseInPlace(key);

    public string Format(MoveSide side, string caller) => side == MoveSide.Standard ? FormatStandard(caller) : FormatInPlace(caller);
}
