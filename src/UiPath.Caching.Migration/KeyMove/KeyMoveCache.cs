namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One registered cache of a key move group: its traits and the key map of each side, in logical names with no connector prefix.</summary>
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
    private static readonly string[] Probes = ["k", "a:b"];

    /// <summary>The cache already writes the keys of the new side in place, as a set cache does once its application moved to them after the move.</summary>
    public bool KeysOnNewSide => Probes.All(probe => FormatInPlace(probe) == FormatStandard(probe));

    public KeyMoveKind? InPlaceKind { get; init; }

    public string? SourceLayoutValidation { get; init; }

    public Func<string, CancellationToken, ValueTask<long?>>? ReadSourcePayloadBytes { get; init; }

    public StandardKeyBinding? StandardBinding { get; init; }

    /// <summary>The keys of a library cache definition, which the cache owns as the application's factory names them; null for a cache registered with a key map.</summary>
    public LibraryKeyspace? Library { get; init; }

    /// <summary>The standard scan globs of a cache that is scanned in several parts, one for each beginning of its keys; null for a cache with the one <see cref="StandardPattern"/>.</summary>
    public IReadOnlyList<string>? StandardPatterns { get; init; }

    public bool HasStandardParts { get; init; }

    /// <summary>The cache's writes are followed by a replica wait during an instance move.</summary>
    public bool Durable { get; init; }

    /// <summary>The most fields a hash of this cache may have to be copied by an instance move; null takes the default.</summary>
    public int? MaxHashFields { get; init; }

    /// <summary>The cache's entries must not outlive their expiry, which an instance move cannot promise.</summary>
    public bool HardExpiry { get; init; }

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

    /// <summary>Installs the standard-key anchors learned by the version poll.</summary>
    public Action<IReadOnlyDictionary<string, string>>? UpdateStandardAnchors { get; init; }

    /// <summary>The other members of the compatible set, with the anchor candidate first.</summary>
    public IReadOnlyList<string>? CompatibleWith { get; init; }

    /// <summary>Installs the own cache's confirmed standard-key layout.</summary>
    public Action<string>? SetOwnStandardAnchor { get; init; }

    /// <summary>The standard key pattern for a literal anchor, independent of the version map.</summary>
    public Func<string, string>? StandardPatternAtAnchor { get; init; }

    /// <summary>The registered standard-key name of a legacy version seeded by this release.</summary>
    public Func<string, string>? RegisteredStandardAnchorOf { get; init; }

    /// <summary>The caller key and a version to the key the router writes in place for that version, or null when the router keys carry no version.</summary>
    public Func<string, string, string>? InPlaceKeyOf { get; init; }

    /// <summary>The version of a key the router wrote in place, or null for a key that is not one of the cache's router keys.</summary>
    public Func<string, string?>? InPlaceVersionOf { get; init; }

    public KeyMoveKind KindOf(MoveSide side) => side == MoveSide.InPlace ? InPlaceKind ?? Kind : Kind;

    public string PatternOf(MoveSide side) => side == MoveSide.Standard ? StandardPattern : InPlacePattern;

    /// <summary>Every scan glob of the cache's keys on <paramref name="side"/>.</summary>
    public IReadOnlyList<string> PatternsOf(MoveSide side) => side == MoveSide.Standard && StandardPatterns is { } parts ? parts : [PatternOf(side)];

    public string? Parse(MoveSide side, string key) => side == MoveSide.Standard ? ParseStandard(key) : ParseInPlace(key);

    public string Format(MoveSide side, string caller) => side == MoveSide.Standard ? FormatStandard(caller) : FormatInPlace(caller);

    /// <summary>The key of <paramref name="caller"/> on <paramref name="side"/> in <paramref name="version"/>; null stands for the own version.</summary>
    public string Format(MoveSide side, string caller, string? version)
    {
        if (version is null)
        {
            return Format(side, caller);
        }

        var of = side == MoveSide.Standard ? FormatStandardOf : InPlaceKeyOf;
        return of is null ? throw new InvalidOperationException($"The keys of '{Name}' carry no version.") : of(caller, version);
    }
}
