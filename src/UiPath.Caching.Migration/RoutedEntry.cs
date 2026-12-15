using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What the key move takes from a router registration: its group, its key map, and the versions its keys carry.</summary>
internal sealed record RoutedEntry(string Group, Func<string, string> InPlaceKey, string? Version, string? PreviousVersion = null, IStandardKeyFormat? Format = null, StandardKeyParts Parts = default)
{
    public bool SourceOwnsLayout { get; init; }

    /// <summary>The cache is registered with no source.</summary>
    public bool Sourceless { get; init; }

    public KeyMoveKind? SourceKeyKind { get; init; }

    public string? SourceLayoutValidation { get; init; }

    public Func<string, CancellationToken, ValueTask<long?>>? ReadSourcePayloadBytes { get; init; }

    public Func<string, bool>? SourceOwnership { get; init; }
}
