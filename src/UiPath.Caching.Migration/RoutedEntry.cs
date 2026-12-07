using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What the key move takes from a router registration: its group, its key map, and the versions its keys carry.</summary>
/// <param name="Version">The version this process writes; null for an unversioned cache.</param>
/// <param name="PreviousVersion">The version of the release before; null when none is declared.</param>
/// <param name="Format">The router's standard key format of a versioned cache; null for an unversioned one.</param>
/// <param name="Parts">The router's part values, leaving the version to <paramref name="Version"/>.</param>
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
