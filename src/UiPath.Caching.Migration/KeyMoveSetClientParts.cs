using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <param name="InPlaceKey">The caller key to the old side's Redis key.</param>
/// <param name="StandardKey">The caller key to the new side's Redis key.</param>
/// <param name="Plain">The path of off and of a cache the state does not manage.</param>
/// <param name="Runtime">The serializer, pipelines, telemetry and expiration of <paramref name="Plain"/>.</param>
internal sealed record KeyMoveSetClientParts(
    string Group,
    string CacheId,
    Func<string, string> InPlaceKey,
    Func<string, string> StandardKey,
    ISetCache Plain,
    IKeyMovePlane Plane,
    TimeProvider Clock,
    SetCacheRuntime Runtime)
{
    public KeyMoveOptions Options { get; init; } = new();

    /// <summary>The application's set cache already keys the new side, which is right only once the group is done.</summary>
    public bool KeysOnNewSide { get; init; }
}
