using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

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

    /// <summary>Gives the data of the old and the new side when they are on two instances, read per call; null when the plane's one connection holds both.</summary>
    public Func<SetEnds>? Ends { get; init; }

    /// <summary>The breaker of the old side's instance, which an instance move asks before it sends a command there.</summary>
    public InstanceSourceBreaker? SourceBreaker { get; init; }

    /// <summary>Whether the sampled control records of both instances agree on the move with this id; false until a sample says so.</summary>
    public Func<string, bool>? ControlsAgree { get; init; }

    /// <summary>The application's set cache already keys the new side, which is right only once the group is done.</summary>
    public bool KeysOnNewSide { get; init; }
}
