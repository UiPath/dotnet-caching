using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed record KeyMoveClientParts<T>(
    string Group,
    string CacheId,
    bool NoOrigin,
    Func<string, string> InPlaceKey,
    Func<string, string> StandardKey,
    IKeyMoveCodec<T> InPlace,
    IKeyMoveCodec<T> Standard,
    IPathClient<T> Plain,
    IKeyMovePlane Plane,
    TimeProvider Clock,
    Func<TimeSpan> SettleWithin)
    where T : class
{
    public KeyMoveOptions Options { get; init; } = new();

    /// <summary>One standard key can serve several versions that each have an in-place key of their own, and there is no origin to load the others from. A move back would leave the value to one of them, so the keys stay standard and the writes stay closed.</summary>
    public bool KeepsStandard => NoOrigin && Plane.CanShareStandardKeys(CacheId);

    /// <summary>False leaves the retries to the caller of <c>RunDueAsync</c>.</summary>
    public bool RunRetriesInBackground { get; init; } = true;

    public ISchedulePoint Schedule { get; init; } = NoSchedulePoint.Instance;

    public Func<string, bool>? Mappable { get; init; }

    /// <summary>Defaults to the in-place source configured by these parts.</summary>
    public IMoveSide<T>? Source { get; init; }

    public IKeyMoveSource<T>? SourceLayout { get; init; }

    public bool SourceCachesNulls { get; init; }

    public TimeSpan SourceTimeout { get; init; } = TimeSpan.FromSeconds(30);

    public Action<string, TimeSpan, AdmittedUnit>? SettleSourceAdmission { get; init; }

    /// <summary>The check the mover makes before it moves a standard key back; only for a key that is on its standard key now.</summary>
    public bool CanMoveBack(string key) => Plane.CanMoveBack(Group, CacheId, StandardKey(key));
}
