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
}
