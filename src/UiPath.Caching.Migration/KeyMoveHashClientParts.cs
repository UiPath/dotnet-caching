using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed record KeyMoveHashClientParts<T>(
    string Group,
    string CacheId,
    bool NoOrigin,
    Func<string, string> InPlaceKey,
    Func<string, string> StandardKey,
    IKeyMoveHashCodec<T> InPlace,
    IKeyMoveHashCodec<T> Standard,
    int MaxHashFields,
    IHashPathClient<T> Plain,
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

    /// <summary>The source connection when L lives outside the plane's destination connection.</summary>
    public Func<KeyMoveData?>? SourceData { get; init; }

    public KeyMoveData? Destination => Plane.Data;

    public KeyMoveData? Source => SourceData is { } source ? source() : Destination;

    /// <summary>The parts a binding makes: its codecs, key maps and caps.</summary>
    public static KeyMoveHashClientParts<T> From(string group, string cacheId, KeyMoveHashBinding<T> binding, IHashPathClient<T> plain, IKeyMovePlane plane, TimeProvider clock, Func<TimeSpan> settleWithin) =>
        new(group, cacheId, binding.NoOrigin, binding.InPlaceKey, binding.StandardKey, binding.InPlace, binding.Standard, binding.MaxHashFields, plain, plane, clock, settleWithin) { Options = binding.Options };

    public KeyMoveData? SourceOrShared(KeyMoveData destination) =>
        SourceData is { } source ? source() : destination;

    /// <summary>The check the mover makes before it moves a standard key back; only for a key that is on its standard key now.</summary>
    public bool CanMoveBack(string key) => Plane.CanMoveBack(Group, CacheId, StandardKey(key));

    /// <summary>The parts of another version of the cache: the same steps over that version's L and N.</summary>
    public KeyMoveHashClientParts<T> ForVersion(string version, Func<string, string, string> versionedKey, Func<string, string, string>? standardOf, IHashPathClient<T> plain) =>
        this with
        {
            InPlaceKey = key => versionedKey(key, version),
            StandardKey = standardOf is null ? StandardKey : key => standardOf(key, version),
            Plain = plain,
        };
}
