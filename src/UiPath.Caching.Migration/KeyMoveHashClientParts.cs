using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <param name="NoOrigin">The cache declares <c>NoOrigin</c>, which <c>AtMostOnce</c> implies.</param>
/// <param name="InPlaceKey">The caller key to L, in logical text.</param>
/// <param name="StandardKey">K1N: the caller key to N.</param>
/// <param name="MaxHashFields">The most fields a hash may have to be promoted.</param>
/// <param name="Plain">The path of off and of an unmanaged cache.</param>
/// <param name="Mappable">False for a key whose maps do not round trip, which is never promoted.</param>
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

    /// <summary>The parts of another version of the cache: the same steps over that version's L and N.</summary>
    /// <param name="standardOf">The caller key and a version to N; null when N carries no version, so every version shares the own N.</param>
    public KeyMoveHashClientParts<T> ForVersion(string version, Func<string, string, string> versionedKey, Func<string, string, string>? standardOf, IHashPathClient<T> plain) =>
        this with
        {
            InPlaceKey = key => versionedKey(key, version),
            StandardKey = standardOf is null ? StandardKey : key => standardOf(key, version),
            Plain = plain,
        };
}
