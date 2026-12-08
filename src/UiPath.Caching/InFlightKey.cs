namespace UiPath.Caching;

/// <summary>A composed key, the type read under it and the local lifetimes a hit is kept for, the parts of a policy a shared read uses: reads that differ in any of them are not shared.</summary>
/// <remarks>Each lifetime is held as its ticks, half the size of a nullable one, since every run and its place in the table hold a copy of the key.</remarks>
internal readonly record struct InFlightKey
{
    // The ticks of a lifetime that is not set. The lowest lifetime there is has the same ticks, so it is held as one tick more and never reads as not set.
    private const long NotSet = long.MinValue;

#pragma warning disable S4487 // Both fields are read by the equality the record generates, which is what tells two keys apart.
    private readonly long _localExpiration;
    private readonly long _localExpirationDisconnected;
#pragma warning restore S4487

    public InFlightKey(string name, Type type, TimeSpan? localExpiration, TimeSpan? localExpirationDisconnected)
    {
        Name = name;
        Type = type;
        _localExpiration = Ticks(localExpiration);
        _localExpirationDisconnected = Ticks(localExpirationDisconnected);
    }

    public string Name { get; }

    public Type Type { get; }

    private static long Ticks(TimeSpan? lifetime) => lifetime is { } set ? Math.Max(set.Ticks, NotSet + 1) : NotSet;
}
