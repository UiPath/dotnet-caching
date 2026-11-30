namespace UiPath.Caching;

/// <summary>A miss that carries an expired copy: never found, no value, and the copy in <see cref="Kept"/>.</summary>
/// <param name="kept">The copy, built with its logical expiration and validators.</param>
/// <param name="miss">The plain miss this entry stands for.</param>
/// <param name="observed">The monotonic bounds of the confirm read.</param>
internal sealed class StaleMiss<T>(ICacheEntry<T?> kept, ICacheEntry<T?> miss, DateTimeOffset logicalExpiration, DateTimeOffset until, ObservedBounds observed) : ICacheEntry<T?>, IStaleMiss
{
    public T? Value => default;

    public DateTimeOffset Expiration => DateTimeOffset.MinValue;

    public IDictionary<string, string?>? Metadata => miss.Metadata;

    public bool Found => false;

    public ICacheEntry Kept => kept;

    public ICacheEntry Miss => miss;

    public DateTimeOffset LogicalExpiration => logicalExpiration;

    public DateTimeOffset Until => until;

    public ObservedBounds Observed => observed;

    object? ICacheEntry.Value => null;

    public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) => miss.NewEntry(expiration, metadata);
}
