namespace UiPath.Caching;

/// <summary>A miss that carries an expired copy: never found, no value, and the copy in <see cref="Kept"/>.</summary>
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
