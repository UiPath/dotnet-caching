namespace UiPath.Caching;

internal sealed class StaleReadEntry<T>(ICacheEntry kept, DateTimeOffset expiration) : ICacheEntry<T?>
{
    public DateTimeOffset Expiration => expiration;

    public IDictionary<string, string?>? Metadata => kept.Metadata;

    public T? Value => (T?)kept.Value;

    public bool Found => true;

    public bool IsStale => true;

    object? ICacheEntry.Value => kept.Value;

    public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) =>
        kept.NewEntry(expiration, metadata);
}
