namespace UiPath.Caching.Redis;

/// <summary>A miss that carries why it is one in its type; to every other reader it is the miss it wraps.</summary>
internal abstract class MarkedMiss<T>(ICacheEntry<T> miss) : ICacheEntry<T>
{
    public DateTimeOffset Expiration => miss.Expiration;

    public IDictionary<string, string?>? Metadata => miss.Metadata;

    public T? Value => miss.Value;

    object? ICacheEntry.Value => miss.Value;

    public bool Found => miss.Found;

    public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) => miss.NewEntry(expiration, metadata);
}
