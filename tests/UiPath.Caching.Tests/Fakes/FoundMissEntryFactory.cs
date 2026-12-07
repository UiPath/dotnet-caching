namespace UiPath.Caching.Tests.Fakes;

/// <summary>An entry factory whose miss entry, which carries the lowest expiration, says it was found. A custom entry may answer <see cref="ICacheEntry.Found"/> as it likes.</summary>
internal sealed class FoundMissEntryFactory : ICacheEntryFactory
{
    private readonly CacheEntryFactory _inner = new();

    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = null)
    {
        var entry = _inner.Create(value, expiration, properties);
        return expiration == DateTimeOffset.MinValue ? new FoundMiss<T>(entry) : entry;
    }

    private sealed class FoundMiss<T>(ICacheEntry<T> miss) : ICacheEntry<T>
    {
        public DateTimeOffset Expiration => miss.Expiration;

        public IDictionary<string, string?>? Metadata => miss.Metadata;

        public T? Value => miss.Value;

        public bool Found => true;

        object? ICacheEntry.Value => miss.Value;

        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) => miss.NewEntry(expiration, metadata);
    }
}
