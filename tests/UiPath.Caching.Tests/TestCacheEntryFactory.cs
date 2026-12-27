namespace UiPath.Caching.Tests;

internal class TestCacheEntryFactory : ICacheEntryFactory
{
    public ICacheEntry<T> Create<T>(T Value, DateTimeOffset expiration, IDictionary<string, string?>? properties = default) =>
        new TestCacheEntry<T> { Expiration = expiration, Value = Value, Metadata = properties };
}

/// <summary>Creates entries that run <see cref="Rebuilding"/> once, as the next of them is made again under a new expiry: before the entry made is stored.</summary>
internal sealed class HookedCacheEntryFactory : ICacheEntryFactory
{
    private readonly CacheEntryFactory _inner = new();

    public Action? Rebuilding { get; set; }

    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = default) =>
        new Entry<T>(this, _inner.Create(value, expiration, properties));

    private sealed class Entry<T>(HookedCacheEntryFactory factory, ICacheEntry<T> inner) : ICacheEntry<T>
    {
        public T? Value => inner.Value;

        public DateTimeOffset Expiration => inner.Expiration;

        public IDictionary<string, string?>? Metadata => inner.Metadata;

        object? ICacheEntry.Value => Value;

        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null)
        {
            if (factory.Rebuilding is { } rebuilding)
            {
                factory.Rebuilding = null;
                rebuilding();
            }

            return inner.NewEntry(expiration, metadata);
        }
    }
}
