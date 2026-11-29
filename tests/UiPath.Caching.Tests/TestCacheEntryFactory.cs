namespace UiPath.Caching.Tests;

internal class TestCacheEntryFactory : ICacheEntryFactory
{
    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = default) =>
        new TestCacheEntry<T> { Expiration = expiration, Value = value, Metadata = properties };
}

/// <summary>Hands every entry to the built-in factory; <paramref name="metadata"/>, when given, replaces the supplied properties.</summary>
internal sealed class DelegatingCacheEntryFactory(IDictionary<string, string?>? metadata = null) : ICacheEntryFactory
{
    private readonly CacheEntryFactory _inner = new();

    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = default) =>
        _inner.Create(value, expiration, metadata ?? properties);
}
