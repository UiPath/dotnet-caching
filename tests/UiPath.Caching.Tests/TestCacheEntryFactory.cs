namespace UiPath.Caching.Tests;

internal class TestCacheEntryFactory : ICacheEntryFactory
{
    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = default) =>
        new TestCacheEntry<T> { Expiration = expiration, Value = value, Metadata = properties };
}

/// <summary>Creates an entry of its own type while <see cref="Custom"/> is set, and one of the built-in factory otherwise.</summary>
internal sealed class MixedCacheEntryFactory : ICacheEntryFactory
{
    private readonly CacheEntryFactory _inner = new();

    public bool Custom { get; set; }

    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = default) =>
        Custom ? new TestCacheEntry<T> { Expiration = expiration, Value = value, Metadata = properties } : _inner.Create(value, expiration, properties);
}

/// <summary>Hands every entry to the built-in factory; <paramref name="metadata"/>, when given, replaces the supplied properties.</summary>
internal sealed class DelegatingCacheEntryFactory(IDictionary<string, string?>? metadata = null) : ICacheEntryFactory
{
    private readonly CacheEntryFactory _inner = new();

    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = default) =>
        _inner.Create(value, expiration, metadata ?? properties);
}
