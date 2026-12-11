namespace UiPath.Caching;

/// <summary>Provides the queue-package caches for one backing (InMemory, Redis or InMemoryRedis), with one create method per collection kind; the <see cref="IQueueCacheFactory"/> selects registered providers by name.</summary>
public interface IQueueCacheProvider : IDisposable
{
    /// <summary>The provider name, e.g. one of <see cref="KnownCacheProviderNames"/>.</summary>
    string Name { get; }

    /// <summary>Whether this provider is enabled and eligible for selection.</summary>
    bool Enabled { get; }

    /// <summary>Returns the (typically cached) <see cref="ISetCache"/> for this provider.</summary>
    ISetCache CreateSetCache();
}
