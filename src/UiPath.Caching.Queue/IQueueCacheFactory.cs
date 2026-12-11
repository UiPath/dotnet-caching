namespace UiPath.Caching;

/// <summary>Creates the queue-package caches (sets today), mirroring <see cref="ICacheFactory"/>; register it via <c>AddQueueMemory</c>, <c>AddQueueRedis</c> or <c>AddQueueInMemoryRedis</c> and inject it when you need sets.</summary>
public interface IQueueCacheFactory : IDisposable
{
    /// <summary>Names of the registered, enabled queue-cache providers.</summary>
    IEnumerable<string> ProviderNames { get; }

    /// <summary>Returns the <see cref="ISetCache"/> for the given provider (see <see cref="KnownCacheProviderNames"/>); a null or unregistered name uses <see cref="CacheOptions.DefaultCache"/>, degrading to <see cref="NullSetCache"/> when that is missing too.</summary>
    ISetCache CreateSetCache(string? providerName = null);

    /// <summary>Registers (or replaces) a provider under its <see cref="IQueueCacheProvider.Name"/>.</summary>
    void AddProvider(IQueueCacheProvider provider);
}
