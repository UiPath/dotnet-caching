namespace UiPath.Caching;

public static class QueueCacheFactoryExtensions
{
    extension(IQueueCacheFactory factory)
    {
        public ISetCache<T> CreateSetCache<T>(string? providerName = null) =>
        new SetCache<T>(factory.CreateSetCache(providerName));
    }
}
