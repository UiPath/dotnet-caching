using UiPath.Caching.Locking;

namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public static class LockCollectionExtensions
{
    extension(ICachingBuilder builder)
    {
        public ICachingBuilder AddRedisDistributedLock()
        {
            builder.Services.TryAddSingleton<IDistributedLock, RedisDistributedLock>();
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IValidateOptions<CacheOptions>, CacheOptionsLockValidator>());
            return builder;
        }
    }
}
