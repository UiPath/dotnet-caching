namespace UiPath.Caching.CloudEvents;

[ExcludeFromCodeCoverage]
public static class CachingBuilderExtensions
{
    extension(ICachingBuilder builder)
    {
        public ICachingBuilder AddCloudEvents()
        {
            if (builder.Enabled)
            {
                builder.Services.TryAddSingleton<IEventFormatterProxy<ICacheEvent>>(sp => CacheEventFormatterProxy.CreateDefault());
                builder.Services.TryAddSingleton<ICacheEventFactory, CloudCacheEventFactory>();
            }
            return builder;
        }
    }
}
