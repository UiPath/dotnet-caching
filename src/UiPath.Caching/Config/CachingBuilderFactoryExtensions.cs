namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public static class CachingBuilderFactoryExtensions
{
    extension(ICachingBuilder builder)
    {
        public ICachingBuilder UseCacheFactory<T>() where T : class, ICacheFactory
        {
            return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton<ICacheFactory, T>());
        }

        public ICachingBuilder UseCacheFactory(ICacheFactory instance)
        {
            ArgumentNullException.ThrowIfNull(instance);
            return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton(instance));
        }

        public ICachingBuilder UseCacheFactory(Func<IServiceProvider, ICacheFactory> factory)
        {
            ArgumentNullException.ThrowIfNull(factory);
            return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton(factory));
        }

        public ICachingBuilder UseCachePolicyFactory<T>() where T : class, ICachePolicyFactory
        {
            return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton<ICachePolicyFactory, T>());
        }

        public ICachingBuilder UseCachePolicyFactory(ICachePolicyFactory instance)
        {
            ArgumentNullException.ThrowIfNull(instance);
            return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton(instance));
        }

        public ICachingBuilder UseCachePolicyFactory(Func<IServiceProvider, ICachePolicyFactory> factory)
        {
            ArgumentNullException.ThrowIfNull(factory);
            return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton(factory));
        }
    }

    private static ICachingBuilder ReplaceWhenEnabled(ICachingBuilder builder, ServiceDescriptor descriptor)
    {
        if (!builder.Enabled)
        {
            return builder;
        }

        builder.Services.Replace(descriptor);
        return builder;
    }
}
