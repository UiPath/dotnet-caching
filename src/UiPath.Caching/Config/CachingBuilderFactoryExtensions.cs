namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public static class CachingBuilderFactoryExtensions
{
    public static ICachingBuilder UseCacheFactory<T>(this ICachingBuilder builder) where T : class, ICacheFactory
    {
        return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton<ICacheFactory, T>());
    }

    public static ICachingBuilder UseCacheFactory(this ICachingBuilder builder, ICacheFactory instance)
    {
        ArgumentNullException.ThrowIfNull(instance);
        return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton(instance));
    }

    public static ICachingBuilder UseCacheFactory(this ICachingBuilder builder, Func<IServiceProvider, ICacheFactory> factory)
    {
        ArgumentNullException.ThrowIfNull(factory);
        return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton(factory));
    }

    public static ICachingBuilder UseCachePolicyFactory<T>(this ICachingBuilder builder) where T : class, ICachePolicyFactory
    {
        return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton<ICachePolicyFactory, T>());
    }

    public static ICachingBuilder UseCachePolicyFactory(this ICachingBuilder builder, ICachePolicyFactory instance)
    {
        ArgumentNullException.ThrowIfNull(instance);
        return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton(instance));
    }

    public static ICachingBuilder UseCachePolicyFactory(this ICachingBuilder builder, Func<IServiceProvider, ICachePolicyFactory> factory)
    {
        ArgumentNullException.ThrowIfNull(factory);
        return ReplaceWhenEnabled(builder, ServiceDescriptor.Singleton(factory));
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
