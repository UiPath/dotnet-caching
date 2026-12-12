using Microsoft.Extensions.DependencyInjection;

namespace UiPath.Caching.Tests.Redis;

internal static class RedisTestSignalExtensions
{
    extension(IServiceCollection services)
    {
        public IServiceCollection ObserveRedisSignals(RedisTestSignals signals) => signals.Observe(services);
    }
}
