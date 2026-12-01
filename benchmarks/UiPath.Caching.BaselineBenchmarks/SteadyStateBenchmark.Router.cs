#if HAS_ROUTER
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Migration;

namespace UiPath.Caching.BaselineBenchmarks;

public partial class SteadyStateBenchmark
{
    private const string RouteProbe = "route-probe";

    private void ConfigureRouter(HostApplicationBuilder builder, string? mode)
    {
        if (mode == "direct")
        {
            return;
        }

        if (mode is not ("router-on" or "router-off"))
        {
            throw new InvalidOperationException($"Unknown benchmark mode '{mode}'.");
        }

        var redisKeys = _batch.Select(entry => entry.Key.Name)
            .Concat([_hitKey.Name, _fillKey.Name, _writeKey.Name, RouteProbe])
            .ToDictionary(key => key, key => $"{_name}:{key}", StringComparer.Ordinal);

        // Register the direct cache lazily so the router and source share the same host and connector.
        builder.Services.AddCachingRouter(builder.Configuration, router =>
        {
            router.UseLibraryWhen(_ => mode == "router-on");
            router.Add(new RouterCacheRegistration<string>
            {
                Name = _name,
                Group = "benchmark",
                DefaultExpiry = Lifetime,
                Source = new DirectSource(() => _host!.Services.GetRequiredService<ICache<string>>()),
                RedisKey = key => redisKeys[key],
            });
        });
    }

    private async Task<ICache<string>> SelectCacheAsync(IServiceProvider services, ICache<string> direct, string? mode, CancellationToken cancellationToken)
    {
        if (mode == "direct")
        {
            return direct;
        }

        var router = services.GetRequiredService<IRouter>();
        await router.LeaveBypassAsync(cancellationToken);
        var routed = router.Get<string>(_name);
        if (!await direct.SetAsync(RouteProbe, Payload, Lifetime, cancellationToken))
        {
            throw new InvalidOperationException("The source route probe could not be seeded.");
        }

        try
        {
            var value = await routed.GetAsync(RouteProbe, cancellationToken);
            if (value != (mode == "router-on" ? null : Payload))
            {
                throw new InvalidOperationException($"The router selected the wrong path for {mode}.");
            }
        }
        finally
        {
            await direct.RemoveAsync(RouteProbe, cancellationToken);
        }

        return routed;
    }

    private sealed class DirectSource(Func<ICache<string>> getCache) : ISourceCache<string>
    {
        private ICache<string>? _cache;
        private ICache<string> Cache => _cache ??= getCache();

        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        public async ValueTask<SourceRead<string>> GetAsync(string key, CancellationToken cancellationToken)
        {
            var value = await Cache.GetAsync(key, cancellationToken);
            return value is null ? SourceRead<string>.Absent : SourceRead<string>.Found(value);
        }

        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        public async ValueTask<WriteResult> SetAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken)
        {
            var written = expiry.Deadline is { } deadline
                ? await Cache.SetAsync(key, value, deadline, cancellationToken)
                : await Cache.SetAsync(key, value, expiry.Relative ?? Lifetime, cancellationToken);
            return written ? WriteOutcome.Committed : WriteOutcome.Unknown;
        }

        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        public async ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken)
        {
            await Cache.RemoveAsync(key, cancellationToken);
            return WriteOutcome.Committed;
        }

        public ValueTask<AddResult> TryAddAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
#endif
