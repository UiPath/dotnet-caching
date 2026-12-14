using Microsoft.Extensions.Hosting;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Config;

/// <summary>Runs the miss, local hit and Redis read paths once at host start, on caches of its own and reserved keys, so the first request finds them compiled.</summary>
internal sealed partial class StartupWarmUp(
    IServiceProvider services,
    IOptions<CacheOptions> options,
    TimeProvider clock,
    ILoggerFactory loggerFactory) : IHostedService, IDisposable
{
    internal const string KeyPrefix = "uipath-caching-warmup-";

    internal const string CacheName = "warmup";

    internal const string SpanSuffix = "-span";

    internal static readonly TimeSpan Budget = TimeSpan.FromSeconds(10);

    private const string ReadSuffix = "-read";

    private const string HashSuffix = "-hash";

    private const string MemoryPath = "memory";

    private const string MemoryHashPath = "memory hash";

    private const string RedisPath = "memory and Redis";

    private const string RedisHashPath = "memory and Redis hash";

    private const string RedisTierPath = "Redis tier";

    private const string OptionsPath = "options";

    private const string Field = "v";

    private const string Value = "warm";

    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);

    private static readonly string[] Fields = [Field];

    // With the lock on, the miss reads Redis a second time under the lock.
    private static readonly CachePolicy Policy = new() { Lock = new LockProfile { DistributedLockEnabled = false } };

    private readonly CancellationTokenSource _stop = new();
    private readonly ILogger _logger = loggerFactory.CreateLogger<StartupWarmUp>();
    private int _started;
    private int _stopped;

    /// <summary>Never the app's factory: an app factory may hand out one shared store, which the private caches would fill and then dispose.</summary>
    internal IMemoryCacheFactory MemoryFactory { get; set; } = new MemoryCacheFactory(clock, loggerFactory);

    /// <summary>The shared caches' topics: heard by no one and silent, they still give the read path the peer write guard an app that hears peers runs.</summary>
    internal ITopicFactory Topics { get; set; } = SilentTopics.Instance;

    /// <summary>Test seam: the warm-up run, which host start waits for only in <see cref="StartupWarmUpMode.BeforeReady"/>.</summary>
    internal Task Run { get; private set; } = Task.CompletedTask;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        var mode = Mode();
        if (mode == StartupWarmUpMode.Off || Volatile.Read(ref _stopped) != 0 || Interlocked.Exchange(ref _started, 1) != 0)
        {
            return Task.CompletedTask;
        }

        var beforeReady = mode == StartupWarmUpMode.BeforeReady;
        var bound = new CancellationTokenSource(Budget, clock);
        CancellationTokenSource run;
        try
        {
            // Before ready, a host stop during the start also ends the run.
            run = beforeReady
                ? CancellationTokenSource.CreateLinkedTokenSource(_stop.Token, bound.Token, cancellationToken)
                : CancellationTokenSource.CreateLinkedTokenSource(_stop.Token, bound.Token);
        }
        catch (ObjectDisposedException)
        {
            bound.Dispose();
            return Task.CompletedTask;
        }

        Run = Task.Run(() => RunAsync(run, bound), CancellationToken.None);

        // In the background, waiting would add the whole run to host start.
        return beforeReady ? WaitForRunAsync(Run, cancellationToken) : Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        Stop();
        try
        {
            // The host disposes the services the run reads through once every hosted service has stopped.
            await Run.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The host stopped waiting; the run still ends within its own bounds.
        }
    }

    public void Dispose() => Stop();

    private static async Task WarmCacheAsync(MultilayerCache cache, bool shared, string name, DateTimeOffset now, CancellationToken token)
    {
        var key = new CacheKey(name);
        var typed = new Cache<string>(cache, cacheKeyStrategy: null, Policy);
        if (shared)
        {
            // Kept in memory only, so the miss reads Redis and writes nothing there.
            _ = await typed.GetOrAddWithExpirationAsync(key, now, static (now, _) => Task.FromResult(new GeneratedValue<string>(Value, now + Lifetime) { Storage = GeneratedStorage.MemoryOnly }), token).ConfigureAwait(false);
            _ = await typed.GetAsync(key, token).ConfigureAwait(false);
            _ = await typed.GetAsync(new CacheKey(name + ReadSuffix), token).ConfigureAwait(false);
        }
        else
        {
            _ = await typed.GetOrAddAsync(key, static _ => Task.FromResult<string?>(Value), Lifetime, token).ConfigureAwait(false);
            _ = await typed.GetAsync(key, token).ConfigureAwait(false);

            // The interpolated key with a state; a miss here writes no shared tier.
            _ = await ((ICache<string>)typed).GetOrAddAsync($"{name}{SpanSuffix}:{1}", name, static (state, _) => Task.FromResult<string?>(state), token).ConfigureAwait(false);
        }
    }

    private static async Task WarmHashAsync(MultilayerHashCache cache, bool shared, string name, CancellationToken token)
    {
        var key = new CacheKey(name);
        var typed = new HashCache<string>(cache, cacheKeyStrategy: null, Policy);
        if (shared)
        {
            _ = await typed.GetAsync(key, token).ConfigureAwait(false);

            // The shape the distributed cache reads.
            _ = await cache.GetAsync<ReadOnlyMemory<byte>>(new CacheKey(name + ReadSuffix), Fields, Policy, token).ConfigureAwait(false);
        }
        else
        {
            _ = await typed.GetOrAddAsync(key, static _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?>(StringComparer.Ordinal) { [Field] = Value }), Lifetime, token).ConfigureAwait(false);
            _ = await typed.GetAsync(key, token).ConfigureAwait(false);
        }
    }

    /// <summary>The first EventHandler with two handlers compiles a multicast stub; the app's Redis tiers make one when they join a connection.</summary>
    private static void WarmMulticast()
    {
        EventHandler? handlers = static (_, _) => { };
        handlers += static (_, _) => { };
        handlers(null, EventArgs.Empty);
    }

    private static IMultilayerCacheOptions LayeredOptions(bool shared) =>
        shared
            ? new InMemoryRedisCacheOptions { BroadcastEnable = false, ConnectionMonitorEnabled = false }
            : new InMemoryCacheOptions { ConnectionMonitorEnabled = false };

    [LoggerMessage(Level = LogLevel.Debug, Message = "The start-up warm-up did not finish within {Budget}; it skipped the paths left")]
    private static partial void LogBudgetSpent(ILogger logger, TimeSpan budget);

    [LoggerMessage(Level = LogLevel.Debug, Message = "The start-up warm-up of the {Path} path failed; the first request compiles it instead")]
    private static partial void LogPathFailed(ILogger logger, Exception exception, string path);

    [LoggerMessage(Level = LogLevel.Debug, Message = "The start-up warm-up skipped the Redis paths: the Redis connection is not up")]
    private static partial void LogRedisSkipped(ILogger logger);

    [LoggerMessage(Level = LogLevel.Debug, Message = "The start-up warm-up ran {Paths} paths in {ElapsedMs} ms")]
    private static partial void LogFinished(ILogger logger, int paths, double elapsedMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Caching:StartupWarmUp is {Mode}, which StartupWarmUpMode does not define; the start-up warm-up is off")]
    private static partial void LogUndefinedMode(ILogger logger, StartupWarmUpMode mode);

    private async Task WaitForRunAsync(Task run, CancellationToken token)
    {
        try
        {
            // A Redis read in flight does not honour the budget, so the start stops waiting at it and the run ends in the background.
            await run.WaitAsync(Budget, clock, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is TimeoutException or OperationCanceledException)
        {
            // Neither the budget nor a host stop fails the start.
        }
    }

    private async Task RunAsync(CancellationTokenSource run, CancellationTokenSource bound)
    {
        using var linked = run;
        using var budget = bound;
        try
        {
            await WarmAsync(budget, linked.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Each path logs its own failure; a log sink that throws, or logging the host disposed, must not fault the run, which nobody awaits in the background.
        }
    }

    private async Task WarmAsync(CancellationTokenSource budget, CancellationToken token)
    {
        var started = clock.GetTimestamp();
        var name = KeyPrefix + Guid.NewGuid().ToString("N");
        var now = clock.GetUtcNow();
        WarmMulticast();
        var paths = await GuardedAsync(MemoryPath, () => Layered(NullCache.Instance), c => WarmCacheAsync(c, shared: false, name, now, token), token).ConfigureAwait(false);
        paths += await GuardedAsync(MemoryHashPath, () => LayeredHash(NullHashCache.Instance), c => WarmHashAsync(c, shared: false, name + HashSuffix, token), token).ConfigureAwait(false);
        var (redis, redisHash) = token.IsCancellationRequested ? default : await RedisTiersAsync(token).ConfigureAwait(false);
        if (redis is not null)
        {
            paths += await GuardedAsync(RedisPath, () => Layered(redis), c => WarmCacheAsync(c, shared: true, name, now, token), token).ConfigureAwait(false);
        }

        if (redisHash is not null)
        {
            paths += await GuardedAsync(RedisHashPath, () => LayeredHash(redisHash), c => WarmHashAsync(c, shared: true, name + HashSuffix, token), token).ConfigureAwait(false);
        }

        if (budget.IsCancellationRequested)
        {
            LogBudgetSpent(_logger, Budget);
        }

        LogFinished(_logger, paths, clock.GetElapsedTime(started).TotalMilliseconds);
    }

    /// <summary>The app's Redis tier once its connection is up, when its Redis provider is on; the warm-up only reads through it.</summary>
    private async Task<(ICache? Cache, IHashCache? HashCache)> RedisTiersAsync(CancellationToken token)
    {
        try
        {
            if (services.GetService<ICacheFactory>() is not { } factory || !factory.ProviderNames.Contains(KnownCacheProviderNames.Redis, StringComparer.OrdinalIgnoreCase))
            {
                return default;
            }

            // A read on a connection that is not up only fails, and its failure is logged as an app read's would be.
            if (services.GetService<IRedisConnector>() is { } connector)
            {
                await connector.ConnectAsync(token).ConfigureAwait(false);
                if (!connector.IsConnected)
                {
                    LogRedisSkipped(_logger);
                    return default;
                }
            }

            return (factory.CreateCache(KnownCacheProviderNames.Redis), factory.CreateHashCache(KnownCacheProviderNames.Redis));
        }
        catch (Exception ex)
        {
            LogPathFailed(_logger, ex, RedisTierPath);
            return default;
        }
    }

    private MultilayerCache Layered(ICache inner)
    {
        var shared = inner is not NullCache;
        var layered = LayeredOptions(shared);
        return new MultilayerCache(CacheName, inner, MemoryFactory, NullChangeTokenFactory.Instance, shared ? Topics : NullTopicFactory.Instance, NullCacheEventFactory.Instance, NullTelemetryProvider.Instance, layered, (IMemoryCacheOptions)layered, options.Value, NullDistributedLock.Instance, PolicyFactory(), clock, NullLogger.Instance, MaskingPolicy());
    }

    private MultilayerHashCache LayeredHash(IHashCache inner)
    {
        var layered = LayeredOptions(inner is not NullHashCache);
        return new MultilayerHashCache(CacheName, inner, MemoryFactory, NullChangeTokenFactory.Instance, NullTopicFactory.Instance, NullCacheEventFactory.Instance, NullTelemetryProvider.Instance, layered, (IMemoryCacheOptions)layered, options.Value, NullDistributedLock.Instance, PolicyFactory(), clock, NullLogger.Instance, MaskingPolicy());
    }

    private ICachePolicyFactory PolicyFactory() => services.GetRequiredService<ICachePolicyFactory>();

    private IKeyMaskingPolicy? MaskingPolicy() => services.GetService<IKeyMaskingPolicy>();

    private async Task<int> GuardedAsync<TCache>(string path, Func<TCache> build, Func<TCache, Task> warm, CancellationToken token)
        where TCache : IDisposable
    {
        if (token.IsCancellationRequested)
        {
            return 0;
        }

        try
        {
            using var cache = build();
            await warm(cache).ConfigureAwait(false);
            return 1;
        }
        catch (Exception ex)
        {
            LogPathFailed(_logger, ex, path);
            return 0;
        }
    }

    private StartupWarmUpMode Mode()
    {
        try
        {
            var value = options.Value;
            if (!value.Enabled)
            {
                return StartupWarmUpMode.Off;
            }

            if (!Enum.IsDefined(value.StartupWarmUp))
            {
                LogUndefinedMode(_logger, value.StartupWarmUp);
                return StartupWarmUpMode.Off;
            }

            return value.StartupWarmUp;
        }
        catch (Exception ex)
        {
            // Invalid options stay for the first cache use to report, as they did before the warm-up.
            LogPathFailed(_logger, ex, OptionsPath);
            return StartupWarmUpMode.Off;
        }
    }

    private void Stop()
    {
        if (Interlocked.Exchange(ref _stopped, 1) != 0)
        {
            return;
        }

        _stop.Cancel();
        _stop.Dispose();
    }

    private sealed class SilentTopics : ITopicFactory, ITopicProvider
    {
        public static readonly SilentTopics Instance = new();

        public IEnumerable<string> ProviderNames => [];

        public string Name => CacheName;

        public bool Enabled => true;

        public ICollection<TopicKey> Keys => [];

        public ITopicProvider Get(string? providerName = null) => this;

        public void AddProvider(ITopicProvider provider) => throw new NotSupportedException();

        public ITopic<ICacheEvent> Create(TopicKey topicKey) => NullTopic<ICacheEvent>.Instance;

        public void Remove(TopicKey topicKey)
        {
            // Nothing is kept.
        }

        public void Dispose()
        {
            // Nothing is held.
        }
    }
}
