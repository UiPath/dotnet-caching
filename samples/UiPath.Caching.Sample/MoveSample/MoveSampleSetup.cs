using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection.Extensions;
using StackExchange.Redis;
using UiPath.Caching.Migration;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Sample.MoveSample;

/// <summary>Moves one cache in two configured steps: a format move from the older client's keys to standard keys on the old server, then an instance move to the new server.</summary>
public static class MoveSampleSetup
{
    public const string Section = "MoveSample";
    public const string Group = "sample";
    public const string CacheName = "items";
    public const string FormatStep = "Format";
    public const string InstanceStep = "Instance";
    public const string ConnectionPrefix = "{sample}:";
    public const string RouterSection = Section + ":Router";
    public const string RouterKeyPrefixKey = RouterSection + ":Redis:KeyPrefix";

    private const string StepKey = Section + ":Step";
    private const string SourceKey = Section + ":SourceConnectionString";
    private const string ClockBoundKey = Section + ":ClockRegressionBound";
    private const string FlagStoreKey = "Caching:Connections:SecondaryRedis:ConnectionString";
    private const string AppSourceUriKey = "Caching:SourceUri";
    private const string RouterSourceUriKey = RouterSection + ":SourceUri";
    private const string LibraryPrefix = "lib:";
    private const string StandardApp = LibraryPrefix + "sample";

    extension(IServiceCollection services)
    {
        /// <summary>Adds the router of the configured step; without a step nothing is added and the sample runs as before.</summary>
        public IServiceCollection AddMoveSample(IConfiguration configuration)
        {
            var step = configuration[StepKey];
            if (string.IsNullOrEmpty(step))
            {
                return services;
            }

            if (step is not (FormatStep or InstanceStep))
            {
                throw new InvalidOperationException($"{StepKey} must be {FormatStep} or {InstanceStep}, not {step}.");
            }

            var source = configuration[SourceKey] ?? throw new InvalidOperationException($"{SourceKey} names the old server.");

            // The flags live outside both moved servers, as an app's settings would, so neither move sees them as foreign keys.
            var flagStore = configuration[FlagStoreKey] ?? throw new InvalidOperationException($"{FlagStoreKey} names the server that holds the flags.");
            var store = Connect(flagStore);
            var sample = new MoveSampleState(step, Connect(source), new MoveSampleFlags(store), new ItemOrigin(store));
            services.AddSingleton(sample);
            if (step == FormatStep)
            {
                UsePrefixedConnection(services);
            }

            var routerConfiguration = RouterConfiguration(configuration, step);
            services.AddCachingRouter(routerConfiguration, router => ConfigureRouter(router, sample, configuration), RouterSection);
            return services;
        }
    }

    /// <summary>The router's settings: the app's own, with a source URI per node and, on the old server, the app's key prefix.</summary>
    public static IConfiguration RouterConfiguration(IConfiguration configuration, string step)
    {
        var overrides = new Dictionary<string, string?> { [RouterSourceUriKey] = NodeUri(configuration) + "-router" };
        if (step == FormatStep)
        {
            overrides[RouterKeyPrefixKey] = ConnectionPrefix;
        }

        return new ConfigurationBuilder().AddConfiguration(configuration).AddInMemoryCollection(overrides).Build();
    }

    /// <summary>Routes the cache by the flags in the flag store and registers the move of the step.</summary>
    public static void ConfigureRouter(RouterBuilder router, MoveSampleState sample, IConfiguration configuration)
    {
        // Bypass, the library predicate and the cutover each read their own flag; until the bypass flag is read, every call goes to the older client.
        router.UseFlags(sample.Flags.GetAsync, keys => keys.Cutover = MoveSampleFlags.CutoverKey).UseNodeIdentity(NodeIdentity(NodeUri(configuration)));
        var stages = new StringFlagStageSource((group, fallback, token) => sample.Flags.GetAsync(MoveSampleFlags.StageKey(sample.Step, group), fallback, token));
        if (sample.Step == FormatStep)
        {
            AddFormatMove(router, sample, stages);
        }
        else
        {
            AddInstanceMove(router, sample, stages, configuration);
        }
    }

    private static string NodeUri(IConfiguration configuration) => configuration[AppSourceUriKey] ?? $"urn:{Environment.MachineName}-{Environment.ProcessId}";

    // The servers may be down when the app starts: the multiplexer then connects in the background.
    private static ConnectionMultiplexer Connect(string connectionString)
    {
        var options = ConfigurationOptions.Parse(connectionString);
        options.AbortOnConnectFail = false;
        return ConnectionMultiplexer.Connect(options);
    }

    // On the old server the app's own connector prefixes every key, and the cache options mirror that prefix.
    private static void UsePrefixedConnection(IServiceCollection services)
    {
        var registered = services.LastOrDefault(service => service.ServiceType == typeof(IRedisConnector) && service.ImplementationFactory is not null)
            ?? throw new InvalidOperationException("Add the Redis connection before the move sample.");
        services.Replace(ServiceDescriptor.Singleton<IRedisConnector>(sp => new PrefixedConnector((IRedisConnector)registered.ImplementationFactory!(sp), ConnectionPrefix)));
        services.PostConfigure<RedisCacheOptions>(options => options.KeyPrefix = ConnectionPrefix);
    }

    private static void AddFormatMove(RouterBuilder router, MoveSampleState sample, IMigrationStageSource stages) =>
        router
            .UseSourceConnection(() => sample.Source.GetDatabase())
            .UseEnvelope(new LegacyEnvelope())
            .Add(new RouterCacheRegistration<SampleItem> { Name = CacheName, Group = Group, Source = new LegacyItemCache(sample.Source, ConnectionPrefix), RedisKey = LegacyItemCache.RedisKey })
            .UseKeyMove(stages, moves => moves.UseLibraryKeyPrefix(LibraryPrefix).OnAlert(sample.Record).AddGroup(Group, listed: true).AddCache(MovedCache()));

    private static void AddInstanceMove(RouterBuilder router, MoveSampleState sample, IMigrationStageSource stages, IConfiguration configuration)
    {
        var move = new InstanceMoveOptions
        {
            Groups = [Group],
            Source = new PrefixedConnector(new MultiplexerConnector(sample.Source), ConnectionPrefix),
            StageSource = stages,
            ClockRegressionBound = configuration.GetValue<TimeSpan?>(ClockBoundKey) ?? throw new InvalidOperationException($"{ClockBoundKey} is how far Redis time on the new server can fall behind; it has no default."),

            // Each value is one key, and no code relies on two keys sharing a slot.
            SlotIndependent = true,
        };
        router
            .Add(new RouterCacheRegistration<SampleItem> { Name = CacheName, Group = Group, WithoutSource = true, RedisKey = LegacyItemCache.RedisKey })
            .UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix(LibraryPrefix).OnAlert(sample.Record).AddGroup(Group, listed: true).AddCache(MovedCache()));
    }

    private static KeyMoveCacheRegistration MovedCache() => new()
    {
        Name = CacheName,
        Group = Group,
        InPlacePattern = LegacyItemCache.KeyPrefix + "*",
        ParseInPlaceKey = LegacyItemCache.ParseRedisKey,
        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, StandardApp, CacheName),
    };

    private static string NodeIdentity(string sourceUri) =>
        new([.. sourceUri.Where(char.IsAsciiLetterOrDigit)]);
}

/// <summary>The step this node runs, its connection to the old server, the flags every node reads, the items' origin, and the last alerts of the move.</summary>
public sealed class MoveSampleState(string step, IConnectionMultiplexer source, MoveSampleFlags flags, ItemOrigin origin)
{
    private const int MaxAlerts = 50;

    private readonly ConcurrentQueue<string> _alerts = new();

    public string Step { get; } = step;

    public IConnectionMultiplexer Source { get; } = source;

    public MoveSampleFlags Flags { get; } = flags;

    public ItemOrigin Origin { get; } = origin;

    public IReadOnlyCollection<string> Alerts => _alerts;

    public void Record(KeyMoveAlert alert)
    {
        _alerts.Enqueue($"{DateTimeOffset.UtcNow:HH:mm:ss} {alert.Group} {alert.Code} {alert.Detail}");
        while (_alerts.Count > MaxAlerts)
        {
            _alerts.TryDequeue(out _);
        }
    }
}

/// <summary>String flags on the flag store, read by the router settings and the stage source; a missing key or a failed read returns null, so the last value stands.</summary>
public sealed class MoveSampleFlags(IConnectionMultiplexer store)
{
    public const string BypassKey = "Caching.Router.Bypass";
    public const string LibraryKey = "Caching.Router.Library." + RouterFlagKeys.GroupPlaceholder;
    public const string CutoverKey = "Caching.Router.Cutover." + RouterFlagKeys.GroupPlaceholder;

    private const string KeyPrefix = "move-sample:flag:";

    /// <summary>The stage flag of a step, so the instance move does not start from the format move's last stage.</summary>
    public static string StageKey(string step, string group) => $"KeyMove.{step}.{group}.Stage";

    public async ValueTask<string?> GetAsync(string key, string fallback, CancellationToken cancellationToken)
    {
        try
        {
            var value = await store.GetDatabase().StringGetAsync(KeyPrefix + key);
            return value.IsNull ? null : value.ToString();
        }
        catch (RedisException)
        {
            return null;
        }
    }

    public Task SetAsync(string key, string value) => store.GetDatabase().StringSetAsync(KeyPrefix + key, value);
}

/// <summary>The items' origin, as an app's database would be: a cache miss loads from it. It lives on the flag store, outside both moved servers.</summary>
public sealed class ItemOrigin(IConnectionMultiplexer store)
{
    private const string KeyPrefix = "move-sample:origin:";

    private long _loads;

    /// <summary>How many misses this node loaded from the origin.</summary>
    public long Loads => Interlocked.Read(ref _loads);

    public async Task<SampleItem?> LoadAsync(string key, CancellationToken cancellationToken)
    {
        var value = await store.GetDatabase().StringGetAsync(KeyPrefix + key);
        if (value.IsNull)
        {
            return null;
        }

        Interlocked.Increment(ref _loads);
        return JsonSerializer.Deserialize<SampleItem>((string)value!);
    }

    public Task SaveAsync(string key, SampleItem item) => store.GetDatabase().StringSetAsync(KeyPrefix + key, JsonSerializer.Serialize(item));
}
