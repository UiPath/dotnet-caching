using System.Reflection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The router's node entry and cutover state, built from its configuration section and never the library's container, so a failed library build cannot hold them.</summary>
internal sealed record AdvertisementSetup(
    RouterAdvertisementStore Store,
    ICutoverStore CutoverStore,
    string NodeId,
    string Build,
    string? Scope,
    TimeSpan RefreshInterval,
    TimeSpan LivenessWindow,
    TimeSpan MaxViewAge)
{
    /// <summary>The node hash on an instance move's source, which the advertiser also writes; null without an instance move.</summary>
    public RouterAdvertisementStore? SourceStore { get; init; }

    /// <summary>Null, logged, when the options cannot be read: the router then runs without an entry, and its cutover has no store.</summary>
    public static AdvertisementSetup? TryCreate(IServiceProvider root, RouterBuilder builder, string processId, IConfigurationSection section, ILogger logger)
    {
        try
        {
            var cacheOptions = new CacheOptions();
            section.Bind(cacheOptions);
            var redisOptions = root.GetService<IOptions<RedisCacheOptions>>()?.Value;
            // The one timing source: the router's own section, which the stack does not bind for itself (its Redis options are set in code).
            var negotiation = new FormatNegotiationOptions();
            section.GetSection("Redis:FormatNegotiation").Bind(negotiation);
            if (negotiation.AdvertiseInterval <= TimeSpan.Zero || negotiation.LivenessWindow <= TimeSpan.Zero)
            {
                logger.LogWarning("The router runs without a node advertisement: Redis:FormatNegotiation AdvertiseInterval and LivenessWindow must be positive.");
                return null;
            }

            Func<CancellationToken, ValueTask<IDatabase>> database = builder.SourceDatabase is { } source
                ? _ => ValueTask.FromResult(source())
                : async token =>
                {
                    var connector = root.GetRequiredService<IRedisConnector>();
                    await connector.ConnectAsync(token).ConfigureAwait(false);
                    return connector.Database;
                };
            var store = new RouterAdvertisementStore(database, RouterServiceCollectionExtensions.NodeListKey(new CacheOptions { Separator = cacheOptions.Separator }, new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance }));
            var scope = ScopeTokens.For(cacheOptions.KeyNamespace);

            // A source database adds no prefix of its own, so the key carries it; the library's connection adds it itself.
            var prefix = builder.SourceDatabase is null ? string.Empty : redisOptions?.KeyPrefix ?? string.Empty;
            return new AdvertisementSetup(
                store,
                new RedisCutoverStore(store, prefix, scope),
                RouterServiceCollectionExtensions.RouterIdentity(section, processId),
                typeof(Router).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? string.Empty,
                scope,
                negotiation.AdvertiseInterval,
                negotiation.LivenessWindow,
                negotiation.MaxViewAge)
            {
                SourceStore = builder.InstanceMove is { } move ? new RouterAdvertisementStore(SourceDatabase(move.Source), store.Key) : null,
            };
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            logger.LogWarning(ex, "The router could not set up its node advertisement; it runs without one.");
            return null;
        }
    }

    private static Func<CancellationToken, ValueTask<IDatabase>> SourceDatabase(IRedisConnector source) => async token =>
    {
        await source.ConnectAsync(token).ConfigureAwait(false);
        return source.Database;
    };
}
