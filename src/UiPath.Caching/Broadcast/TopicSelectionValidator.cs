using Microsoft.Extensions.Hosting;
using UiPath.Caching.Config;

namespace UiPath.Caching.Broadcast;

/// <summary>Fails host start when a topic name selects a provider that is disabled or not registered, which would otherwise turn broadcast off silently.</summary>
internal sealed class TopicSelectionValidator(
    IOptions<CacheOptions> cacheOptions,
    ITopicFactory factory,
    IEnumerable<ITopicProvider> providers,
    IOptions<InMemoryCacheOptions> inMemoryOptions,
    IOptions<InMemoryRedisCacheOptions> inMemoryRedisOptions,
    IOptionsMonitor<InMemoryRedisCacheOptions> inMemoryRedisFlavorOptions,
    IOptionsMonitor<InMemoryCacheOptions> inMemoryFlavorOptions,
    IEnumerable<ICacheProvider> cacheProviders) : IHostedService
{
    private static readonly Dictionary<string, string> EnableSettings = new(StringComparer.OrdinalIgnoreCase)
    {
        [KnownTopicNames.RedisPubSub] = "Broadcast:RedisPubSub:Enabled",
        [KnownTopicNames.RedisStreams] = "Broadcast:RedisStreams:Enabled",
    };

    public Task StartAsync(CancellationToken cancellationToken)
    {
        var failures = Validate();
        return failures.Count > 0
            ? throw new OptionsValidationException(nameof(CacheOptions), typeof(CacheOptions), failures)
            : Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    internal List<string> Validate()
    {
        var failures = new List<string>();
        var options = cacheOptions.Value;
        if (!options.BroadcastEnabled)
        {
            return failures;
        }

        var inMemory = inMemoryOptions.Value;
        var inMemoryRedis = inMemoryRedisOptions.Value;
        if ((ResolvesToDefault(inMemory.BroadcastEnable, inMemory.Topic) || ResolvesToDefault(inMemoryRedis.BroadcastEnable, inMemoryRedis.Topic))
            && Check(options.DefaultTopic, nameof(CacheOptions.DefaultTopic)) is { } defaultFailure)
        {
            failures.Add(defaultFailure);
        }

        if (inMemory is { BroadcastEnable: true, Topic: { Length: > 0 } inMemoryTopic }
            && Check(inMemoryTopic, nameof(InMemoryCacheOptions) + "." + nameof(InMemoryCacheOptions.Topic)) is { } inMemoryFailure)
        {
            failures.Add(inMemoryFailure);
        }

        if (inMemoryRedis is { BroadcastEnable: true, Topic: { Length: > 0 } redisTopic }
            && Check(redisTopic, nameof(InMemoryRedisCacheOptions) + "." + nameof(InMemoryRedisCacheOptions.Topic)) is { } redisFailure)
        {
            failures.Add(redisFailure);
        }

        AddAliasProblems(failures);
        AddNullValueMismatches(failures, inMemoryRedis);
        AddFlavorTopicMismatches(failures, BroadcastFlavors.InMemoryRedis, inMemoryRedisFlavorOptions);
        AddFlavorTopicMismatches(failures, BroadcastFlavors.InMemory, inMemoryFlavorOptions);
        return failures;
    }

    private static void AddFlavorTopicMismatches<TOptions>(List<string> failures, BroadcastFlavor[] flavors, IOptionsMonitor<TOptions> flavorOptions)
        where TOptions : IMultilayerCacheOptions
    {
        foreach (var flavor in flavors)
        {
            var topic = flavorOptions.Get(flavor.Name).Topic;
            if (!string.IsNullOrEmpty(topic) && !string.Equals(topic, flavor.Topic, StringComparison.OrdinalIgnoreCase))
            {
                failures.Add($"{flavor.Name}.{nameof(InMemoryRedisCacheOptions.Topic)} names '{topic}', but {flavor.Name} always uses '{flavor.Topic}'. Remove the setting.");
            }
        }
    }

    private void AddAliasProblems(List<string> failures)
    {
        foreach (var provider in cacheProviders)
        {
            if (provider is IFlavorAlias alias && alias.Problem() is { } problem)
            {
                failures.Add(problem);
            }
        }
    }

    [SuppressMessage("Major Code Smell", "S3267:Loops should be simplified with LINQ expressions", Justification = "Runs at host start, where each LINQ iterator and closure costs a type load and a JIT.")]
    private void AddNullValueMismatches(List<string> failures, InMemoryRedisCacheOptions inMemoryRedis)
    {
        foreach (var flavor in BroadcastFlavors.InMemoryRedis)
        {
            var name = flavor.Name;
            if (!IsEnabled(name))
            {
                continue;
            }

            var flavorNulls = inMemoryRedisFlavorOptions.Get(name).CacheNullValues;
            if (flavorNulls != inMemoryRedis.CacheNullValues)
            {
                failures.Add($"{name}.{nameof(InMemoryRedisCacheOptions.CacheNullValues)} is {flavorNulls}, but {KnownCacheProviderNames.InMemoryRedis}.{nameof(InMemoryRedisCacheOptions.CacheNullValues)} is {inMemoryRedis.CacheNullValues}. Both flavors share one Redis tier, so they must match. Remove the setting from {name}.");
            }
        }
    }

    private bool IsEnabled(string providerName)
    {
        foreach (var provider in cacheProviders)
        {
            if (provider.Enabled && string.Equals(provider.Name, providerName, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    // A cache that names no usable topic falls back to the default one.
    private bool ResolvesToDefault(bool broadcastEnabled, string? topic) =>
        broadcastEnabled && (topic is not { Length: > 0 } || factory.Get(topic) is NullTopicProvider);

    private string? Check(string? topic, string setting)
    {
        if (string.IsNullOrWhiteSpace(topic))
        {
            return $"{setting} is empty, so no topic provider is selected and broadcast would be off. Name a provider, or set BroadcastEnabled to false.";
        }

        return factory.Get(topic) is NullTopicProvider ? Unavailable(topic, setting) : null;
    }

    private string Unavailable(string topic, string setting)
    {
        var provider = providers.LastOrDefault(p => string.Equals(p.Name, topic, StringComparison.OrdinalIgnoreCase));
        var enable = EnableSettings.TryGetValue(topic, out var key) ? $"set {key} to true" : $"enable the '{topic}' provider";
        return provider is null && !EnableSettings.ContainsKey(topic)
            ? $"{setting} names the topic provider '{topic}', which is not registered, so broadcast would be off. Registered: {string.Join(", ", factory.ProviderNames)}."
            : $"{setting} names the topic provider '{topic}', which is disabled or not registered, so broadcast would be off: {enable}, or point {setting} at an enabled provider.";
    }
}
