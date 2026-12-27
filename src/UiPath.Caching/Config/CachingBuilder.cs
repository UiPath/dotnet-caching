using System.Text.Json;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Locking;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public class CachingBuilder(IServiceCollection services, IConfiguration? configuration = null) : ICachingBuilder
{
    private readonly List<Action<ICachingBuilder>> _callbacks = [];
    private readonly HashSet<object> _registeredKeys = [];

    public IServiceCollection Services { get; } = services;

    public IConfiguration Configuration { get; } = configuration ?? NullConfiguration.Instance;

    public bool Enabled { get; set; } = true;

    public void RegisterOnCompleteCallback(object key, Action<ICachingBuilder> callback)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(callback);

        if (_registeredKeys.Add(key))
        {
            _callbacks.Add(callback);
        }
    }

    internal void Complete()
    {
        // Before the switch: a keyspace collision is a configuration error, not a runtime condition.
        Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IValidateOptions<CacheOptions>, ReservedRedisKeyspaceValidator>());

        if (Enabled)
        {
            // The default of an earlier AddCaching call gives way to a package this one adds; it is added again below when none does.
            for (var i = Services.Count - 1; i >= 0; i--)
            {
                if (Services[i].ServiceType == typeof(IResiliencePipelineProvider) && DefaultResiliencePipelineProvider.IsDefault(Services[i]))
                {
                    Services.RemoveAt(i);
                }
            }

            foreach (var callback in _callbacks)
            {
                callback(this);
            }
        }

        // After the callbacks, which may register services, and before the switch: a disabled profile is
        // usually the test copy of one that is on, and should report the same dead registration.
        ThrowIfLegacySerializerRegistered();

        if(!Enabled)
        {
            return;
        }

        Services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IValidateOptions<CacheOptions>, CacheKeyCasingSeeder>());
        Services.TryAddSingleton<ISerializerProxy<byte[]>>(sp => new SystemJsonByteSerializerProxy(sp.GetService<JsonSerializerOptions>()));
        Services.TryAddSingleton(ValueSerializerRegistration.BuildRegistry);
        var hasRegisteredFormats = Services.Any(d => d.ServiceType == typeof(ValueSerializerRegistration) || d.ServiceType == typeof(EventFormatRegistry));
        if (hasRegisteredFormats || Services.Any(d => d.ServiceType == typeof(IEntryFrameWrites)))
        {
            Services.TryAddSingleton(FormatNegotiation.Create);
            Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, FormatNegotiationService>());
        }

        if (hasRegisteredFormats)
        {
            Services.TryAddSingleton(sp => ValueMigration.Create(sp)!);
        }

        AddDefaultResilience();
        Services.TryAddSingleton<IChangeTokenFactory>(NullChangeTokenFactory.Instance);
        Services.TryAddSingleton<ITopicFactory>(NullTopicFactory.Instance);
        Services.TryAddSingleton<ICachingTelemetryProvider>(NullTelemetryProvider.Instance);
        Services.TryAddSingleton<IKeyMaskingPolicy>(NullKeyMaskingPolicy.Instance);
        Services.TryAddSingleton<ICacheEventFactory>(NullCacheEventFactory.Instance);
        Services.TryAddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        Services.TryAddSingleton<IRedisProfiler>(NullRedisProfiler.Instance);
        Services.TryAddSingleton<IDistributedLock>(NullDistributedLock.Instance);
        Services.TryAddSingleton<ICachePolicyFactory>(sp =>
        {
            var resolvedOptions = sp.GetRequiredService<IOptions<CacheOptions>>().Value;
            return new DefaultCachePolicyFactory(
                resolvedOptions.Policies,
                resolvedOptions.DefaultCachePolicy,
                resolvedOptions.DistributedLockPollInterval,
                sp.GetRequiredService<ValueSerializerRegistry>(),
                NegotiationMode(sp));
        });

        // Last, so it runs after the start-up checks and probes registered before it.
        Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, StartupWarmUp>());
    }

    // Without a connector there is no node list, and an unmarked custom proxy has no bytes to fall back to: the writer then writes what its policy says, as in Force.
    private static FormatNegotiationMode NegotiationMode(IServiceProvider sp) =>
        sp.GetService<IRedisConnector>() is not null && ValueReader.IsHeaderFree(sp.GetRequiredService<ISerializerProxy<byte[]>>())
            ? sp.GetService<IOptions<RedisCacheOptions>>()?.Value.FormatNegotiation.Mode ?? FormatNegotiationMode.Auto
            : FormatNegotiationMode.Force;

    /// <summary>The pipeline used unless the application or the Polly package registered its own provider; built on first use, so a host without Redis never reads its settings.</summary>
    private void AddDefaultResilience()
    {
        Services.AddOptions();

        // First, so a value the application sets in code wins wherever it was registered; after the section of an earlier AddCaching call, so the later call wins.
        var at = 0;
        for (var i = Services.Count - 1; i >= 0; i--)
        {
            if (Services[i].ImplementationInstance is ResilienceSection)
            {
                at = i + 1;
                break;
            }
        }

        Services.Insert(at, ServiceDescriptor.Singleton<IConfigureOptions<ResilienceOptions>>(new ResilienceSection(Configuration)));
        Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<ResilienceOptions>, ResilienceOptionsValidator>());
        Services.TryAddSingleton(DefaultResiliencePipelineProvider.Create);
    }

    private void ThrowIfLegacySerializerRegistered()
    {
        if (Services.Any(d => d.ServiceType == typeof(ISerializerProxy<RedisValue>)))
        {
            throw new InvalidOperationException(
                $"A registration for ISerializerProxy<RedisValue> is present, but that seam no longer exists and " +
                $"nothing resolves it — the serializer would be silently ignored. Re-register the implementation " +
                $"as ISerializerProxy<byte[]> (see docs/how-to/extending.md#custom-serializer). Note that " +
                $"{nameof(SystemJsonByteSerializerProxy)} keeps the wire format unchanged, while " +
                $"{nameof(RawByteSerializerProxy)} stores byte payloads verbatim.");
        }
    }
}
