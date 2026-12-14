using System.Collections.Concurrent;

namespace UiPath.Caching.Telemetry;

/// <summary>Times one cache operation and reports it; a struct, so timing an operation allocates nothing. The reports still build their tags, and the per-key dependencies their batch id.</summary>
/// <remarks>It lives in the caller's async state machine, so it carries only a shared target and three timestamps.</remarks>
public struct TelemetryScope
{
    public const string DependencyType = "Redis";
    public const string OutcomeTag = "Outcome";
    public const string ProviderTag = "Provider";
    public const string MethodTag = "Method";
    public const string TypeTag = "Type";
    public const string KeysTag = "Keys";
    public const string BatchIdTag = "BatchId";
    private const string Prefix = "Caching.Stats.";
    private const string Hits = Prefix + "Hits.";
    private const string Misses = Prefix + "Misses.";
    private const string HitOutcome = "Hit";
    private const string MissOutcome = "Miss";
    private const string KeysNone = "0";
    private const string KeysOne = "1";
    private const string KeysFew = "2-10";
    private const string KeysMany = "11-100";
    private const string KeysVast = ">100";

    // One target per metric name each provider emits; weak on the provider, and keyed by the type's name so a collectible type is not rooted.
    private static readonly ConditionalWeakTable<ICachingTelemetryProvider, ConcurrentDictionary<(TimeProvider Clock, string Provider, string Method, string TypeName), Target>> Targets = [];

    private readonly Target? _target;
    private readonly long _startTimestamp;
    private readonly long _startUtcTicks;

    // 0 while running; the elapsed timestamp ticks plus one once stopped.
    private long _stoppedElapsed;

    private bool _cancelled;

    /// <summary>Starts timing; with <see cref="NullTelemetryProvider"/> or a provider nobody listens to the scope does nothing.</summary>
    public TelemetryScope(ICachingTelemetryProvider provider, TimeProvider clock, string providerName, string callerMethod, Type cacheObjectType)
    {
        ArgumentNullException.ThrowIfNull(clock);
        if (!provider.IsListening())
        {
            return;
        }

        _target = Targets.GetValue(provider, static _ => new())
            .GetOrAdd((clock, providerName, callerMethod, cacheObjectType.Name), static (scope, provider) => new Target(provider, scope.Clock, scope.Provider, scope.Method, scope.TypeName), provider);
        _startTimestamp = clock.GetTimestamp();
        _startUtcTicks = clock.GetUtcNow().UtcTicks;
    }

    public readonly bool IsEnabled => _target is not null;

    /// <summary>Freezes the duration; later calls keep the first.</summary>
    public void Stop()
    {
        if (_target is null || _stoppedElapsed > 0)
        {
            return;
        }
        _stoppedElapsed = _target.Clock.GetTimestamp() - _startTimestamp + 1;
    }

    public readonly void Track(bool hit, int keyCount = 1)
    {
        if (_target is not { } target || _cancelled)
        {
            return;
        }
        target.Provider.TrackMetric(hit ? target.HitName : target.MissName, Elapsed(target).TotalMilliseconds, [new(KeysTag, KeysBucket(keyCount))]);
    }

    public readonly void TrackKeyReads((string Key, bool Hit)[] reads)
    {
        if (_target is not { } target || _cancelled)
        {
            return;
        }

        var elapsed = Elapsed(target);
        var startTime = new DateTimeOffset(_startUtcTicks, TimeSpan.Zero);
        var batchId = Guid.NewGuid().ToString();
        TelemetryTags<string> hitProperties = default;
        TelemetryTags<string> missProperties = default;
        foreach (var (key, hit) in reads)
        {
            // Each outcome's tags are built on its first read, so a single read builds one set.
            ref var properties = ref hit ? ref hitProperties : ref missProperties;
            if (properties.IsEmpty)
            {
                properties = Properties(target, hit, batchId);
            }

            target.Provider.TrackDependency(
                type: DependencyType,
                target: target.ProviderName,
                name: target.Method,
                data: key,
                startTime: startTime,
                duration: elapsed,
                resultCode: hit ? HitOutcome : MissOutcome,
                success: true,
                properties: properties);
        }
    }

    /// <summary>Freezes the duration and drops the hit or miss report: a call its token cancelled is neither.</summary>
    internal void Cancel()
    {
        Stop();
        _cancelled = true;
    }

    private static string KeysBucket(int keyCount) => keyCount switch
    {
        <= 0 => KeysNone,
        1 => KeysOne,
        <= 10 => KeysFew,
        <= 100 => KeysMany,
        _ => KeysVast,
    };

    private static TelemetryTags<string> Properties(Target target, bool hit, string batchId) =>
    [
        new(OutcomeTag, hit ? HitOutcome : MissOutcome),
        new(ProviderTag, target.ProviderName),
        new(MethodTag, target.Method),
        new(TypeTag, target.TypeName),
        new(BatchIdTag, batchId),
    ];

    private readonly TimeSpan Elapsed(Target target) =>
        target.Clock.GetElapsedTime(0, _stoppedElapsed > 0 ? _stoppedElapsed - 1 : target.Clock.GetTimestamp() - _startTimestamp);

    private sealed class Target(ICachingTelemetryProvider provider, TimeProvider clock, string providerName, string method, string typeName)
    {
        public ICachingTelemetryProvider Provider { get; } = provider;

        public TimeProvider Clock { get; } = clock;

        public string ProviderName { get; } = providerName;

        public string Method { get; } = method;

        public string TypeName { get; } = typeName;

        public string HitName { get; } = $"{Hits}{providerName}.{method}.{typeName}";

        public string MissName { get; } = $"{Misses}{providerName}.{method}.{typeName}";
    }
}
