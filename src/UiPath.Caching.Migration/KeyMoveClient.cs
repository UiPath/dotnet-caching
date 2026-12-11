using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Handles managed cache operations during key move, one admitted unit at a time. off and unmanaged caches use the router's per-group path.</summary>
internal sealed partial class KeyMoveClient<T> : IPathClient<T>, IDisposable
    where T : class
{
    private const CommandFlags Master = CommandFlags.DemandMaster;
    private const string IdentityRerun = RouterTelemetry.KeyMoveIdentityRerun;
    private const string RetrySuperseded = RouterTelemetry.KeyMoveRetrySuperseded;
    private const string RetryExhausted = RouterTelemetry.KeyMoveRetryExhausted;
    private const string RetryExhaustedAlert = "retry_exhausted";
    private const string ReverseCreateCrossSlot = RouterTelemetry.KeyMoveReverseCreateCrossSlot;
    private const string ReverseCreateUndoFailed = RouterTelemetry.KeyMoveReverseCreateUndoFailed;

    private readonly KeyMoveClientParts<T> _p;
    private readonly KeyMoveOptions _options;
    private readonly WritePlanWaits _waits;
    private readonly NegativeHints _hints;
    private readonly MoveRetrySet _retries;
    private readonly IMoveSide<T> _source;
    private readonly IPathClient<T> _plain;
    private readonly MarkerNode _node;
    private readonly SupersessionHelper _helper;
    private readonly KeyPromotion<T> _promotion;
    private readonly KeyPromotion<T> _reversePromotion;

    public KeyMoveClient(KeyMoveClientParts<T> parts)
    {
        _p = parts ?? throw new ArgumentNullException(nameof(parts));
        _options = parts.Options;
        _waits = new WritePlanWaits(parts.Plane, parts.Group, parts.Clock, _options.AdmissionPoll, () => PlanFor(write: true));
        _plain = parts.SourceLayout is null ? parts.Plain : new AdmittedSourcePath(this, parts.Plain);
        _source = parts.Source ?? new InPlaceMoveSide<T>(parts.Plane, parts.Group, parts.InPlaceKey, parts.InPlace, parts.Mappable, parts.Clock, parts.SourceLayout, parts.SourceCachesNulls);
        _hints = new NegativeHints(parts.Clock, _options.HintTtl, _options.MaxHints);
        _retries = new MoveRetrySet(parts.Clock, _options, ExhaustedStep, parts.RunRetriesInBackground, _ => Count(RetrySuperseded));
        _node = MarkerNode.For(parts.Plane, parts.Clock, _options, parts.RunRetriesInBackground);
        _helper = new SupersessionHelper(() => _p.Plane.Data, parts.InPlaceKey, parts.StandardKey, parts.Group, parts.CacheId);
        _promotion = new KeyPromotion<T>(parts, _source, _helper);

        // The same side class reaches N with the standard key and codec, the source of a reverse promotion.
        var standard = new InPlaceMoveSide<T>(parts.Plane, parts.Group, parts.StandardKey, parts.Standard, parts.Mappable, parts.Clock);
        _reversePromotion = new KeyPromotion<T>(parts, standard, reverse: true, reverseTarget: _source);
    }

    public TimeSpan? SettleWithin => _p.SettleWithin();

    public bool NoFallback => Moving;

    public bool KeepsStoredOnFill => true;

    public IReadOnlyCollection<string> InFlightKeys => _retries.OutstandingKeys;

    public bool Moving
    {
        get
        {
            var rules = ReadRules();
            return PlanFor(write: false, rules).Mode != KeyMoveMode.Plain || PlanFor(write: true, rules).Mode != KeyMoveMode.Plain;
        }
    }

    public ILibraryBatch<T>? PlainBatch => Moving ? null : _plain.PlainBatch;

    internal KeyMoveClientParts<T> Parts => _p;

    internal MoveRetrySet Retries => _retries;

    internal UnmarkQueue Unmarks => _node.Unmarks;

    internal WritePermits Permits => _node.Permits;

    /// <summary>The helper that answers a live marker for this cache; the mover takes it as its supersession handler.</summary>
    internal ISupersessionHandler Supersession => _helper;

    internal NegativeHints Hints => _hints;

    private IMoveSide<T> Source => _source;

    private KeyMoveData? Data => _p.Plane.Data;

    private long FenceTtlMs => (long)_options.FenceTtl.TotalMilliseconds;

    public Task SettledAsync(string key) => _retries.SettledAsync(key) ?? PathClientTasks.NoPendingRetry;

    public Task StopRetriesAsync() => _retries.StopAsync();

    public void KeyChanged(string key) => _hints.Drop(key);

    public void Gap() => _hints.Clear();

    public void Dispose()
    {
        _retries.Dispose();
    }

    /// <summary>A client of another version of the cache: the steps of the same state over that version's L and N, with its own in-place side.</summary>
    /// <param name="standardOf">The caller key and a version to N; null when N carries no version, so every version shares the own N.</param>
    internal static KeyMoveClient<T> ForVersion(KeyMoveClientParts<T> parts, string version, Func<string, string, string> versionedKey, Func<string, string, string>? standardOf, IPathClient<T> plain) =>
        new(parts with
        {
            InPlaceKey = key => versionedKey(key, version),
            StandardKey = standardOf is null ? parts.StandardKey : key => standardOf(key, version),
            Plain = plain,
            Source = null,
        });

    internal AdmittedUnit? TryEnterIdleSourceOperation() => EnterIdleSourceOperation(write: true, out _);

    internal KeyMovePlan PlanFor(bool write) => PlanFor(write, ReadRules());

    private static RedisKey Key(string text) => text;

    private AdmittedUnit? EnterIdleSourceOperation(bool write, out KeyMovePlan plan)
    {
        // Register before reading live rules. A transition that starts afterwards must drain this admission.
        var unit = _p.Plane.EnterIdle(_p.Group);
        plan = PlanFor(write);
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return unit;
        }

        unit.Dispose();
        return null;
    }

    private GroupRules ReadRules() => _p.SourceLayout is null ? _p.Plane.RulesFor(_p.Group) : _p.Plane.LiveRulesFor(_p.Group);

    private KeyMovePlan PlanFor(bool write, GroupRules rules)
    {
        var plan = KeyMovePlanning.PlanFor(_p.Plane, _p.Group, _p.CacheId, write, rules);
        // Preparing must wait for every node to drain idle source Clear before writing outside its lease.
        return _p.SourceLayout is not null && write && (plan.Mode is KeyMoveMode.Preparing or KeyMoveMode.ReverseS1) &&
            plan.Act is not { AllAcknowledged: true }
            ? plan with { Mode = KeyMoveMode.Unavailable }
            : plan;
    }

    private MoveScripts.SourceLayout? ReverseLayout(bool reverse) => reverse ? _source.Layout : null;

    private string Standard(string key) => _p.StandardKey(key);

    private RedisKey ControlOf(KeyMoveData data, string dataKey) => data.Names.ControlFor(_p.Group, dataKey);

    private ValueTask At(SchedulePointStep step) => _p.Schedule.AtAsync(step);

    private long MoveLifetime(long original, DateTimeOffset? deadline) =>
        _p.SourceLayout is not null && deadline is { } at ? Math.Max(0, MillisecondsLeft(at)) : original;

    private bool SourceUnavailable(bool required) => required && !Source.IsAvailable;

    private void Count(string counter) => RouterTelemetry.CountMove(counter, _p.CacheId, _p.Group);

    private void ExhaustedStep(string key)
    {
        Count(RetryExhausted);
        _p.Plane.Alert(_p.Group, RetryExhaustedAlert, $"{_p.CacheId}:{key}");
    }

    /// <returns>The unit, or null when none can be admitted; Replan when the gate holds another identity than the rules the caller planned under, in which case the whole operation is built again.</returns>
    private Task<(AdmittedUnit? Unit, bool Replan)> AdmitAsync(bool promotion, string? expectedId, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var unit = _p.Plane.Enter(_p.Group, promotion);
        if (unit is null || expectedId is null || unit.Id == expectedId)
        {
            return Task.FromResult<(AdmittedUnit?, bool)>((unit, false));
        }

        // A plan made under an older state is never run with a newer identity.
        unit.Dispose();
        return Task.FromResult<(AdmittedUnit?, bool)>((null, true));
    }

}
