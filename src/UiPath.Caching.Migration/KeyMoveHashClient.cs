using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The library path of a managed hash cache while its group is in key move: the forms for the whole hash and for its fields, one admitted unit at a time, with the plain path used for off and for a cache the state does not manage.</summary>
internal sealed partial class KeyMoveHashClient<T> : IHashPathClient<T>, IDisposable
    where T : class
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private readonly KeyMoveHashClientParts<T> _p;
    private readonly KeyMoveOptions _options;
    private readonly WritePlanWaits _waits;
    private readonly NegativeHints _hints;
    private readonly MoveRetrySet _retries;
    private readonly MarkerNode _node;
    private readonly SupersessionHelper _helper;
    private readonly HashReads<T> _reads;
    private readonly HashPromotion<T> _promotion;
    private readonly HashPromotion<T> _reversePromotion;

    public KeyMoveHashClient(KeyMoveHashClientParts<T> parts)
    {
        _p = parts ?? throw new ArgumentNullException(nameof(parts));
        _options = parts.Options;
        _waits = new WritePlanWaits(parts.Plane, parts.Group, parts.Clock, _options.AdmissionPoll, () => PlanFor(write: true)) { ChecksRecordAfterSweep = true };
        _hints = new NegativeHints(parts.Clock, _options.HintTtl, _options.MaxHints);
        _retries = new MoveRetrySet(parts.Clock, _options, ExhaustedStep, parts.RunRetriesInBackground, _ => Count(RouterTelemetry.KeyMoveRetrySuperseded));
        _node = MarkerNode.For(parts.Plane, parts.Clock, _options, parts.RunRetriesInBackground);
        _helper = new SupersessionHelper(() => _p.Destination, parts.InPlaceKey, parts.StandardKey, parts.Group, parts.CacheId, parts.SourceData);
        _reads = new HashReads<T>(parts);
        _promotion = new HashPromotion<T>(parts, _reads, _hints, _helper);
        _reversePromotion = new HashPromotion<T>(parts, _reads, _hints, _helper, reverse: true);
    }

    public TimeSpan? SettleWithin => _p.SettleWithin();

    public bool NoFallback => Moving;

    public IReadOnlyCollection<string> InFlightKeys => _retries.GetOutstandingKeys();

    public string? QuietRun => KeyMovePlanning.QuietRun(_p.Plane.RulesFor(_p.Group), _p.CacheId);

    public bool Moving => PlanFor(write: false).Mode != KeyMoveMode.Plain || PlanFor(write: true).Mode != KeyMoveMode.Plain;

    internal KeyMoveHashClientParts<T> Parts => _p;

    internal MoveRetrySet Retries => _retries;

    internal UnmarkQueue Unmarks => _node.Unmarks;

    internal WritePermits Permits => _node.Permits;

    /// <summary>The helper that answers a live marker for this cache; the mover takes it as its supersession handler.</summary>
    internal ISupersessionHandler Supersession => _helper;

    /// <summary>The one promotion of a hash from L to N, which a mover calls too.</summary>
    internal HashPromotion<T> Promotion => _promotion;

    /// <summary>The one promotion of a hash from N back to L, which a mover calls too.</summary>
    internal HashPromotion<T> ReversePromotion => _reversePromotion;

    internal NegativeHints Hints => _hints;

    private long FenceTtlMs => (long)_options.FenceTtl.TotalMilliseconds;

    public Task SettledAsync(string key) => _retries.SettledAsync(key) ?? PathClientTasks.NoPendingRetry;

    public Task StopRetriesAsync() => _retries.StopAsync();

    public void KeyChanged(string key) => _hints.Drop(key);

    public void Gap() => _hints.Clear();

    public void Dispose() => _retries.Dispose();

    internal KeyMovePlan PlanFor(bool write)
    {
        var plan = KeyMovePlanning.PlanFor(_p.Plane, _p.Group, _p.CacheId, write);
        return KeyMovePlanning.IsReverseWrite(plan.Mode) && _p.KeepsStandard ? plan with { Mode = KeyMoveMode.ReverseS1 } : plan;
    }

    private static RedisKey Key(string text) => text;

    private static bool LandsInPlace(KeyMoveMode mode) =>
        mode is KeyMoveMode.Preparing or KeyMoveMode.Switching or KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4;

    private string InPlace(string key) => _p.InPlaceKey(key);

    private string Standard(string key) => _p.StandardKey(key);

    private RedisKey ControlOf(KeyMoveData data, string dataKey) => data.Names.ControlFor(_p.Group, dataKey);

    private FencedKeys Fenced(KeyMoveData data, string n) => new(data.Names.ForwardFence(n), Key(n), ControlOf(data, n));

    private ValueTask At(SchedulePointStep step) => _p.Schedule.AtAsync(step);

    private void Count(string counter) => RouterTelemetry.CountMove(counter, _p.CacheId, _p.Group);

    private void CountRefusedMetadata() => RouterTelemetry.CountMove(RouterTelemetry.KeyMoveMemberRefused, _p.CacheId, _p.Group, RouterTelemetry.RefusedHashMetadata);

    private void ExhaustedStep(string key)
    {
        Count(RouterTelemetry.KeyMoveRetryExhausted);
        _p.Plane.Alert(_p.Group, "retry_exhausted", $"{_p.CacheId}:{key}");
    }

    private CacheUnavailableException Unavailable() => new($"Cache '{_p.CacheId}' is closed for writes while its group moves.");

    private WriteResult Typed(WriteOutcome failed) => failed == WriteOutcome.Unknown ? WriteResult.UnknownWithin(_p.SettleWithin()) : failed;

    private (AdmittedUnit? Unit, bool Replan) Admit(bool promotion, string? expectedId)
    {
        var unit = _p.Plane.Enter(_p.Group, promotion);
        if (unit is null || expectedId is null || unit.Id == expectedId)
        {
            return (unit, false);
        }

        // A plan made under an older state is never run with a newer identity.
        unit.Dispose();
        return (null, true);
    }

    private ValueTask<KeyMovePlan> SettleWaitAsync(KeyMovePlan plan, CancellationToken cancellationToken) => _waits.SettleAsync(plan, cancellationToken);

    private ValueTask<KeyMovePlan?> NextPlanAsync(AdmittedUnit unit, string key, CancellationToken cancellationToken) => _waits.NextAsync(unit, Standard(key), cancellationToken);

    private ValueTask<KeyMovePlan?> CaughtUpPlanAsync((long Ep, string Id) refused, string key, CancellationToken cancellationToken) =>
        _waits.CaughtUpAsync(refused, Standard(key), cancellationToken);
}
