using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

// A failure hold lifts after every rolled key is repaired and the quiet time passed; a durable hold lifts once the probe confirmed for the quiet time.
// At the failure limit it stays until an operator resumes, seen as its own hold read gone with no clear of its own. Holds of other causes are never touched.
/// <summary>The leader's automatic hold of an instance move on a server failure or a durable side that stopped confirming.</summary>
internal sealed class InstanceMovePause(Func<InstanceMovePauseSettings> settings, TimeProvider time)
{
    internal const string FailurePrefix = "failure:";
    internal const string LimitPrefix = "failure_limit:";
    internal const string DurablePrefix = "durable:";
    internal const string LongHoldAlert = "instance_move_hold_long";
    internal const string GenerationFailure = "generation";
    internal const string RolledFailure = "rolled";
    internal const string WaitFailure = "wait";
    internal const string AppendOnlyFailure = "aof";

    private readonly ServerGeneration?[] _generations = new ServerGeneration?[2];
    private readonly Episode[] _episodes = new Episode[2];
    private readonly Queue<long> _failures = new();
    private long? _quietFrom;
    private long? _confirmedFrom;
    private long? _heldFrom;
    private bool _alerted;
    private string? _lastFailure;
    private string? _limit;
    private string? _durable;
    private string? _seenOwn;
    private bool _clearedLast;

    private enum Verdict
    {
        NotNeeded,
        Confirmed,
        Inconclusive,
        Failing,
    }

    private enum Episode
    {
        None,
        Rolled,
        Changed,
    }

    /// <summary>True when no failure or limit is open, so the generations seen hold nothing a new leader would still have to count.</summary>
    public bool Settled => _lastFailure is null && _limit is null;

    /// <summary>Applies a decision to the state hash under the leader's lease.</summary>
    public static async Task<bool> ApplyAsync(InstancePauseDecision decision, MoveScripts scripts, StackExchange.Redis.RedisKey state, LeaseFence fence)
    {
        ArgumentNullException.ThrowIfNull(decision);
        ArgumentNullException.ThrowIfNull(scripts);
        if (decision.Set is { } reason)
        {
            return await scripts.HoldSetAsync(state, StateFields.HoldAuto, reason, fence).ConfigureAwait(false) == MoveScripts.Written;
        }

        return !decision.Clear || await scripts.HoldClearAutomaticAsync(state, fence).ConfigureAwait(false) == MoveScripts.Written;
    }

    /// <summary>The hold to set or clear for this pass, and the alerts to raise; the hold is read back from the state of the pass, never assumed written.</summary>
    public InstancePauseDecision Evaluate(InstancePauseInput input)
    {
        ArgumentNullException.ThrowIfNull(input);
        var now = time.GetTimestamp();
        var options = settings();
        var held = input.State.HoldAuto;
        Adopt(held, now);
        if (_seenOwn is not null && held.Length == 0 && !_clearedLast)
        {
            // The operator cleared the hold: the failures counted so far are forgiven, and the last one too once its repair is done; a failure of this pass counts after it.
            _failures.Clear();
            _limit = null;
            if (!input.RepairPending)
            {
                EndFailure();
            }
        }

        var failure = ObserveFailures(input, now);
        PruneFailures(options, now);
        ObserveDurability(input, options, now);
        var cause = InstanceWritePrograms.Moving(input.State) ? Cause(input, options, failure, now) : null;
        var ours = held.Length == 0 || IsOwn(held);
        var set = cause is not null && ours && cause != held ? cause : null;
        var clear = cause is null && IsOwn(held) && (!input.RepairPending || !InstanceWritePrograms.Moving(input.State));
        if (clear)
        {
            _limit = null;
            EndFailure();
        }

        _seenOwn = IsOwn(held) ? held : null;
        _clearedLast = clear;
        return new InstancePauseDecision(set, clear, Alerts(held, set, clear, options, now));
    }

    /// <summary>Sets the generations a new leader compares its first reading with, so a failover before it took the lease still counts.</summary>
    public void Seed(ServerGeneration? src, ServerGeneration? dst)
    {
        _generations[(int)RecordSide.Src] ??= src;
        _generations[(int)RecordSide.Dst] ??= dst;
    }

    /// <summary>The last generation of the side this pause saw.</summary>
    public ServerGeneration? Known(RecordSide side) => _generations[(int)side];

    internal static bool IsOwn(string hold) =>
        hold.StartsWith(FailurePrefix, StringComparison.Ordinal) || hold.StartsWith(LimitPrefix, StringComparison.Ordinal) || hold.StartsWith(DurablePrefix, StringComparison.Ordinal);

    private static (Verdict Verdict, string? Cause) Judge(InstanceDurabilityReading? reading, RecordSide side, bool stale) => reading switch
    {
        null => (Verdict.NotNeeded, null),
        _ when stale => (Verdict.Inconclusive, null),
        { WaitConfirmed: true, AppendOnly: true, Reason: null } => (Verdict.Confirmed, null),
        { WaitConfirmed: false } when InstanceDurabilityProbe.SaysWaitFails(reading.Reason) => (Verdict.Failing, DurablePrefix + SideCapabilities.Label(side) + ":" + WaitFailure),
        { AppendOnly: false } when InstanceDurabilityProbe.SaysAppendOnlyFails(reading.Reason) => (Verdict.Failing, DurablePrefix + SideCapabilities.Label(side) + ":" + AppendOnlyFailure),
        _ => (Verdict.Inconclusive, null),
    };

    private static string Failure(RecordSide side, string kind) => FailurePrefix + SideCapabilities.Label(side) + ":" + kind;

    // A new leader that finds its own hold in the state with nothing in memory keeps it as the last failure, the limit or the durable cause, with the quiet time from now.
    private void Adopt(string held, long now)
    {
        if (!IsOwn(held) || _seenOwn is not null || _lastFailure is not null || _limit is not null || _durable is not null || _failures.Count > 0)
        {
            return;
        }

        _quietFrom = now;
        if (held.StartsWith(FailurePrefix, StringComparison.Ordinal))
        {
            _lastFailure = held;
        }
        else if (held.StartsWith(DurablePrefix, StringComparison.Ordinal))
        {
            _durable = held;
        }
        else
        {
            _limit = held;
        }
    }

    // A changed generation is a failover or a restart; a rolled side is one the witness saw go back.
    private string? ObserveFailures(InstancePauseInput input, long now)
    {
        string? failure = null;
        var restarted = false;
        foreach (var side in (ReadOnlySpan<RecordSide>)[RecordSide.Src, RecordSide.Dst])
        {
            var current = side == RecordSide.Src ? input.SrcGeneration : input.DstGeneration;
            var known = _generations[(int)side];
            var changed = current is { } seen && known is { } before && before != seen;
            _generations[(int)side] = current ?? known;
            restarted |= changed;
            if (BeginsFailure(side, changed, input.Rolled.Contains(side)))
            {
                var found = Failure(side, changed ? GenerationFailure : RolledFailure);
                failure ??= found;
                _failures.Enqueue(now);
                _lastFailure = found;
            }
        }

        // A side whose generation could not be read may be failing: that pass is not quiet.
        if (failure is not null || restarted || input.RepairPending || input.SrcGeneration is null || input.DstGeneration is null)
        {
            _quietFrom = now;
        }

        return failure;
    }

    // Each episode of a side counts once, until its hold lifts, and each further change of its generation again. The witness can see the older data before the new generation is read: that first change is the same failover.
    private bool BeginsFailure(RecordSide side, bool changed, bool rolled)
    {
        var before = _episodes[(int)side];
        if (changed)
        {
            _episodes[(int)side] = Episode.Changed;
            return before != Episode.Rolled;
        }

        if (!rolled || before != Episode.None)
        {
            return false;
        }

        _episodes[(int)side] = Episode.Rolled;
        return true;
    }

    // WindowReset: a failure older than the window no longer counts.
    private void PruneFailures(InstanceMovePauseSettings options, long now)
    {
        while (_failures.TryPeek(out var at) && time.GetElapsedTime(at, now) >= options.Window)
        {
            _failures.Dequeue();
        }
    }

    // A failing reading holds at once; the hold lifts only after every needed side confirmed for the quiet time. A reading that learned nothing, or is too old, restarts that time.
    private void ObserveDurability(InstancePauseInput input, InstanceMovePauseSettings options, long now)
    {
        var at = time.GetUtcNow();
        var src = Judge(input.Src, RecordSide.Src, input.Src is { } s && at - s.At > options.ReadingAge);
        var dst = Judge(input.Dst, RecordSide.Dst, input.Dst is { } d && at - d.At > options.ReadingAge);
        if ((src.Cause ?? dst.Cause) is { } failing)
        {
            _durable = failing;
            _confirmedFrom = null;
            return;
        }

        if (src.Verdict is Verdict.Inconclusive || dst.Verdict is Verdict.Inconclusive)
        {
            _confirmedFrom = null;
            return;
        }

        _confirmedFrom ??= now;
        if ((src.Verdict is Verdict.NotNeeded && dst.Verdict is Verdict.NotNeeded) || time.GetElapsedTime(_confirmedFrom.Value, now) >= options.Soak)
        {
            _durable = null;
        }
    }

    // The limit hold stays until an operator resumes, also once its failures left the window.
    private string? Cause(InstancePauseInput input, InstanceMovePauseSettings options, string? failure, long now)
    {
        if (_limit is not null)
        {
            return _limit;
        }

        if (failure is not null)
        {
            return failure;
        }

        if (_failures.Count >= options.FailureLimit)
        {
            return _limit = LimitPrefix + _failures.Count.ToString(CultureInfo.InvariantCulture);
        }

        if (_lastFailure is not null && (input.RepairPending || _quietFrom is not { } quiet || time.GetElapsedTime(quiet, now) < options.Soak))
        {
            return _lastFailure;
        }

        EndFailure();
        return _durable;
    }

    private void EndFailure()
    {
        _lastFailure = null;
        Array.Clear(_episodes);
    }

    private List<StageAlert> Alerts(string held, string? set, bool clear, InstanceMovePauseSettings options, long now)
    {
        var alerts = new List<StageAlert>();
        if (clear || (held.Length == 0 && set is null))
        {
            _heldFrom = null;
            _alerted = false;
            return alerts;
        }

        _heldFrom ??= now;
        if (!_alerted && time.GetElapsedTime(_heldFrom.Value, now) >= options.AlertAfter)
        {
            _alerted = true;
            alerts.Add(new StageAlert(LongHoldAlert, set ?? held));
        }

        return alerts;
    }
}
