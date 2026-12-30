using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The write steps the string and hash instance move clients share.</summary>
internal readonly struct InstanceMoveSteps(
    string group, Func<string, string> standardKey, IInstanceMoveRuntime runtime, TimeProvider clock, Func<TimeSpan> settleWithin, Action<string, TimeSpan, AdmittedUnit>? holdAdmission)
{
    public static bool BeforeSweep(InstanceAdmission admission) => admission.State is { State: KeyMoveStates.Done } state && state.Swept != state.Id;

    // After a run that may have landed the write stays unknown whatever refuses the last one, but only a run that may still be on its way keeps its unit.
    public WriteResult Typed(string key, InstanceWriteResult result, InstanceAdmission admission, InstanceWriteWait? wait = null)
    {
        if (result.Outcome != InstanceWriteOutcome.Applied)
        {
            runtime.Writer.Unwritten?.Invoke(result);
        }

        switch (result.Outcome)
        {
            case InstanceWriteOutcome.Applied:
                return WriteOutcome.Committed;
            case InstanceWriteOutcome.Unknown:
                HoldAdmission(key, admission);
                return WriteResult.UnknownWithin(settleWithin());
            default:
                return NotApplied(wait);
        }
    }

    // A write no run of which was left to try. Its runs were answered, so there is no unit to keep, only the key's local copy to hold back when one may have landed.
    public WriteResult Unfinished(InstanceWriteWait? wait)
    {
        runtime.Writer.Unwritten?.Invoke(new InstanceWriteResult(InstanceWriteOutcome.NotSent, wait?.Reason));
        return NotApplied(wait);
    }

    // A command with no identity may land after the node acknowledges the next one, so its unit stays counted for as long as the command can stay in flight.
    public void HoldAdmission(string key, InstanceAdmission admission)
    {
        if (admission.Detach() is not { } unit)
        {
            return;
        }

        var window = settleWithin();
        if (holdAdmission is { } hold)
        {
            hold(key, window, unit);
        }
        else
        {
            PendingMutations.ReleaseAdmissionAsync(unit, clock, clock.After(window)).Forget();
        }
    }

    // The result of a write that failed on a side: never sent when the command could not have left and no step landed before it, else unknown, which keeps the unit counted.
    public WriteResult Unsettled(Exception exception, RecordSide side, string key, InstanceAdmission admission)
    {
        NoteSourceFailure(exception, side);
        if (!BeforeSweep(admission) && MoveScripts.CheckedWriteWasNotSent(exception))
        {
            return WriteOutcome.NotSent;
        }

        HoldAdmission(key, admission);
        return WriteResult.UnknownWithin(settleWithin());
    }

    public void NoteSourceFailure(Exception exception, RecordSide side)
    {
        if (side == RecordSide.Src && exception is RedisConnectionException or TimeoutException)
        {
            runtime.Breaker.Failed();
        }
    }

    // Done before the sweep, a source copy may still be live: it goes first, under the source identity, as a write does. The result of a step that did not land, else null.
    public async ValueTask<WriteResult?> ClearedAsync(InstanceAdmission admission, string key, CancellationToken cancellationToken)
    {
        if (!BeforeSweep(admission))
        {
            return null;
        }

        var stopped = await runtime.Writer.ClearSourceAsync(group, standardKey(key), admission.State, cancellationToken).ConfigureAwait(false);
        return stopped is { } result ? Typed(key, result, admission) : null;
    }

    // A write to the destination waits for a durable state, as a set does; a read of the life does not.
    public PlainTarget? PlainTargetOf(InstanceAdmission admission, string key, CancellationToken cancellationToken, bool reads = false)
    {
        if (cancellationToken.IsCancellationRequested || InstanceWritePrograms.PlainSide(admission.State) is not { } side)
        {
            return null;
        }

        if (side == RecordSide.Dst && !reads && admission.State is { Durable: false })
        {
            return null;
        }

        if (side == RecordSide.Src && !runtime.Breaker.Admits())
        {
            return null;
        }

        var logical = standardKey(key);
        return new PlainTarget(side, runtime.Writer.ScriptsOf(side), runtime.Witness.ScriptsOf(side), runtime.Writer.DataOf(group, logical, side));
    }

    // The life in milliseconds, MoveScripts.NoExpiry for none; null when the deadline has passed, so nothing is written.
    public long? LifetimeOf(DateTimeOffset? deadline)
    {
        if (deadline is not { } at || at == DateTimeOffset.MaxValue)
        {
            return MoveScripts.NoExpiry;
        }

        var left = (long)Math.Ceiling((at - clock.GetUtcNow()).TotalMilliseconds);
        return left > 0 ? left : null;
    }

    // A refresh sets a life; one with no deadline or span, or with a life that is over, is not sent.
    public long? RefreshLifetimeOf(CacheExpiry expiry)
    {
        var life = expiry switch
        {
            { Deadline: { } at } => LifetimeOf(at),
            { Relative: { } span } => (long)Math.Ceiling(span.TotalMilliseconds),
            _ => null,
        };
        return life is > 0 ? life : null;
    }

    private WriteResult NotApplied(InstanceWriteWait? wait) => wait is { Landed: true } ? WriteResult.UnknownWithin(settleWithin()) : WriteOutcome.NotSent;
}
