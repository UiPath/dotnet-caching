using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The waits of one write a stage change of an instance move stopped. Made when that first happens, which starts its time, so a write that is accepted at once allocates none.</summary>
internal sealed class InstanceWriteWait(IInstanceMoveRuntime runtime, string group, InstanceMoveCacheRequirements cache, TimeProvider clock)
{
    // How often the write runs again under one durable state. A stage change needs one or two; more means records that no state of the node explains.
    private const int MaxReruns = 3;

    private long _until = After(clock, runtime.Fences.Limit);
    private bool _waited;
    private string? _ran;
    private string? _state;
    private int _reruns;

    /// <summary>Whether a step of an earlier run may have landed, so the write can no longer end as not sent.</summary>
    public bool Landed { get; private set; }

    /// <summary>What stopped the last run; null when it was not admitted.</summary>
    public string? Reason { get; private set; }

    private bool Over => clock.GetTimestamp() >= _until;

    /// <summary>Whether only the state was in the way. The server answered each command of the run, so none is on its way, whether the run ends not sent or unknown.</summary>
    public static bool Stopped(InstanceWriteResult result) =>
        result is { Outcome: InstanceWriteOutcome.NotSent or InstanceWriteOutcome.Unknown, Reason: InstanceWriteResult.IdentityChanged or InstanceWriteResult.StatePending or InstanceWriteResult.ExitFenced };

    /// <summary>Waits until the node acts under a state the write can run in; false when its time is over or the state closes it. The caller gives its unit back first, else it holds back the node's ack of that state.</summary>
    /// <param name="stopped">Null when the write was not admitted.</param>
    /// <param name="under">The state the write ran under, if any.</param>
    /// <param name="cancellationToken">The caller's token.</param>
    public async Task<bool> RunsAgainAsync(InstanceWriteResult? stopped, StateRecord? under, CancellationToken cancellationToken)
    {
        Reason = stopped?.Reason;
        Landed |= stopped is { Outcome: InstanceWriteOutcome.Unknown };
        if (stopped is { Reason: InstanceWriteResult.IdentityChanged })
        {
            RouterTelemetry.CountMove(RouterTelemetry.KeyMoveIdentityRerun, cache.Cache, group);
        }

        var fenced = stopped is { Reason: InstanceWriteResult.ExitFenced } ? under?.Id : null;
        if (fenced is not null)
        {
            _until = Math.Min(_until, After(clock, runtime.Fences.Left(group, fenced)));
        }

        // A run under a pending state sent nothing, and that state keeps its id when it turns durable.
        if (stopped is not { Reason: InstanceWriteResult.StatePending })
        {
            _ran = under?.Id ?? _ran;
        }

        // The first catch-up may have reused a state read from before the refusal.
        var paused = _waited;
        if (paused && Over)
        {
            return false;
        }

        if (paused)
        {
            await PauseAsync(cancellationToken).ConfigureAwait(false);
        }

        await CatchUpAsync(cancellationToken).ConfigureAwait(false);
        if (!_waited)
        {
            _waited = true;
            _until = Math.Min(_until, After(clock, runtime.WriteWait(group)));
        }

        while (runtime.State(group) is { } state && InstanceWritePrograms.Of(state, cache.NoOrigin, delete: false) != InstanceWriteProgram.Closed)
        {
            if ((state.Id == fenced ? Fenced(paused) : Durable(state)) is { } runs)
            {
                return runs;
            }

            await PauseAsync(cancellationToken).ConfigureAwait(false);
            await CatchUpAsync(cancellationToken).ConfigureAwait(false);
            paused = true;
        }

        return false;
    }

    private static long After(TimeProvider clock, TimeSpan time) => clock.GetTimestamp() + (long)(time.TotalSeconds * clock.TimestampFrequency);

    // The state keeps its id while the fence is up, and only a run shows that the fence is gone, so there is one a poll.
    private bool? Fenced(bool paused)
    {
        if (Over)
        {
            return false;
        }

        return paused ? true : null;
    }

    private bool? Durable(StateRecord state)
    {
        if (!state.Durable && state.State != KeyMoveStates.Off)
        {
            return Over ? false : null;
        }

        // At the limit only a state it has not run under yet gets a run, for the one that turned durable in the same moment.
        if (Over && state.Id == _ran)
        {
            return false;
        }

        if (_state != state.Id)
        {
            _state = state.Id;
            _reruns = 0;
        }

        return _reruns++ < MaxReruns;
    }

    // Only this write stops waiting for a read that does not answer: the read goes on for the others that share it.
    private async Task CatchUpAsync(CancellationToken cancellationToken)
    {
        var left = clock.GetElapsedTime(clock.GetTimestamp(), _until);
        try
        {
            await runtime.CatchUpAsync(group, cancellationToken).WaitAsync(left > TimeSpan.Zero ? left : TimeSpan.Zero, clock, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException) when (Over)
        {
            // The state the node holds decides.
        }
    }

    private Task PauseAsync(CancellationToken cancellationToken) => Task.Delay(InstanceMoveHost.ReadCatchUpReuse, clock, cancellationToken);
}
