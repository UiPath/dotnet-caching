using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The waits of one write an instance move refused before any of it landed. Made at the first refusal, so a write that is accepted at once allocates none.</summary>
internal sealed class InstanceWriteWait(IInstanceMoveRuntime runtime, string group, InstanceMoveCacheRequirements cache, TimeProvider clock)
{
    // How often the write runs again under one durable state. A stage change needs one or two; more means records that no state of the node explains.
    private const int MaxReruns = 3;

    private long? _until;
    private string? _state;
    private int _reruns;

    /// <summary>Whether the result proves that nothing landed and that only the state was in the way.</summary>
    public static bool Refused(InstanceWriteResult result) =>
        result is { Outcome: InstanceWriteOutcome.NotSent, Reason: InstanceWriteResult.IdentityChanged or InstanceWriteResult.StatePending };

    /// <summary>Waits until the node acts under a durable state; false when the write is refused for good. The caller gives its unit back first, else it holds back the node's ack of that state.</summary>
    /// <param name="refused">Null when the write was not admitted.</param>
    public async Task<bool> RunsAgainAsync(InstanceWriteResult? refused, CancellationToken cancellationToken)
    {
        if (refused is { Reason: InstanceWriteResult.IdentityChanged })
        {
            RouterTelemetry.CountMove(RouterTelemetry.KeyMoveIdentityRerun, cache.Cache, group);
        }

        // The first catch-up may have reused a state read from before the refusal.
        if (_until is not null)
        {
            await PauseAsync(cancellationToken).ConfigureAwait(false);
        }

        await runtime.CatchUpAsync(group, cancellationToken).ConfigureAwait(false);
        _until ??= clock.GetTimestamp() + (long)(runtime.WriteWait(group).TotalSeconds * clock.TimestampFrequency);
        while (runtime.State(group) is { } state && InstanceWritePrograms.Of(state, cache.NoOrigin, delete: false) != InstanceWriteProgram.Closed)
        {
            if (state.Durable || state.State == KeyMoveStates.Off)
            {
                return Counts(state);
            }

            if (clock.GetTimestamp() >= _until)
            {
                return false;
            }

            await PauseAsync(cancellationToken).ConfigureAwait(false);
            await runtime.CatchUpAsync(group, cancellationToken).ConfigureAwait(false);
        }

        return false;
    }

    private bool Counts(StateRecord state)
    {
        if (_state != state.Id)
        {
            _state = state.Id;
            _reruns = 0;
        }

        return _reruns++ < MaxReruns;
    }

    private Task PauseAsync(CancellationToken cancellationToken) => Task.Delay(InstanceMoveHost.ReadCatchUpReuse, clock, cancellationToken);
}
