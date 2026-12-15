using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The identity the control records last refused a client's reads under, and the group's check of whether they took the identity of the node's pending state.</summary>
internal sealed class InstanceRefusedReads(InstanceCommitCheck commits)
{
    private StateRecord? _under;

    /// <summary>Notes a refusal; one under the committed form of the pending state is not kept, as the controls are checked again.</summary>
    public void Refused(StateRecord under, StateRecord? state)
    {
        if (state is { Durable: false } && Same(under, state))
        {
            commits.Refused(under);
            return;
        }

        Volatile.Write(ref _under, under);
    }

    /// <summary>The state a read admitted under <paramref name="admitted"/> runs under: the committed form of the pending state, once the controls hold its identity.</summary>
    public StateRecord ReadUnder(StateRecord? state, StateRecord admitted) =>
        commits.CommittedFor(state) is { } committed && Same(InstanceAdmission.ReadState(state), admitted) ? committed : admitted;

    /// <summary>True while a read of the pending state could only be refused again: the records refused the identity it reads under.</summary>
    public bool Holds(StateRecord? state) =>
        Volatile.Read(ref _under) is { } under && state is { Durable: false } && Same(commits.CommittedFor(state) ?? InstanceAdmission.ReadState(state), under);

    /// <summary>After a refused read: checks whether the controls took the pending identity, and catches the node up when they did not.</summary>
    public async Task CatchUpAsync(IInstanceMoveRuntime runtime, string group, string logical, CancellationToken cancellationToken)
    {
        if (await commits.SeenAsync(runtime, group, logical).ConfigureAwait(false))
        {
            return;
        }

        await runtime.CatchUpAsync(group, cancellationToken).ConfigureAwait(false);
        await commits.SeenAsync(runtime, group, logical).ConfigureAwait(false);
    }

    private static bool Same(StateRecord? state, StateRecord? other) => state is not null && other is not null && state.Ep == other.Ep && state.Id == other.Id;
}
