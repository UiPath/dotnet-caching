using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>
/// Whether the control records of a group took the identity of the node's pending state, for every read of the group on this node, one check at a time.
/// The destination control takes a new identity first, at the control sync before the commit marker, and the source control after it, so a read that reads both copies waits for both.
/// A negative answer is checked again after <see cref="InstanceMoveHost.ReadCatchUpReuse"/>; a positive one for a read of one copy is checked again once a state read leaves the node on the same pending state.
/// </summary>
internal sealed class InstanceCommitCheck(TimeProvider time, Func<long> stateReads)
{
    private Check? _check;

    /// <summary>The committed form of a pending state whose identity the controls hold; null otherwise.</summary>
    public StateRecord? CommittedFor(StateRecord? state) =>
        state is { Durable: false } && Volatile.Read(ref _check) is { } check && Same(check.Pending, state) && Holds(check) && !Stale(check)
            ? check.Answer.Result
            : null;

    /// <summary>Checks the controls for the node's pending state unless an answer for it still stands; true when they hold its identity.</summary>
    public async Task<bool> SeenAsync(IInstanceMoveRuntime runtime, string group, string logical)
    {
        if (runtime.State(group) is not { Durable: false } pending)
        {
            return false;
        }

        while (true)
        {
            var current = Volatile.Read(ref _check);
            if (current is not null && Same(current.Pending, pending) && !Stale(current))
            {
                return await current.Answer.ConfigureAwait(false) is not null;
            }

            var answer = new TaskCompletionSource<StateRecord?>(TaskCreationOptions.RunContinuationsAsynchronously);
            var next = new Check(pending, ReadsBothCopies(pending), time.GetTimestamp(), stateReads(), answer.Task);
            if (!ReferenceEquals(Interlocked.CompareExchange(ref _check, next, current), current))
            {
                continue;
            }

            try
            {
                answer.SetResult(await ControlsHoldAsync(runtime, group, logical, next).ConfigureAwait(false) ? pending with { Durable = true } : null);
            }
            catch (Exception ex)
            {
                answer.SetException(ex);
            }

            return await answer.Task.ConfigureAwait(false) is not null;
        }
    }

    /// <summary>After a read under the committed form was refused: the answer no longer stands, and is checked again after the reuse window.</summary>
    public void Refused(StateRecord committed)
    {
        if (Volatile.Read(ref _check) is { } check && Same(check.Pending, committed) && Holds(check))
        {
            var dropped = new Check(check.Pending, check.TwoCopy, time.GetTimestamp(), stateReads(), Task.FromResult<StateRecord?>(null));
            Interlocked.CompareExchange(ref _check, dropped, check);
        }
    }

    // As the clients read a state: both copies while copying and on the way back.
    private static bool ReadsBothCopies(StateRecord state) =>
        state.State != KeyMoveStates.Off && (state.Direction == MoverPasses.Reverse || state.State is KeyMoveStates.Copying or KeyMoveStates.Copied);

    private static bool Same(StateRecord? state, StateRecord? other) => state is not null && other is not null && state.Ep == other.Ep && state.Id == other.Id;

    private static bool Holds(Check check) => check.Answer.IsCompletedSuccessfully && check.Answer.Result is not null;

    private static async Task<bool> ControlsHoldAsync(IInstanceMoveRuntime runtime, string group, string logical, Check check)
    {
        var id = check.Pending.Id;
        if (!await runtime.Witness.ControlHoldsAsync(RecordSide.Dst, group, logical, id).ConfigureAwait(false))
        {
            return false;
        }

        return !check.TwoCopy || await runtime.Witness.ControlHoldsAsync(RecordSide.Src, group, logical, id).ConfigureAwait(false);
    }

    // A running check stands; a positive one stands for two copies, whose reads check both controls, and for one copy until the node reads the state again.
    private bool Stale(Check check)
    {
        if (!check.Answer.IsCompleted)
        {
            return false;
        }

        return Holds(check) ? !check.TwoCopy && stateReads() != check.Reads : time.GetElapsedTime(check.At) >= InstanceMoveHost.ReadCatchUpReuse;
    }

    private sealed record Check(StateRecord Pending, bool TwoCopy, long At, long Reads, Task<StateRecord?> Answer);
}
