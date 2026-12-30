using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The state an operation of an instance move group runs under, with the unit that holds the epoch gate until the operation ends.</summary>
internal sealed class InstanceAdmission : IDisposable
{
    private const int Attempts = 3;

    private AdmittedUnit? _unit;

    private InstanceAdmission(StateRecord state, AdmittedUnit unit)
    {
        State = state;
        _unit = unit;
    }

    public StateRecord State { get; }

    /// <summary>Gives the unit to the caller, which then ends it; <see cref="Dispose"/> no longer does. Null when it was already given away.</summary>
    public AdmittedUnit? Detach() => Interlocked.Exchange(ref _unit, null);

    public void Dispose() => Detach()?.Dispose();

    /// <summary>Counts the unit before the state is read, as the key move client does, so a move that starts afterwards drains the operation.</summary>
    /// <returns>Null while the node has no identity or no state; a unit that holds another identity than the state it then reads is given back and admitted again.</returns>
    internal static InstanceAdmission? Enter(EpochGate gate, Func<string, StateRecord?> state, string group, string pendingId = "")
    {
        for (var attempt = 0; attempt < Attempts; attempt++)
        {
            if (state(group) is not { } seen)
            {
                return null;
            }

            var unit = seen.State == KeyMoveStates.Off ? gate.EnterIdle(group, pendingId) : gate.Enter(group);
            if (unit is null)
            {
                return null;
            }

            if (state(group) is { } held && Holds(unit, seen, held))
            {
                return new InstanceAdmission(held, unit);
            }

            unit.Dispose();
        }

        return null;
    }

    /// <summary>Admits a read under <see cref="ReadState"/> of <paramref name="state"/>.</summary>
    internal static InstanceAdmission? EnterRead(EpochGate gate, Func<string, StateRecord?> state, string group) =>
        Enter(gate, name => ReadState(state(name)), group, state(group) is { Durable: false } pending ? pending.Id : string.Empty);

    /// <summary>The state a read runs under: until its control records commit, a pending state's data belongs to the durable state it leaves, and once they commit the witness refuses a read under that one.</summary>
    /// <remarks>A pending Off is read under itself, where its writes go.</remarks>
    internal static StateRecord? ReadState(StateRecord? state) =>
        state is { Durable: false } pending && pending.State != KeyMoveStates.Off && InstanceGateApproval.PreviousState(pending) is { } previous ? previous : state;

    private static bool Holds(AdmittedUnit unit, StateRecord seen, StateRecord held) =>
        (held.State == KeyMoveStates.Off) == (seen.State == KeyMoveStates.Off) && (held.State == KeyMoveStates.Off || (unit.Ep == held.Ep && unit.Id == held.Id));
}
