using System.Globalization;

namespace UiPath.Caching.KeyMove;

/// <summary>
/// The proof that the moving side holds no key left to move: a clean confirming pass that moved nothing, after a clean pass, both begun after every
/// node acknowledged the copying state. In the done state it is the proof of the sweep: the source holds no L left to delete.
/// </summary>
/// <param name="Generations">The generation pair read at the start and again at the end of the confirming pass: the same both times.</param>
/// <param name="Restarts">How often the confirming pass behind it started again from the first primary.</param>
/// <remarks>The state record names no group, so <see cref="IsCurrent"/> cannot compare it: the gate holds the certificate of its own group's mover.</remarks>
internal sealed record InstanceDrainCertificate(string Group, string StateId, long MoveId, string Direction, string ScanPlan, GenerationPair Generations, int Restarts)
{
    /// <summary>The identity the certificate rests on, for the gate's record.</summary>
    public string Evidence => string.Create(
        CultureInfo.InvariantCulture,
        $"{Group}|{StateId}|{MoveId}|{Direction}|{ScanPlan}|{Generations.Src.RunId}:{Generations.Src.ReplicationId}|{Generations.Dst.RunId}:{Generations.Dst.ReplicationId}");

    /// <summary>Whether the certificate still holds for this state, the instances as they are now and the scan plan in force.</summary>
    public bool IsCurrent(StateRecord state, GenerationPair generations, string scanPlan) =>
        state is { Durable: true, State: KeyMoveStates.Copying or KeyMoveStates.Done }
        && state.Id == StateId
        && state.MoveId == MoveId
        && state.Direction == Direction
        && state.AllAck == state.Id
        && scanPlan == ScanPlan
        && generations == Generations;
}
