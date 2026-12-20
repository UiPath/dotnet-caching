using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The proof that the moving side holds no key left to move: a clean confirming pass that moved nothing, after a clean pass, both begun after every node acknowledged the copying state. In the done state it proves the sweep: the source holds no in-place key left to delete.</summary>
internal sealed record InstanceDrainCertificate(string Group, string StateId, long MoveId, string Direction, string ScanPlan, string AllowedSignature, GenerationPair Generations, int Restarts)
{
    /// <summary>The identity the certificate rests on, for the gate's record.</summary>
    public string Evidence => string.Create(
        CultureInfo.InvariantCulture,
        $"{Group}|{StateId}|{MoveId}|{Direction}|{ScanPlan}|{Generations.Src.RunId}:{Generations.Src.ReplicationId}|{Generations.Dst.RunId}:{Generations.Dst.ReplicationId}");

    /// <summary>Whether the certificate still holds for this state, the instances as they are now, the scan plan in force and the signature of the allowed keys the move's record holds now; a record that no longer reads (a null signature) never matches.</summary>
    public bool IsCurrent(StateRecord state, GenerationPair generations, string scanPlan, string? allowedSignature) =>
        state is { Durable: true, State: KeyMoveStates.Copying or KeyMoveStates.Done }
        && state.Id == StateId
        && state.MoveId == MoveId
        && state.Direction == Direction
        && state.AllAck == state.Id
        && scanPlan == ScanPlan
        && allowedSignature is not null && allowedSignature == AllowedSignature
        && generations == Generations;
}
