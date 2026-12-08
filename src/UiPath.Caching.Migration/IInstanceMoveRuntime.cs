using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>
/// What an instance move group gives a cache: its adopted state, and the witness, writer and breaker that run its reads and writes.
/// The producer must give the witness and the writer a multiplexer each per instance, so the effects and their replica WAIT never queue the reads of the cache; the client refuses a runtime where they share one.
/// </summary>
internal interface IInstanceMoveRuntime
{
    InstanceWitness Witness { get; }

    InstanceWriter Writer { get; }

    InstanceSourceBreaker Breaker { get; }

    /// <summary>The state the node has adopted for the group, from memory with no I/O; null when it is not known.</summary>
    StateRecord? State(string group);

    /// <summary>
    /// The adopted state with a unit counted in the epoch gate, which the caller disposes when its operation ends; null when no state is known or the node has no identity.
    /// The unit is counted before the state is read, so a move that starts afterwards waits for the operation. <see cref="InstanceAdmission.Enter"/> does it.
    /// </summary>
    InstanceAdmission? Admit(string group);
}
