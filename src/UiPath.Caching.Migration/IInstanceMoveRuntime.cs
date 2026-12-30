using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration;

/// <summary>What an instance move group gives a cache: its adopted state, and the witness, writer and breaker, each with its own multiplexer per instance so a replica WAIT never queues a read.</summary>
internal interface IInstanceMoveRuntime
{
    InstanceWitness Witness { get; }

    InstanceWriter Writer { get; }

    InstanceSourceBreaker Breaker { get; }

    /// <summary>The time the writes of a group have left behind an exit fence.</summary>
    InstanceFenceClock Fences { get; }

    /// <summary>The timings and hooks of a promotion a client runs before a field write, as the mover's own.</summary>
    InstancePromotionOptions Promotion { get; }

    /// <summary>The state the node has adopted for the group, from memory with no I/O; null when it is not known. An absent record the rules follow stands for Off or the last Off or Done.</summary>
    StateRecord? State(string group);

    /// <summary>True while the node has not read the group's state, so a read may catch up once.</summary>
    bool Unanswered(string group);

    /// <summary>The adopted state with a unit counted in the epoch gate before the state is read, which the caller disposes; null when no state is known or the node has no identity.</summary>
    InstanceAdmission? Admit(string group);

    /// <summary>As <see cref="Admit"/> for a read, which runs under <see cref="InstanceAdmission.ReadState"/>.</summary>
    InstanceAdmission? AdmitRead(string group);

    /// <summary>The check, shared by the group's reads on this node, of whether the control records took the identity of the node's pending state.</summary>
    InstanceCommitCheck CommitCheck(string group);

    /// <summary>Moves the gate to the identity the node acts under and, when it already showed it, reads the group's state first; for a call that found the node behind the move.</summary>
    Task CatchUpAsync(string group, CancellationToken cancellationToken);

    /// <summary>How long a refused write may wait for the group's state to be durable; less the longer the state has been pending.</summary>
    TimeSpan WriteWait(string group);

    /// <summary>Whether the latest sample of the group's control records on both instances shows the move with this id in one state; false until a sample says so, and again once it is too old.</summary>
    bool ControlsAgree(string group, string id);

    /// <summary>The database, scripts and names of one instance, for a set cache that drains between them; the source database is the view under the connector prefix.</summary>
    KeyMoveData DataOf(RecordSide side);
}
