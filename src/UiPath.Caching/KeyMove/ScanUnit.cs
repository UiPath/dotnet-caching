using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>One unit of the mover's scan: a primary, or the server on a standalone deployment.</summary>
internal sealed record ScanUnit(string Id, IServer Primary, IServer? Replica)
{
    /// <summary>Every replica the topology names for the primary, connected or not; empty when it names none.</summary>
    public IReadOnlyList<ScanReplica> Replicas { get; init; } = [];

    /// <summary>The server a scan of the unit reads.</summary>
    public IServer ScanServer => Replica is { IsConnected: true } replica ? replica : Primary;

    /// <summary>The replicas to judge: <see cref="Replicas"/>, or <see cref="Replica"/> alone when the unit lists none.</summary>
    public IReadOnlyList<ScanReplica> ReplicasToJudge
    {
        get
        {
            if (Replicas.Count > 0)
            {
                return Replicas;
            }

            return Replica is { } replica ? [new ScanReplica(Id + "/replica", replica)] : [];
        }
    }
}
