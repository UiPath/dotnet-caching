using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Where the masters and slots are, and the dedicated connection to a master; a seam so a test can change the slot map between two readings.</summary>
internal interface IStateTopology
{
    Task<ClusterLayout> ReadLayoutAsync(CancellationToken cancellationToken);

    /// <summary>Reads the instance slot map from Redis, with an authoritative replica node list when requested.</summary>
    Task<ClusterLayout> ReadInstanceLayoutAsync(CancellationToken cancellationToken, bool includeReplicaNodeList = false);

    /// <summary>The replicas connected to the master now, and its eviction policy where the connection can read it.</summary>
    Task<MasterProbe> ProbeAsync(EndPoint master, CancellationToken cancellationToken);

    Task<IMasterChannel> OpenAsync(EndPoint master, CancellationToken cancellationToken);

    /// <summary>The master's clock against this node's; null where the topology cannot read it.</summary>
    Task<ClockReading?> ClockAsync(EndPoint master, CancellationToken cancellationToken) => Task.FromResult<ClockReading?>(null);
}
