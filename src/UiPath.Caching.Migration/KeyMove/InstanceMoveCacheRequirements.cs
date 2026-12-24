namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMoveCacheRequirements(
    string Cache,
    bool Durable = false,
    bool NoOrigin = false,
    bool AtMostOnce = false,
    bool HardExpiry = false,
    bool Sets = false,
    bool Streams = false,
    int MaxHashFields = 0,
    bool AcceptRefill = false)
{
    /// <summary>A lost write is more than a miss: the cache claims, or has no origin and was not said to accept a refill.</summary>
    public bool MustKeep => AtMostOnce || (NoOrigin && !AcceptRefill);

    /// <summary>The cache has no origin and still moves when a failover can lose its entries.</summary>
    public bool RefillAccepted => NoOrigin && !MustKeep;

    /// <summary>A node of an earlier build refuses the cache's writes: it knows no accepted refill, and gives a hash no durable tier.</summary>
    public bool OlderNodeRefusesWrites => RefillAccepted || (MustKeep && MaxHashFields > 0);

    /// <summary>A node of an earlier build reports the cache's hash writes as done without waiting for a replica.</summary>
    public bool OlderNodeSkipsWait => Durable && MaxHashFields > 0;
}
