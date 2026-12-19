using Microsoft.Extensions.Hosting;

namespace UiPath.Caching.Migration;

internal sealed record LibraryParts(
    IMigrationCache Store,
    IConnectionState Connection,
    ITopicProvider Topics,
    ICacheEventFactory Events,
    Uri Source,
    Func<TimeSpan> LibrarySettleWithin,
    IReadOnlyList<IHostedService>? Started = null,
    Func<TopicKey, CancellationToken, Task>? ReleaseTopic = null,
    IKeyMovePlane? KeyMove = null,
    ICache? Cache = null,
    bool CacheNullValues = false,
    KeyMoveBinder? Binder = null,
    MoveTargets? Movers = null,
    IMigrationHashCache? HashStore = null,
    IHashCache? HashCache = null,
    ISharedHashTier? HashTier = null,
    DryRunService? DryRuns = null,
    IVersionSweep? Sweep = null,
    bool UsesSourceEnvelope = false,
    ITopicKeyStrategy? DirectTopics = null)
{
    public Func<string, IInstanceMoveRuntime?>? InstanceMoves { get; init; }

    /// <summary>Lets the instance move's stream holds go again; run once the start is given up after the library armed them.</summary>
    public Action? DisarmHolds { get; init; }

    /// <summary>Gives the destination transport of an instance move group, or null for none; without it the group's caches publish and listen on the source alone.</summary>
    public Func<string, InstanceTransport?>? InstanceTransports { get; init; }

    public IReadOnlyList<IHostedService> Started { get; } = Started ?? [];

    public Func<TopicKey, CancellationToken, Task> ReleaseTopicAsync { get; } = ReleaseTopic ?? ((_, _) => Task.CompletedTask);
}
