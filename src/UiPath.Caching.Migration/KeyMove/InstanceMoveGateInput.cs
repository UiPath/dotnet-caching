namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Read-only start gate evidence gathered by the leader. The leader reads the current evidence before each authorization.</summary>
internal sealed record InstanceMoveGateInput(
    StepInput Start,
    InstanceMoveGateSide Source,
    InstanceMoveGateSide Destination,
    IReadOnlyList<string> PriorGroups,
    IReadOnlyList<string> OtherGroups,
    IReadOnlyList<InstanceMoveCacheRequirements> Caches,
    InstanceMoveBroadcast Broadcast,
    InstanceMaintainerPatterns Maintainer,
    bool KeySpacesValid,
    bool PlainWritesDrained,
    TimeProvider Time)
{
    public InstanceMoveGateSettings Settings { get; init; } = new();

    public bool DestinationBarrierAllowsAdmin { get; init; }

    /// <summary>Whether the source now enforces hash slots while its key prefix has no hash tag, so its control records would span slots.</summary>
    public bool SourceControlSplit { get; init; }

    /// <summary>The deployment's bound on how far Redis wall time can fall behind monotonic elapsed time between the TIME sample and EXEC, including a change of destination primary. An absent bound refuses authorization.</summary>
    public TimeSpan? DestinationClockRegressionBound { get; init; }

    public Func<CancellationToken, Task<bool>>? ReadPlainWritesDrained { get; init; }

    public Func<string, StateRecord, CancellationToken, Task<InstanceCanaryEvidence?>>? ReadCanary { get; init; }
}
