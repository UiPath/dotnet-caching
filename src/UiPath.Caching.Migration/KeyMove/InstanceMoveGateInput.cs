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

    /// <summary>The caches of <see cref="OtherGroups"/>. Only one of these can take a key for another group.</summary>
    public IReadOnlySet<string> OtherCaches { get; init; } = new HashSet<string>();

    /// <summary>The name of this node's own entry in the node list of each instance; the start is refused while it is missing from one.</summary>
    public string? OwnNode { get; init; }

    /// <summary>The first operator-allowed key a cache could own or scan, or a library name, which refuses the start; null when every allowed key is one the move can never select.</summary>
    public GateFailure? AllowedKeyRefusal { get; init; }

    /// <summary>The start failure when the fresh nodes of the fleet do not all advertise the leftover caps of this node, an older build that advertises none included while a cap here tolerates leftovers; null when they agree or the move has begun.</summary>
    public GateFailure? LeftoverFleetRefusal { get; init; }

    /// <summary>Whether the node views the start reads last must agree with this node on the leftover caps too, as the fleet check at the start of the step did: a node that restarted with the same id and other caps in between would otherwise pass. Set for a fresh start.</summary>
    public bool CompareLeftoverCaps { get; init; }

    /// <summary>The allowed keys of each side as the start writes them to the move's record, before its transition; no later step reads the settings again. Null for a move that has begun.</summary>
    public (string Source, string Destination)? ApprovedAllowedKeys { get; init; }

    /// <summary>The move's record of the allowed keys, on both instances. With none, a started move has no readable keys, and every gate that needs them refuses.</summary>
    public IInstanceAllowedKeyRecords? AllowedRecords { get; init; }

    /// <summary>Stored replica modes a start compares, and whether writes wait, which copy, close and resume ask; null reads none.</summary>
    public ReplicaRules? ReplicaModes { get; init; }

    public bool DestinationBarrierAllowsAdmin { get; init; }

    /// <summary>Whether the source now enforces hash slots while its key prefix has no hash tag, so its control records would span slots.</summary>
    public bool SourceControlSplit { get; init; }

    /// <summary>The deployment's bound on how far Redis wall time can fall behind monotonic elapsed time between the TIME sample and EXEC, including a change of destination primary. An absent bound refuses authorization.</summary>
    public TimeSpan? DestinationClockRegressionBound { get; init; }

    public Func<CancellationToken, Task<bool>>? ReadPlainWritesDrained { get; init; }

    public Func<string, StateRecord, CancellationToken, Task<InstanceCanaryEvidence?>>? ReadCanary { get; init; }
}
