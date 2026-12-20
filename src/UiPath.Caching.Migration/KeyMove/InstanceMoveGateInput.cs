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

    /// <summary>The first operator-allowed key a cache could own or scan, or a library name, which refuses the start; null when every allowed key is one the move can never select.</summary>
    public GateFailure? AllowedKeyRefusal { get; init; }

    /// <summary>The allowed keys of each side as the start stores them in the move's state record; the start writes them with its transition, and no later step reads the settings again.</summary>
    public (string Source, string Destination)? ApprovedAllowedKeys { get; init; }

    public bool DestinationBarrierAllowsAdmin { get; init; }

    /// <summary>Whether the source now enforces hash slots while its key prefix has no hash tag, so its control records would span slots.</summary>
    public bool SourceControlSplit { get; init; }

    /// <summary>The deployment's bound on how far Redis wall time can fall behind monotonic elapsed time between the TIME sample and EXEC, including a change of destination primary. An absent bound refuses authorization.</summary>
    public TimeSpan? DestinationClockRegressionBound { get; init; }

    public Func<CancellationToken, Task<bool>>? ReadPlainWritesDrained { get; init; }

    public Func<string, StateRecord, CancellationToken, Task<InstanceCanaryEvidence?>>? ReadCanary { get; init; }

    /// <summary>The library cache definitions of every group of the move, which must keep their keyspaces apart across groups too.</summary>
    public IReadOnlyList<(string Cache, LibraryKeyspace Keyspace)> LibraryKeyspaces { get; init; } = [];

    /// <summary>The caches of the other groups of the move: a residue key one of them owns is theirs to count, not an unknown owner of this group's close.</summary>
    public IReadOnlyCollection<string> OtherGroupCaches { get; init; } = [];
}
