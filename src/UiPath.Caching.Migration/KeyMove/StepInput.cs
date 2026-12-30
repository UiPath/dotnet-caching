namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Everything the step logic reads for one group at one instant; the expensive reads are lazy and asked for only when a step is otherwise ready.</summary>
internal sealed record StepInput(
    string Group,
    StateRecord State,
    IReadOnlyList<NodeAdvert> Fresh,
    IReadOnlyList<NodeAdvert> Advertised,
    FlagVerdict Flag,
    TimeSpan ViewStable,
    DateTimeOffset Now,
    TimeSpan? DurZeroFor,
    string? Conflict,
    string? OwnScope,
    TimeSpan StaleAfter,
    IGroupFacts Facts,
    Func<bool, Task<PreflightResult>> Preflight,
    Func<Task<StandardCount?>> StandardInventory,
    Func<Task<DrainReport?>> Drain,
    Func<Task<IReadOnlyDictionary<string, long>?>> ResidueInventory,
    Func<Task<RetireVerdict>> Retire,
    Func<string, Task<SetResidue?>>? SetResidue = null)
{
    /// <summary>The first stream of the group not yet retired on its drained side, and why; null once all are, or when the group retires none.</summary>
    public Func<Task<string?>>? StreamsLeft { get; init; }

    /// <summary>The first unfinished group that goes before this one in an instance move, as the gate failure the start waits on; null when each is finished. Null for a group with no order.</summary>
    public Func<Task<GateFailure?>>? EarlierGroup { get; init; }

    /// <summary>The source node list of an instance move group, read on this pass; null when the group reads none or the read failed. <see cref="Advertised"/> is the destination's.</summary>
    public IReadOnlyList<NodeAdvert>? SourceAdvertised { get; init; }

    /// <summary>The failover evidence a start would write; null leaves it unchecked.</summary>
    public StartEvidence? Evidence { get; init; }

    /// <summary>The text that goes with <see cref="Conflict"/> when the conflict has a known cause and fix; null for a plain one.</summary>
    public string? ConflictDetail { get; init; }

    /// <summary>Whether an attempt of this leader left the pending transition only for gate evidence it lacked, and no scan of the gate runs any more.</summary>
    public bool RetriesOwnTransition { get; init; }

    /// <summary>Why a side's view cannot count its stable time because it holds other nodes than the planner's read, such as <c>differs_from_dst</c>; null when it holds the same.</summary>
    public string? ViewDiffers { get; init; }
}
