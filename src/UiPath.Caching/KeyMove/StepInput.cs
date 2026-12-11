namespace UiPath.Caching.KeyMove;

/// <summary>Everything the step logic reads for one group at one instant; the expensive reads are lazy and asked for only when a step is otherwise ready.</summary>
/// <param name="ViewStable">How long the advertised membership and freshness has been unchanged.</param>
/// <param name="DurZeroFor">How long the stored identity has shown <c>dur=0</c>; null when it is durable.</param>
/// <param name="SetResidue">What one side of the group's set caches holds, or null while its count runs; null when the group has none.</param>
/// <param name="Conflict">The reconciliation verdict (<c>identity_conflict</c>, <c>commit_mismatch</c>) or null.</param>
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
}
