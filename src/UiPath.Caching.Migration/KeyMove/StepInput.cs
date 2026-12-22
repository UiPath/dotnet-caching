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

    /// <summary>The text that goes with <see cref="Conflict"/> when the conflict has a known cause and fix; null for a plain one.</summary>
    public string? ConflictDetail { get; init; }
}
