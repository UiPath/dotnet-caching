namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One master inventory of the source side of a move.</summary>
internal sealed record InventoryResult(IReadOnlyDictionary<string, long> Residue, long Movable, long? Canary, long Ambiguous = 0, long InvalidMapping = 0, long Droppable = 0, long ExpectedUnmapped = 0, long Blocking = 0, long DeadVersion = 0)
{
    internal long UnconfirmedVersions { get; init; }

    internal long ObsoleteStandardKeys { get; init; }

    internal VersionEvidence? VersionEvidence { get; init; }
}
