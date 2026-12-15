namespace UiPath.Caching.Migration.KeyMove;

internal interface IMoverStatus
{
    /// <summary>Returns null until a pass finishes, using standard keys as the source during reversal.</summary>
    Task<DrainReport?> DrainAsync(string group, StateRecord state, CancellationToken cancellationToken);

    /// <summary>The current residue on the masters; null while no inventory of this state has finished.</summary>
    Task<IReadOnlyDictionary<string, long>?> ResidueInventoryAsync(string group, StateRecord state, CancellationToken cancellationToken);
}
