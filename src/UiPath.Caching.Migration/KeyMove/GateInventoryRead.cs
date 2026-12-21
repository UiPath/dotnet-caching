namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Which finished scan a gate inventory read accepts.</summary>
/// <param name="Refresh">Whether a scan begun now is needed.</param>
/// <param name="Fence">The identity whose later scan the read waits for.</param>
/// <param name="Held">Whether a finished scan of the other side holds this one.</param>
/// <param name="Allowed">The allowed keys the started move stores; null before the start, when the reader's own settings apply.</param>
/// <param name="DistinctMovable">Whether the read counts the distinct owned data keys, for a percent cap.</param>
/// <param name="NameSamples">Whether the read keeps the smallest leftover names apart from the listing, for a start report that names them.</param>
/// <param name="LeftoversAsBefore">Whether the read classifies a leftover in-place key as a foreign or an invalid key, as before leftovers had a class of their own: the start does so when no cap tolerates them.</param>
internal readonly record struct GateInventoryRead(bool Refresh, string? Fence = null, bool Held = false, InstanceAllowedKeys? Allowed = null, bool DistinctMovable = false, bool LeftoversAsBefore = false, bool NameSamples = false)
{
    /// <summary>What a finished scan must have been read with to answer this request, besides its generation, layout and allowed keys.</summary>
    public (bool DistinctMovable, bool LeftoversAsBefore, bool NameSamples) Shape => (DistinctMovable, LeftoversAsBefore, NameSamples);
}
