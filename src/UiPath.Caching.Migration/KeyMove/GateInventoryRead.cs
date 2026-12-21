namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Which finished scan a gate inventory read accepts.</summary>
/// <param name="Refresh">Whether a scan begun now is needed.</param>
/// <param name="Fence">The identity whose later scan the read waits for.</param>
/// <param name="Held">Whether a finished scan of the other side holds this one.</param>
/// <param name="Allowed">The allowed keys the started move stores; null before the start, when the reader's own settings apply.</param>
/// <param name="DistinctMovable">Whether the read counts the distinct owned data keys, for a percent cap.</param>
internal readonly record struct GateInventoryRead(bool Refresh, string? Fence = null, bool Held = false, InstanceAllowedKeys? Allowed = null, bool DistinctMovable = false);
