namespace UiPath.Caching.KeyMove;

/// <summary>Which finished scan a gate inventory read accepts.</summary>
/// <param name="Refresh">Accept only a fresh scan, else start one.</param>
/// <param name="Fence">When set, accept only a fresh scan begun after this key was first read or after the last renewal.</param>
/// <param name="Held">Accept the finished scan as fresh, since the other side's scan carries the pair on.</param>
internal readonly record struct GateInventoryRead(bool Refresh, string? Fence = null, bool Held = false);
