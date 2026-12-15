namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Which finished scan a gate inventory read accepts.</summary>
internal readonly record struct GateInventoryRead(bool Refresh, string? Fence = null, bool Held = false);
