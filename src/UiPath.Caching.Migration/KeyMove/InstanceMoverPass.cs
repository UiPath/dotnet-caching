namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What one pass did.</summary>
internal sealed record InstanceMoverPass(bool Confirming, bool Counted, int Restarts, long Moved, long Failed, long Differs = 0, long HashRefused = 0);
