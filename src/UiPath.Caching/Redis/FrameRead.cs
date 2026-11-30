namespace UiPath.Caching.Redis;

/// <summary>What a read learned from a frame; default for a value that was not framed, except <see cref="LogicalExpiration"/> under an anchored read.</summary>
/// <param name="Windowed">The value was a frame with a window, whatever the verdict.</param>
/// <param name="Observed">The bounds of a frame with a window that an anchored read judged fresh or a stale candidate; default otherwise.</param>
internal readonly record struct FrameRead(bool Framed, bool Windowed, bool ReadAgain, bool Expired, DateTimeOffset? LogicalExpiration, EntryValidators? Validators, ObservedBounds Observed = default);
