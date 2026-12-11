namespace UiPath.Caching.Redis;

/// <summary>What a read learned from a frame; default for a value that was not framed, except <see cref="LogicalExpiration"/> under an anchored read.</summary>
internal readonly record struct FrameRead(bool Framed, bool Windowed, bool ReadAgain, bool Expired, DateTimeOffset? LogicalExpiration, EntryValidators? Validators, ObservedBounds Observed = default);
