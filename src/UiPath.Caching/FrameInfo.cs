namespace UiPath.Caching;

/// <summary>An entry frame split off stored bytes: the inner value, and the frame expiration and stale window, both null for a frame without a window.</summary>
internal readonly record struct FrameInfo(byte[] Inner, DateTimeOffset? Expiration, TimeSpan? Window, DateTimeOffset? PhysicalUntil = null);
