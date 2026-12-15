namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The condition of a retried Dst-side hash write: it lands only while the fence holds what the first attempt set or the token seen just before it.</summary>
internal readonly record struct FenceRetry(string? Observed);
