namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The condition of a retried write: it lands only while the fence holds what the first attempt set or the token seen just before it. A fence that is absent never lets it land, since it may have expired or been evicted.</summary>
internal readonly record struct FenceRetry(string? Observed);
