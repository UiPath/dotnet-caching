namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The condition of a retried write: it lands only while the fence holds what the first attempt set or the token seen just before it, or, with <paramref name="AllowAbsent"/>, while no fence is held at all.</summary>
internal readonly record struct FenceRetry(string? Observed, bool AllowAbsent = false);