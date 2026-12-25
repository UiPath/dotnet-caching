namespace UiPath.Caching;

/// <summary>What a typed cache read answers: <paramref name="Found"/> is true only for a stored value that is not null.</summary>
public readonly record struct CacheValue<T>(bool Found, T? Value);
