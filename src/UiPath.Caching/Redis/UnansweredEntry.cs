namespace UiPath.Caching.Redis;

/// <summary>The store did not answer, so the key may hold a value.</summary>
internal sealed class UnansweredEntry<T>(ICacheEntry<T> miss) : MarkedMiss<T>(miss);
