namespace UiPath.Caching.Redis;

/// <summary>The key holds something that this cache cannot read.</summary>
internal sealed class UnreadableEntry<T>(ICacheEntry<T> miss) : MarkedMiss<T>(miss);
