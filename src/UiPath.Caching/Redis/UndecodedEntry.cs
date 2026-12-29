namespace UiPath.Caching.Redis;

/// <summary>The store answered with a hash that does not deserialize. Not an <see cref="UnreadableEntry{T}"/>, which a layered fill replaces.</summary>
internal sealed class UndecodedEntry<T>(ICacheEntry<T> miss) : MarkedMiss<T>(miss);
