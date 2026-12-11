using StackExchange.Redis;

namespace UiPath.Caching.Migration;

/// <summary>A key whose capture answered with a live supersession marker (CAP -4).</summary>
internal sealed record SupersededKey(string Group, string CacheId, string Key, RedisValue Marker, string Identity);
