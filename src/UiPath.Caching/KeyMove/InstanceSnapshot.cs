using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>One atomic read of a copy: the value, its PTTL, its fence and marker, and its evidence.</summary>
internal readonly record struct InstanceSnapshot(RedisValue Value, long Life, RedisValue Fence, RedisValue Marker, WitnessSample Sample);
