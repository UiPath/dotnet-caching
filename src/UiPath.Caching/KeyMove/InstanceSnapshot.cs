using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>One atomic read of a copy: the value, its PTTL, its fence and marker, and its evidence.</summary>
/// <param name="Expiry">When the value expires on the clock of the server that holds it, in Unix milliseconds; -1 for no expiry, -2 when absent or not read.</param>
internal readonly record struct InstanceSnapshot(RedisValue Value, long Life, long Expiry, RedisValue Fence, RedisValue Marker, WitnessSample Sample);
