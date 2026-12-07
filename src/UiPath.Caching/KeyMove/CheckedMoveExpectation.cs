using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The control identity and snapshots a checked string effect depends on. Null values represent absent keys.</summary>
/// <param name="Tokens">The size the token set must still have, so an effect that left the value as it was still refuses this one; null compares no size.</param>
internal readonly record struct CheckedMoveExpectation(string Id, RedisValue Fence, RedisValue Data, RedisValue Marker, long? Tokens = null);
