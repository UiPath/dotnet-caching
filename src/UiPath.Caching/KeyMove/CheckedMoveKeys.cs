using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Same-slot keys for a checked string effect, including the witness protocol's local token set.</summary>
internal readonly record struct CheckedMoveKeys(RedisKey Control, RedisKey Fence, RedisKey Data, RedisKey Marker, RedisKey Tokens);
