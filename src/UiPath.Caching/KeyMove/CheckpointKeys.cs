using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <param name="Retired">Holds the control id once retirement began, in the slot of the sets.</param>
internal readonly record struct CheckpointKeys(RedisKey Control, RedisKey Tokens, RedisKey PeerWitnesses, RedisKey Retired = default);
