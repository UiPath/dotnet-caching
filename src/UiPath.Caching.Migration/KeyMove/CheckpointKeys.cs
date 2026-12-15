namespace UiPath.Caching.Migration.KeyMove;

internal readonly record struct CheckpointKeys(RedisKey Control, RedisKey Tokens, RedisKey PeerWitnesses, RedisKey Retired = default);
