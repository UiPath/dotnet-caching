using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The index entry that a witnessed write records, and the digest key of the set that write extends.</summary>
internal readonly record struct WitnessIndex(RedisKey Key, RedisValue Member, RedisKey? Digest = null);
