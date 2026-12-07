using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Logical names for <see cref="InstanceSide.Database"/>, in the local data slot, including the set that witnesses the peer's tokens and the digests that summarize both sets.</summary>
internal readonly record struct InstanceKeyRecords(CheckedMoveKeys Effect, RedisKey PeerWitnesses, RedisKey TokenDigest = default, RedisKey PeerDigest = default, RedisKey Proven = default);
