using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Logical names for <see cref="InstanceSide.Database"/>, in the local data slot, including the set that witnesses the peer's tokens.</summary>
internal readonly record struct InstanceKeyRecords(CheckedMoveKeys Effect, RedisKey PeerWitnesses);
