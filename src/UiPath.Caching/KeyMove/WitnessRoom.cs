using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>A side's room for one more write of a key, and the proven tokens of earlier writes that a write retires once its own effect there is proven.</summary>
internal readonly record struct WitnessRoom(bool HasRoom, RedisValue[] Proven, bool Fenced = false, bool IdentityChanged = false);
