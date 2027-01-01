namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A side's room for one more write of a key, and on a side without scripts the proven tokens of earlier writes that a write retires once its own effect there is proven.</summary>
internal readonly record struct WitnessRoom(bool HasRoom, RedisValue[] Proven, bool Fenced = false, bool IdentityChanged = false);
