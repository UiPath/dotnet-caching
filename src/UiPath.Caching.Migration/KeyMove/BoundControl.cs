namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The committed Dst control that a recovery's DURABLE write checks in the same operation.</summary>
internal sealed record BoundControl(RedisKey Key, long Epoch, string Stage, string Direction, int NPop);
