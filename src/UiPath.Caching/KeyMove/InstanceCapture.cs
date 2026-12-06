using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The fence an instance promotion holds, or the marker that sent it to the cleanup, and the publishing server's clock at CAP.</summary>
internal readonly record struct InstanceCapture(long Code, RedisValue Fence, RedisValue Marker, long CapturedAt);
