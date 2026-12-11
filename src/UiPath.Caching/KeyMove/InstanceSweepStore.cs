using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Where and under which lease the sweeper stores <c>lswept</c>.</summary>
internal sealed record InstanceSweepStore(MoveScripts Scripts, RedisKey State, LeaseFence? Fence, Func<bool> HoldsLease, Action<string, string>? Report = null);
