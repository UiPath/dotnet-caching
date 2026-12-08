using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Where and under which lease the sweeper stores <c>lswept</c>.</summary>
/// <param name="Scripts">The scripts of the destination, which holds the state.</param>
/// <param name="State">The group's state hash on the destination.</param>
/// <param name="Fence">The leader's fence; the write is refused once the lease is another node's.</param>
/// <param name="HoldsLease">Checked between the steps of the witness pass.</param>
/// <param name="Report">Receives the sweeper's alerts as a kind and a detail.</param>
internal sealed record InstanceSweepStore(MoveScripts Scripts, RedisKey State, LeaseFence? Fence, Func<bool> HoldsLease, Action<string, string>? Report = null);
