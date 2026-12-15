namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The pace of an instance mover on the node's clock; a wait is taken in slices of <paramref name="Slice"/>, so a reload of the rate moves its end, and after each full slice
/// the mover checks <paramref name="Leads"/>, the state and the headroom again.</summary>
internal sealed record InstanceMoverPace(IMovePace Rate, TimeProvider Time, TimeSpan Slice, Func<bool>? Leads = null);
