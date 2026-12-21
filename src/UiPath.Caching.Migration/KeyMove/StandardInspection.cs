namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What one walk of the owned standard keys found: the distinct keys, those with no TTL, and the first names in sorted order; <paramref name="Stopped"/> when a hold or another state identity ended it between pages. <paramref name="TrackingExceeded"/> when the walk met more distinct keys than it tracks: <paramref name="Owned"/> and <paramref name="NoTtl"/> then count only the tracked ones, so they are lower bounds.</summary>
internal sealed record StandardInspection(long Owned, bool Blocked, bool Stopped, long NoTtl = 0, IReadOnlyList<string>? Names = null, bool TrackingExceeded = false)
{
    public void Deconstruct(out long owned, out bool blocked, out bool stopped) => (owned, blocked, stopped) = (Owned, Blocked, Stopped);
}
