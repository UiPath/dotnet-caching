namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Owned and foreign standard keys of a group; <paramref name="AfterPurge"/> when a purge under the same state came before the walk began. <paramref name="NoTtl"/> of the owned keys have no TTL, and <paramref name="Names"/> holds the first of them in sorted order. <paramref name="TrackingExceeded"/> when the walk met more distinct keys than it tracks, so the two counts are lower bounds.</summary>
internal sealed record StandardCount(long Owned, bool Blocked, bool Stopped, bool AfterPurge, long NoTtl = 0, IReadOnlyList<string>? Names = null, bool TrackingExceeded = false);
