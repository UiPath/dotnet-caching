namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The entries a drained stream holds and the entries still pending in the groups that are not abandoned, which a discard approval is bound to.</summary>
internal readonly record struct StreamDrainCounts(long Length, long Pending);
