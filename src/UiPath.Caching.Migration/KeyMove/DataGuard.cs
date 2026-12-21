namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a destructive data operation of the leader is bound to: the state identity it was decided under and the lease it holds; the operation stops when either is gone. <paramref name="Revalidate"/> makes a purge of standard keys check each key, at the moment it deletes, against the rules the start stored.</summary>
internal sealed record DataGuard(string Id, LeaseFence? Fence, bool AllowNoRecord = false, bool StopWhenHeld = false, PurgeRules? Revalidate = null);
