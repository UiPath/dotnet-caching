namespace UiPath.Caching.Migration.KeyMove;

internal interface IGroupDataOps
{
    /// <summary>Counts the owned standard keys and reports whether foreign or unreadable standard keys are present; stopped, with a partial count, when a hold or another state identity is found between pages. With <paramref name="forTolerance"/> the count is of distinct keys, each is read for a TTL, and a key that two caches claim blocks, since a purge refuses it; without it the walk only counts, as a start that tolerates nothing needs.</summary>
    Task<StandardInspection> InspectStandardAsync(string group, CancellationToken cancellationToken, bool forTolerance = true);

    /// <summary>Deletes every owned N key with a master confirming pass, checking the guard again through the sweep; false when the guard stops on a hold and one is found between pages.</summary>
    Task<bool> PurgeStandardAsync(string group, DataGuard guard, CancellationToken cancellationToken);

    /// <summary>Deletes the in-place residue with a master confirming pass (the abandon from done to off).</summary>
    Task PurgeInPlaceAsync(string group, DataGuard guard, CancellationToken cancellationToken);
}
