namespace UiPath.Caching.Migration.KeyMove;

internal interface IGroupDataOps
{
    /// <summary>Counts the distinct owned standard keys, reads whether each has a TTL, and reports whether foreign or unreadable standard keys are present; stopped, with a partial count, when a hold or another state identity is found between pages.</summary>
    Task<StandardInspection> InspectStandardAsync(string group, CancellationToken cancellationToken);

    /// <summary>Deletes every owned N key with a master confirming pass, checking the guard again through the sweep; false when the guard stops on a hold and one is found between pages.</summary>
    Task<bool> PurgeStandardAsync(string group, DataGuard guard, CancellationToken cancellationToken);

    /// <summary>Deletes the in-place residue with a master confirming pass (the abandon from done to off).</summary>
    Task PurgeInPlaceAsync(string group, DataGuard guard, CancellationToken cancellationToken);
}
