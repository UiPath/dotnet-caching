namespace UiPath.Caching.KeyMove;

internal interface IGroupDataOps
{
    /// <summary>Counts owned standard keys and reports whether foreign or unreadable standard keys are present.</summary>
    Task<(long Owned, bool Blocked)> InspectStandardAsync(string group, CancellationToken cancellationToken);

    /// <summary>Deletes every owned N key with a master confirming pass, checking the guard again through the sweep.</summary>
    Task PurgeStandardAsync(string group, DataGuard guard, CancellationToken cancellationToken);

    /// <summary>Deletes the L residue with a master confirming pass (X11).</summary>
    Task PurgeInPlaceAsync(string group, DataGuard guard, CancellationToken cancellationToken);
}
