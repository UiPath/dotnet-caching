namespace UiPath.Caching.KeyMove;

/// <summary>What the registrations say about caches that have no source: a group with one cannot start a move, as a node that restarts during it could not attach the cache.</summary>
internal interface ISourcelessGroups
{
    /// <summary>The caches of the group registered with no source, in name order.</summary>
    IReadOnlyList<string> SourcelessCaches(string group);
}
