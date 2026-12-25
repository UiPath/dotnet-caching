using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What the router's data path takes from the key move node: the rules of a group, the admission of units, and the data connection.</summary>
internal interface IKeyMovePlane
{
    KeyMoveData? Data { get; }

    GroupRules RulesFor(string group);

    bool KeepsSourceFallback(string group, string cacheId);

    AdmittedUnit? Enter(string group, bool promotion);

    AdmittedUnit EnterIdle(string group);

    GroupRules LiveRulesFor(string group) => RulesFor(group);

    /// <summary>Reads the group's state now, for a write the server refused under an identity this node does not know yet.</summary>
    Task CatchUpAsync(string group, TimeSpan reuse, CancellationToken cancellationToken) => Task.CompletedTask;

    void Alert(string group, string code, string detail);

    /// <summary>The durable version set of a versioned cache as last read; the same list while it does not change, null before the first read.</summary>
    IReadOnlyList<string>? VersionsOf(string cacheId);

    bool SharesStandardKeys(string cacheId) => false;

    /// <summary>True when one standard key of the cache can serve several versions, each with an in-place key of its own.</summary>
    bool CanShareStandardKeys(string cacheId) => false;

    /// <summary>False when the mover leaves the standard key where it is: its in-place key is not the cache's own, or does not read back.</summary>
    bool CanMoveBack(string group, string cacheId, string standardKey) => true;
}
