namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the router registration and the app configuration say about a group, for the gates and the step logic.</summary>
internal interface IGroupFacts
{
    /// <summary>The group has a cache without an origin, so it enters switching.</summary>
    bool HasNoOrigin(string group, IReadOnlyList<string> cacheIds);

    bool TakesClaim(string group);

    string ClaimDescriptor(string group);

    /// <summary>The longest <c>MaxSourceTtl</c> of the group's caches, which caps the COPIED soak; null when unknown.</summary>
    TimeSpan? LongestSourceTtl(string group);

    /// <summary>Every cache of the group registered <c>AcceptRefill</c>, which the abandon from done to off needs; in an instance move an <c>AtMostOnce</c> cache never counts.</summary>
    bool AllAcceptRefill(string group, IReadOnlyList<string> cacheIds);

    /// <summary>The caches whose lost data nothing brings back: the <c>AtMostOnce</c> ones, and those without an origin that do not accept a refill.</summary>
    IReadOnlyList<string> CachesWithoutRefill(string group, IReadOnlyList<string> cacheIds) => HasNoOrigin(group, cacheIds) && !AllAcceptRefill(group, cacheIds) ? cacheIds : [];

    /// <summary>Whether a move claim is wired for the group; Start is refused while a group that takes one has none.</summary>
    bool ClaimWired(string group);

    /// <summary>The caches of the group registered with no source, in name order.</summary>
    IReadOnlyList<string> SourcelessCaches(string group);

    bool InstanceMove(string group);

    /// <summary>The set caches of the group keyed on the new side, in name order.</summary>
    IReadOnlyList<string> NewSideSetCaches(string group);

    /// <summary>The group's sides are two instances, where a set keys the same on both, so the new-side checks do not apply.</summary>
    bool SidesOnInstances(string group);
}
