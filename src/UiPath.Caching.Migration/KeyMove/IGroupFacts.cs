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

    /// <summary>Every cache of the group registered <c>AcceptRefill</c>, which the abandon from done to off needs.</summary>
    bool AllAcceptRefill(string group, IReadOnlyList<string> cacheIds);

    /// <summary>Whether a move claim is wired for the group; Start is refused while a group that takes one has none.</summary>
    bool ClaimWired(string group);

    /// <summary>The caches of the group registered with no source, in name order.</summary>
    IReadOnlyList<string> SourcelessCaches(string group);

    bool InstanceMove(string group);

    /// <summary>The set caches of the group keyed on the new side, in name order.</summary>
    IReadOnlyList<string> NewSideSetCaches(string group);

    /// <summary>The caches of the group built from library cache definitions, in name order. Their factory caches keep reading and writing the destination, so the group cannot move back to the source.</summary>
    IReadOnlyList<string> LibraryCaches(string group);

    /// <summary>The signature of the group's library caches (names, every form of their head, wrap rule); empty when it has none. Every node, and the persisted move, must carry the same one.</summary>
    string LibrarySignature(string group);

    /// <summary>The group's sides are two instances, where a set keys the same on both, so the new-side checks do not apply.</summary>
    bool SidesOnInstances(string group);
}
