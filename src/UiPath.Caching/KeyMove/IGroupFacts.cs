namespace UiPath.Caching.KeyMove;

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
}
