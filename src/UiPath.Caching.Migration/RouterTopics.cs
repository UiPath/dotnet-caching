using UiPath.Caching.Broadcast;

namespace UiPath.Caching.Migration;

/// <summary>The names of a router cache's topics: one per cache, or one per version of a versioned cache.</summary>
internal static class RouterTopics
{
    private const string Prefix = "router:";

    public static string EventName(string name, string? version) => version is null ? name : $"{name}@{version}";

    public static TopicKey Of(string eventName) => new(Prefix + eventName);

    /// <summary>The start every versioned topic of the cache shares, and no other cache's topic.</summary>
    public static TopicKey VersionsOf(string name) => new($"{Prefix}{name}@");
}
