namespace UiPath.Caching.Migration;

/// <summary>A set cache served through the router, so its keys can move with its group. It has no source path: the router serves it from <see cref="Cache"/>
/// while its group is not moving, and through the drain switch while it is, which never copies a member.</summary>
public sealed class RouterSetCacheRegistration
{
    public required string Name { get; init; }

    public required string Group { get; init; }

    /// <summary>The application's set cache, which serves every call while the group is not moving; null when the <c>AddSet</c> overload with a factory builds it.
    /// A cache that a key move group names must be the Redis-only <see cref="UiPath.Caching.Redis.RedisSetCache"/>: the drain switch takes its serializer, expiration, pipelines and telemetry.</summary>
    public ISetCache? Cache { get; init; }

    /// <summary>The caller key to the full Redis key text <see cref="Cache"/> stores the set under.</summary>
    public required Func<string, string> RedisKey { get; init; }

    internal RouterSetCacheRegistration With(ISetCache cache) => new() { Name = Name, Group = Group, Cache = cache, RedisKey = RedisKey };
}
