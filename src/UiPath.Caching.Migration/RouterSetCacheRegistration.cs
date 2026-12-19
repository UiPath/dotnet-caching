namespace UiPath.Caching.Migration;

/// <summary>A set cache served through the router, so its keys can move with its group. It has no source path: the drain switch serves it while its group moves.</summary>
public sealed class RouterSetCacheRegistration
{
    private Func<string, string>? _redisKey;

    public required string Name { get; init; }

    public required string Group { get; init; }

    /// <summary>The application's set cache; null when the <c>AddSet</c> overload with a factory builds it. A cache that a key move group names must be the Redis-only <see cref="UiPath.Caching.Redis.RedisSetCache"/>: the drain switch takes its serializer, expiration, pipelines and telemetry.</summary>
    public ISetCache? Cache { get; init; }

    /// <summary>The caller key to the full Redis key text <see cref="Cache"/> stores the set under.</summary>
    public required Func<string, string> RedisKey { get => _redisKey!; init => _redisKey = value; }

    internal RouterSetCacheRegistration With(ISetCache cache) => new() { Name = Name, Group = Group, Cache = cache, RedisKey = RedisKey };

    /// <summary>A copy of this registration whose key map refuses a key in <paramref name="reserved"/>, so the caller's own registration is left as it is and a registration given to two builders is guarded by each separately. Only a set that moves maps its keys through the router; one that does not is checked once, when the router starts.</summary>
    internal RouterSetCacheRegistration WithReservedKeys(StackReservedKeyspace reserved)
    {
        var copy = (RouterSetCacheRegistration)MemberwiseClone();
        var map = RedisKey;
        copy._redisKey = key => reserved.Check(Name, map(key));
        return copy;
    }
}
