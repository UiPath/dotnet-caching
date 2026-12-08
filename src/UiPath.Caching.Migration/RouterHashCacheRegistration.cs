namespace UiPath.Caching.Migration;

public sealed class RouterHashCacheRegistration<T>
    where T : class
{
    public required string Name { get; init; }

    public required string Group { get; init; }

    /// <summary>Null registers no source, which needs <see cref="WithoutSource"/>, as <see cref="RouterCacheRegistration{T}.Source"/> says.</summary>
    public ISourceHashCache<T>? Source { get; init; }

    /// <summary>Registers the cache with no <see cref="Source"/>, on purpose, as <see cref="RouterCacheRegistration{T}.WithoutSource"/> says.</summary>
    public bool WithoutSource { get; init; }

    /// <summary>The caller key to the full Redis key text, used verbatim on the library path.</summary>
    public required Func<string, string> RedisKey { get; init; }

    /// <summary>A hash has no local copy yet, so only zero is accepted.</summary>
    public TimeSpan LocalCap { get; init; }

    /// <summary>The lifetime of a write that names none; null means no expiry.</summary>
    public TimeSpan? DefaultExpiry { get; init; }

    /// <summary>How long after a write of unknown outcome the key stays pending.</summary>
    public TimeSpan PendingWindow { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>The most fields a hash may have to be promoted while its keys move; null takes the key move option's default.</summary>
    public int? MaxHashFields { get; init; }

    /// <summary>The cache version read once at registration and checked against the key move version.</summary>
    public Func<string>? Version { get; init; }

    /// <summary>The format for standard keys in the application namespace, without the connector prefix.</summary>
    /// <remarks>Required with <see cref="Version"/>, and it must declare a <c>version</c> part. With the own version, after the prefix <see cref="RedisKey"/> puts before it, it gives the key <see cref="RedisKey"/> gives; with another live version it gives that version's key, which a delete removes too.</remarks>
    public IStandardKeyFormat? StandardKeyFormat { get; init; }

    /// <summary>The current values in the format's declared order, leaving the version to <see cref="Version"/>.</summary>
    public StandardKeyParts Parts { get; init; }

    /// <summary>The version of the release before this one, which a delete also covers until the version ages out; set it in the first versioned release.</summary>
    public string? PreviousVersion { get; init; }

    /// <summary>The codecs and key maps of the key move forms; without them the cache keeps the plain path whatever its group's state.</summary>
    internal KeyMoveHashBinding<T>? KeyMove { get; init; }
}
