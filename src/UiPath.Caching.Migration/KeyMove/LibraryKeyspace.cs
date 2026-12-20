namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The literal text the keys of one library cache definition start with, as the application's own key strategies name them.</summary>
/// <remarks>
/// Only what can be proved is supported. The definition's key strategy must be a <see cref="PrefixCacheKeyStrategy"/>, whose prefix is fixed text, and the application's Redis key strategy must be one the library builds itself,
/// whose only additions to a name are a fixed prefix and, with a shard key format, a hash tag around the whole name. A custom strategy is refused, not probed for a shape.
/// </remarks>
internal sealed class LibraryKeyspace
{
    // The probe is a name with no brace, so a shard format wraps it.
    private const string Probe = "a";

    private LibraryKeyspace(string head, string literalHead, bool wrapped)
    {
        Head = head;
        LiteralHead = literalHead;
        Wrapped = wrapped;
    }

    /// <summary>The start of the keys the cache writes for a caller key with no brace, with no connector prefix.</summary>
    public string Head { get; }

    /// <summary>The Redis prefix and the key strategy's prefix, before any hash tag: the start of a key whose caller key brings a tag of its own, which a shard format leaves unwrapped.</summary>
    public string LiteralHead { get; }

    /// <summary>Whether the Redis key format wraps the whole name in a hash tag.</summary>
    public bool Wrapped { get; }

    /// <summary>Every form the start of a key of the definition can take: unwrapped and, when the format shards, wrapped with the opening brace.</summary>
    public IReadOnlyList<string> HeadForms => Wrapped ? [LiteralHead, Head] : [Head];

    /// <summary>The prefix the key strategy of <paramref name="definition"/> puts before every key.</summary>
    /// <exception cref="ArgumentException">The strategy is not a prefix strategy, or its prefix is one that the cache key normalization or a hash tag would change.</exception>
    public static string PrefixOf(LibraryCacheDefinition definition)
    {
        ArgumentNullException.ThrowIfNull(definition);
        if (definition.KeyStrategy is not PrefixCacheKeyStrategy strategy)
        {
            throw new ArgumentException($"The library cache '{definition.Name}' names its keys with a {definition.KeyStrategy.GetType().Name}, whose keys an instance move cannot know: use a PrefixCacheKeyStrategy, whose keys all start with its prefix.", nameof(definition));
        }

        var prefix = strategy.PrefixWithSeparator;
        // The strategy ends the prefix with its separator, which is never white space, so the character before it is the last one of the prefix itself.
        if (char.IsWhiteSpace(prefix[0]) || char.IsWhiteSpace(prefix[^2]))
        {
            throw new ArgumentException($"The prefix '{prefix}' of the library cache '{definition.Name}' starts or ends with white space, which the cache key normalization trims, so its keys would not start with it.", nameof(definition));
        }

        if (prefix.AsSpan().IndexOfAny('{', '}') >= 0)
        {
            throw new ArgumentException($"The prefix '{prefix}' of the library cache '{definition.Name}' holds a brace, which a shard key format reads as a hash tag.", nameof(definition));
        }

        return prefix;
    }

    public static LibraryKeyspace Of(LibraryCacheDefinition definition, IRedisKeyStrategy redis)
    {
        ArgumentNullException.ThrowIfNull(redis);
        var strategyPrefix = PrefixOf(definition);
        var wrapped = WrapsNames(redis, definition.Name);
        var key = ProbeKey(definition, redis);
        var tail = Probe + (wrapped ? "}" : string.Empty);
        var head = key.EndsWith(strategyPrefix + tail, StringComparison.Ordinal) ? key[..^tail.Length] : string.Empty;

        // A built-in strategy adds nothing else, so anything but the strategy's prefix, and the opening brace of a hash tag, before the probe is a defect.
        if (head.Length == 0 || (wrapped && !head.EndsWith("{" + strategyPrefix, StringComparison.Ordinal)))
        {
            throw new InvalidOperationException($"The Redis key strategy names the keys of the library cache '{definition.Name}' in a form that cannot be known: the probe '{Probe}' gave '{key}'.");
        }

        return new LibraryKeyspace(head, wrapped ? head.Remove(head.Length - strategyPrefix.Length - 1, 1) : head, wrapped);
    }

    // The strategies the library builds: a prefix, with a hash tag around the name or not. Any other, a subclass included, may add what a probe does not show.
    private static bool WrapsNames(IRedisKeyStrategy redis, string cache) => redis switch
    {
        FormatRedisKeyStrategy format => format.Format.ShardKey,
        _ when redis.GetType() == typeof(ShardPrefixRedisKeyStrategy) => true,
        _ when redis.GetType() == typeof(PrefixRedisKeyStrategy) => false,
        _ => throw new InvalidOperationException($"The library cache '{cache}' is named by a Redis key strategy of type {redis.GetType().Name}, whose keys an instance move cannot know: only the strategies the library builds (the default prefix strategy, with or without shard keys, and a RedisKeyFormat) are supported, so a custom IRedisKeyStrategy is refused."),
    };

    private static string ProbeKey(LibraryCacheDefinition definition, IRedisKeyStrategy redis)
    {
        try
        {
            return redis.GetRedisKey(definition.GetCacheKey(CacheKey.Verbatim(Probe))).ToString();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new InvalidOperationException($"The Redis key strategy refused a probe key while the keys of the library cache '{definition.Name}' were read: {ex.Message}", ex);
        }
    }
}
