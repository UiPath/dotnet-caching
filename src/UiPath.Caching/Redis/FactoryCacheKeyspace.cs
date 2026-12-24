namespace UiPath.Caching.Redis;

/// <summary>The literal text the keys of one cache definition start with, as the application's own key strategies name them.</summary>
/// <remarks>
/// Only what can be proved is supported. The definition's key strategy must be a <see cref="PrefixCacheKeyStrategy"/>, whose prefix is fixed text, and the application's Redis key strategy must be a built-in one,
/// whose only additions to a name are a fixed prefix and, with a shard key format, a hash tag around the whole name. A custom strategy is refused, not probed for a shape.
/// </remarks>
internal sealed class FactoryCacheKeyspace
{
    // The probe is a name with no brace, so a shard format wraps it.
    private const string Probe = "a";

    private readonly string _namePrefix;

    private FactoryCacheKeyspace(string namePrefix, string head, string literalHead, bool wrapped)
    {
        _namePrefix = namePrefix;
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

    /// <summary>The fixed text <paramref name="strategy"/> puts before every key, or why no such text can be known.</summary>
    public static bool TryPrefixOf(ICacheKeyStrategy strategy, [NotNullWhen(true)] out string? prefix, [NotNullWhen(false)] out string? reason)
    {
        prefix = null;
        if (strategy is not PrefixCacheKeyStrategy prefixStrategy)
        {
            reason = $"The cache names its keys with a {strategy.GetType().Name}, not a PrefixCacheKeyStrategy, so its keys have no fixed start.";
            return false;
        }

        var text = prefixStrategy.PrefixWithSeparator;
        if (PrefixFault(text) is { } fault)
        {
            reason = $"The prefix '{text}' {fault}";
            return false;
        }

        prefix = text;
        reason = null;
        return true;
    }

    /// <summary>The prefix the key strategy of <paramref name="definition"/> puts before every key.</summary>
    /// <exception cref="ArgumentException">The strategy is not a prefix strategy, or its prefix is one that the cache key normalization or a hash tag would change.</exception>
    public static string PrefixOf(CacheDefinition definition)
    {
        ArgumentNullException.ThrowIfNull(definition);
        if (TryPrefixOf(definition.KeyStrategy, out var prefix, out _))
        {
            return prefix;
        }

        throw new ArgumentException(
            definition.KeyStrategy is PrefixCacheKeyStrategy strategy
                ? $"The prefix '{strategy.PrefixWithSeparator}' of the cache definition '{definition.Name}' {PrefixFault(strategy.PrefixWithSeparator)}"
                : $"The cache definition '{definition.Name}' names its keys with a {definition.KeyStrategy.GetType().Name}, whose keys an instance move cannot know: use a PrefixCacheKeyStrategy, whose keys all start with its prefix.",
            nameof(definition));
    }

    public static FactoryCacheKeyspace Of(CacheDefinition definition, IRedisKeyStrategy redis)
    {
        ArgumentNullException.ThrowIfNull(redis);
        var namePrefix = PrefixOf(definition);
        return Of(definition.Name, namePrefix, redis);
    }

    /// <summary>The keyspace of the cache <paramref name="cacheName"/>, whose key names all start with <paramref name="namePrefix"/>.</summary>
    public static FactoryCacheKeyspace Of(string cacheName, string namePrefix, IRedisKeyStrategy redis)
    {
        ArgumentNullException.ThrowIfNull(redis);
        var wrapped = WrapsNames(redis, cacheName);
        var probe = namePrefix + Probe;
        var key = ProbeKey(cacheName, probe, redis);
        var tail = Probe + (wrapped ? "}" : string.Empty);
        var head = key.EndsWith(namePrefix + tail, StringComparison.Ordinal) ? key[..^tail.Length] : string.Empty;

        // A built-in strategy adds nothing else, so anything but the name prefix, and the opening brace of a hash tag, before the probe is a defect.
        if (head.Length == 0 || (wrapped && !head.EndsWith("{" + namePrefix, StringComparison.Ordinal)))
        {
            throw new InvalidOperationException($"The Redis key strategy names the keys of the cache definition '{cacheName}' in a form that cannot be known: the probe '{Probe}' gave '{key}'.");
        }

        return new FactoryCacheKeyspace(namePrefix, head, wrapped ? head.Remove(head.Length - namePrefix.Length - 1, 1) : head, wrapped);
    }

    /// <summary>The SCAN patterns that match the keys of the cache behind <paramref name="connectorPrefix"/>, one per head form.</summary>
    public IReadOnlyList<string> ScanPatterns(string connectorPrefix) =>
        [.. HeadForms.Select(head => KeyComposer.EscapeGlob(connectorPrefix + head) + "*")];

    /// <summary>The name the cache wrote for a scanned Redis key; false for a key that has neither head form.</summary>
    public bool TryGetName(string redisKey, string connectorPrefix, [NotNullWhen(true)] out string? name)
    {
        name = null;
        if (!redisKey.StartsWith(connectorPrefix, StringComparison.Ordinal))
        {
            return false;
        }

        var key = redisKey.AsSpan(connectorPrefix.Length);
        if (key.StartsWith(LiteralHead, StringComparison.Ordinal))
        {
            name = new string(key[(LiteralHead.Length - _namePrefix.Length)..]);
        }
        else if (Wrapped && key.StartsWith(Head, StringComparison.Ordinal) && key[^1] == '}')
        {
            name = string.Concat(_namePrefix, key[Head.Length..^1]);
        }

        return name is not null;
    }

    private static string? PrefixFault(string prefix)
    {
        // The strategy ends the prefix with its separator, which is never white space, so the character before it is the last one of the prefix itself.
        if (char.IsWhiteSpace(prefix[0]) || char.IsWhiteSpace(prefix[^2]))
        {
            return "starts or ends with white space, which the cache key normalization trims, so its keys would not start with it.";
        }

        return prefix.AsSpan().IndexOfAny('{', '}') >= 0 ? "holds a brace, which a shard key format reads as a hash tag." : null;
    }

    // The built-in strategies: a prefix, with a hash tag around the name or not. Any other, a subclass included, may add what a probe does not show.
    private static bool WrapsNames(IRedisKeyStrategy redis, string cache) => redis switch
    {
        FormatRedisKeyStrategy format => format.Format.ShardKey,
        _ when redis.GetType() == typeof(ShardPrefixRedisKeyStrategy) => true,
        _ when redis.GetType() == typeof(PrefixRedisKeyStrategy) => false,
        _ => throw new InvalidOperationException($"The cache definition '{cache}' is named by a Redis key strategy of type {redis.GetType().Name}, whose keys an instance move cannot know: only the built-in strategies (the default prefix strategy, with or without shard keys, and a RedisKeyFormat) are supported, so a custom IRedisKeyStrategy is refused."),
    };

    private static string ProbeKey(string cacheName, string probe, IRedisKeyStrategy redis)
    {
        try
        {
            return redis.GetRedisKey(CacheKey.Verbatim(probe)).ToString();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new InvalidOperationException($"The Redis key strategy refused a probe key while the keys of the cache definition '{cacheName}' were read: {ex.Message}", ex);
        }
    }
}
