namespace UiPath.Caching.Redis;

/// <summary>The literal text the keys of one cache definition start with, as the application's own key strategies name them.</summary>
/// <remarks>
/// Only what can be proved is supported. The definition's key strategy must declare a prefix in its <see cref="IKeyLayoutSource.Layout"/> and write it, as <see cref="PrefixCacheKeyStrategy"/> does, and the application's Redis key strategy must be a built-in one,
/// whose only additions to a name are a fixed prefix and, with a shard key format, a hash tag around the whole name. A custom Redis key strategy is refused, not probed for a shape.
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

    /// <summary>The fixed text <paramref name="strategy"/> puts before every key of a cache of <typeparamref name="T"/>, or why no such text can be known.</summary>
    public static bool TryPrefixOf<T>(ICacheKeyStrategy strategy, [NotNullWhen(true)] out string? prefix, [NotNullWhen(false)] out string? reason, out Exception? failure) =>
        TryPrefixOf(strategy, strategy.GetCacheKey<T>, out prefix, out reason, out failure);

    /// <summary>The prefix the key strategy of <paramref name="definition"/> puts before every key.</summary>
    /// <exception cref="ArgumentException">The layout of the strategy declares no prefix, the strategy does not write the one it declares or throws on a probe, or the cache key normalization or a hash tag would change it.</exception>
    public static string PrefixOf(CacheDefinition definition)
    {
        ArgumentNullException.ThrowIfNull(definition);
        if (TryPrefixOf(definition.KeyStrategy, definition.GetCacheKey, out var prefix, out var reason, out var failure))
        {
            return prefix;
        }

        throw new ArgumentException(
            definition.KeyStrategy is PrefixCacheKeyStrategy strategy
                ? $"The prefix '{strategy.PrefixWithSeparator}' of the cache definition '{definition.Name}' {PrefixFault(strategy.PrefixWithSeparator)}"
                : $"An instance move cannot know the keys of the cache definition '{definition.Name}'. {reason} Use a PrefixCacheKeyStrategy, or a key strategy whose layout declares a prefix and that writes it before the name.",
            nameof(definition),
            failure);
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

    // The layout says what the strategy means to write, and the probe that it does.
    private static bool TryPrefixOf(ICacheKeyStrategy strategy, Func<CacheKey, CacheKey> compose, [NotNullWhen(true)] out string? prefix, [NotNullWhen(false)] out string? reason, out Exception? failure)
    {
        prefix = null;
        failure = null;
        var layout = strategy.Layout;
        if (layout is null || layout.IsOpaque)
        {
            // The built-in strategy reports an opaque layout for a prefix with white space at an edge, which has a reason of its own.
            reason = strategy is PrefixCacheKeyStrategy builtIn && PrefixFault(builtIn.PrefixWithSeparator) is { } edgeFault
                ? $"The prefix '{builtIn.PrefixWithSeparator}' {edgeFault}"
                : NoFixedStart(strategy, "reports an opaque key layout");
        }
        else if (layout.Placement != KeyPlacement.Prefix)
        {
            reason = NoFixedStart(strategy, "puts the cache part after the name in its key layout");
        }
        else if (layout.CachePart.Length == 0)
        {
            reason = NoFixedStart(strategy, "declares no cache part in its key layout");
        }
        else if (layout.ShardKey)
        {
            reason = NoFixedStart(strategy, "wraps a name in a hash tag, as its key layout says");
        }
        else if (PrefixFault(layout.Affix) is { } fault)
        {
            reason = $"The prefix '{layout.Affix}' {fault}";
        }
        else if (ProbeFault(compose, layout, out failure) is { } lack)
        {
            reason = NoFixedStart(strategy, lack);
        }
        else
        {
            prefix = layout.Affix;
            reason = null;
            return true;
        }

        return false;
    }

    private static string NoFixedStart(ICacheKeyStrategy strategy, string lack) =>
        $"The key strategy {strategy.GetType().Name} {lack}, so the keys of the cache have no fixed start.";

    // Probed with a key kept as given and with an insensitive one, whatever the default casing: a strategy that composes with WithName keeps the mode, which can change the case of its prefix.
    private static string? ProbeFault(Func<CacheKey, CacheKey> compose, KeyLayout layout, out Exception? failure)
    {
        failure = null;
        var name = $"Ab{layout.Separator}1";
        try
        {
            return Writes(compose, layout.Affix, CacheKey.Verbatim(name)) && Writes(compose, layout.Affix, new CacheKey(name, CacheKeyCasing.Insensitive))
                ? null
                : $"does not write the declared prefix '{layout.Affix}' followed by the unchanged name";
        }
        catch (Exception ex) when (ex is not (OutOfMemoryException or OperationCanceledException))
        {
            failure = ex;
            return $"threw on a probe key ({ex.Message})";
        }
    }

    private static bool Writes(Func<CacheKey, CacheKey> compose, string affix, CacheKey key) =>
        string.Equals(compose(key).Name, affix + key.Name, StringComparison.Ordinal);

    private static string? PrefixFault(string prefix)
    {
        // The prefix ends with its separator, and the character before that is the last one of the cache part.
        if (char.IsWhiteSpace(prefix[0]) || char.IsWhiteSpace(prefix[^2]) || char.IsWhiteSpace(prefix[^1]))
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
