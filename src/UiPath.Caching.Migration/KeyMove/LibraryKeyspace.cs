namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The keys of one library cache definition, as the application's own key strategies name them, so a key the factory cache writes is a key the move owns.</summary>
/// <remarks>
/// Only what can be proved is supported. The definition's key strategy must be a <see cref="PrefixCacheKeyStrategy"/>, whose prefix is fixed text, and the application's Redis key strategy must be one the library builds itself, whose only
/// additions to a name are a fixed prefix and, with a shard key format, a hash tag around the whole name. No ownership is inferred from how a custom strategy answers: it is refused.
/// A key of the definition is the head, then the caller key, then with a shard key format a closing brace. The head is the Redis prefix and the key strategy's prefix, with an opening brace between them when the format shards.
/// A shard format leaves a name that already holds a hash tag as it is, so a caller key with braces is written outside the head and is not owned; it counts as an invalid key at the start.
/// </remarks>
internal sealed class LibraryKeyspace
{
    // The probe is a name with no brace, so a shard format wraps it.
    private const string Probe = "a";

    private LibraryKeyspace(string strategyPrefix, string head, bool wrapped)
    {
        StrategyPrefix = strategyPrefix;
        Head = head;
        // The hash tag opens right before the strategy's prefix; a caller key that holds a tag of its own is written without it, so the text every key starts with leaves the brace out.
        LiteralHead = wrapped ? head.Remove(head.Length - strategyPrefix.Length - 1, 1) : head;
        Wrapped = wrapped;
        Heads = [head];
        Patterns = [MasterScanner.EscapeGlob(head) + "*"];
    }

    /// <summary>The text the definition's key strategy puts before every caller key.</summary>
    public string StrategyPrefix { get; }

    /// <summary>The beginning of the keys the definition owns, with no connector prefix.</summary>
    public string Head { get; }

    /// <summary>The physical text every key of the definition starts with, whether the cache wraps the name in a hash tag or a caller key brings a tag of its own: the Redis prefix and the key strategy's prefix, before any tag.</summary>
    public string LiteralHead { get; }

    /// <summary>Every physical form the text a key of the definition starts with can take: with no tag (which also covers a caller key that brings its own tag) and, when the format shards, wrapped, with the opening brace.</summary>
    public IReadOnlyList<string> HeadForms => Wrapped ? [LiteralHead, Head] : [Head];

    /// <summary>Whether the Redis key format wraps the whole name in a hash tag, so an owned key ends with a closing brace.</summary>
    public bool Wrapped { get; }

    /// <summary>The beginnings of the keys the definition owns: its head.</summary>
    public IReadOnlyList<string> Heads { get; }

    /// <summary>The scan globs of the definition's keys, none wider than they.</summary>
    public IReadOnlyList<string> Patterns { get; }

    /// <summary>The prefix the key strategy of <paramref name="definition"/> puts before every key.</summary>
    /// <exception cref="ArgumentException">The strategy is not a prefix strategy, or its prefix is one that the cache key normalization or a hash tag would change.</exception>
    public static string PrefixOf(LibraryCacheDefinition definition)
    {
        ArgumentNullException.ThrowIfNull(definition);
        if (definition.KeyStrategy is not PrefixCacheKeyStrategy strategy)
        {
            throw new ArgumentException($"The library cache '{definition.Name}' names its keys with a {definition.KeyStrategy.GetType().Name}, which an instance move cannot know the keys of: use a PrefixCacheKeyStrategy, whose keys all start with its prefix.", nameof(definition));
        }

        var prefix = strategy.PrefixWithSeparator;
        // The strategy ends the prefix with its separator, which is never white space, so the character before it is the last one of the prefix itself.
        if (char.IsWhiteSpace(prefix[0]) || char.IsWhiteSpace(prefix[^2]))
        {
            throw new ArgumentException($"The prefix '{prefix}' of the library cache '{definition.Name}' starts or ends with white space, which the cache key normalization trims, so its keys would not start with it.", nameof(definition));
        }

        if (prefix.AsSpan().IndexOfAny('{', '}') >= 0)
        {
            throw new ArgumentException($"The prefix '{prefix}' of the library cache '{definition.Name}' holds a brace, which a shard key format reads as a hash tag: a caller key with a tag is not supported.", nameof(definition));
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

        return new LibraryKeyspace(strategyPrefix, head, wrapped);
    }

    /// <summary>Whether <paramref name="key"/> is exactly a key the factory cache can write: the head, a caller key, and the closing brace of the hash tag when the format wraps names. The caller key can be empty, as the cache gives an empty or null one the prefix alone.</summary>
    public bool Owns(string key)
    {
        if (!key.StartsWith(Head, StringComparison.Ordinal))
        {
            return false;
        }

        // The cache trims a caller key, so a suffix of white space alone is one it can never write; the empty suffix is the prefix alone, which it can.
        if (!Wrapped)
        {
            return IsWritableSuffix(key.AsSpan(Head.Length));
        }

        // The format wraps a name with no brace in one tag; a name that holds a tag is written as it is, outside this keyspace.
        var body = key.AsSpan(Head.Length);
        return body.Length >= 1 && body[^1] == '}' && body[..^1].IndexOfAny('{', '}') < 0 && IsWritableSuffix(body[..^1]);
    }

    /// <summary>Whether some key could belong to both definitions: the text one starts with starts the other.</summary>
    public bool Overlaps(LibraryKeyspace other) =>
        HeadForms.Any(form => other.HeadForms.Any(otherForm => form.StartsWith(otherForm, StringComparison.Ordinal) || otherForm.StartsWith(form, StringComparison.Ordinal)));

    private static bool IsWritableSuffix(ReadOnlySpan<char> suffix) => suffix.IsEmpty || !suffix.IsWhiteSpace();

    // The strategies the library builds: a prefix, with a hash tag around the name or not. Any other, a subclass included, may add what a probe does not show.
    private static bool WrapsNames(IRedisKeyStrategy redis, string cache) => redis switch
    {
        FormatRedisKeyStrategy format => format.Format.ShardKey,
        _ when redis.GetType() == typeof(ShardPrefixRedisKeyStrategy) => true,
        _ when redis.GetType() == typeof(PrefixRedisKeyStrategy) => false,
        _ => throw new InvalidOperationException($"The library cache '{cache}' is named by a Redis key strategy of type {redis.GetType().Name}, which an instance move cannot know the keys of: only the strategies the library builds (the default prefix strategy, with or without shard keys, and a RedisKeyFormat) are supported, so a custom IRedisKeyStrategy is refused."),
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
