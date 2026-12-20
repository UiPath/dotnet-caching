namespace UiPath.Caching;

public sealed class PrefixCacheKeyStrategy : ICacheKeyStrategy, ISpanCacheKeyStrategy
{
    private readonly string _prefixWithSeparator;
    private readonly KeyLayout _layout;

    public PrefixCacheKeyStrategy(string prefix, char? separator = null)
    {
        var lowered = Guard.NotNullOrWhiteSpace(prefix, nameof(prefix)).ToLowerInvariant();
        var joiner = separator is null ? CacheOptions.KeySeparator : Guard.NotWhiteSpace(separator.Value, nameof(separator));
        var loweredJoiner = char.ToLowerInvariant(joiner);
        _prefixWithSeparator = new KeyComposer(loweredJoiner, KeyPlacement.Prefix, shardKey: false).Affix(lowered);

        // CacheKey.WithName trims the edges of a name it is not told to keep verbatim, so a prefix with edge whitespace would not be written as reported.
        _layout = lowered == lowered.Trim() ? new KeyLayout(loweredJoiner, KeyPlacement.Prefix, lowered) : KeyLayout.Opaque;
    }

    public KeyLayout Layout => _layout;

    /// <summary>The text this strategy puts before every key.</summary>
    internal string PrefixWithSeparator => _prefixWithSeparator;

    public CacheKey GetCacheKey<T>(CacheKey key) =>
        key.WithName(_prefixWithSeparator + key.Name);

    public bool TryGetCacheKey<T>(ReadOnlySpan<char> key, Span<char> destination, out int written)
    {
        written = _prefixWithSeparator.Length + key.Length;
        if (written > destination.Length)
        {
            written = 0;
            return false;
        }

        _prefixWithSeparator.CopyTo(destination);
        key.CopyTo(destination[_prefixWithSeparator.Length..]);
        return true;
    }
}
