namespace UiPath.Caching;

/// <summary>The options of a layered entry with the anchor of its deadline beside them, so the layered entry flow of an anchored write carries both and <see cref="CacheEntryOptions"/> does not grow.</summary>
internal struct AnchoredOptions(CacheEntryOptions options, WriteAnchor anchor) : ILayeredEntryOptions<AnchoredOptions>
{
    private CacheEntryOptions _options = options;

    public readonly CacheEntryOptions Options => _options;

    public readonly WriteAnchor Anchor => anchor;

    public readonly CacheKey CacheKey => _options.CacheKey;

    public readonly CacheKey CallerKey => _options.CallerKey;

    public readonly TopicKey TopicKey => _options.TopicKey;

    public readonly CancellationToken Token => _options.Token;

    public readonly DateTimeOffset Expiration => _options.Expiration;

    public IDictionary<string, string?>? Metadata
    {
        readonly get => _options.Metadata;
        set => _options.Metadata = value;
    }

    public static CacheEntryOptions EntryOf(in AnchoredOptions options) => options.Options;

    public static WriteAnchor? AnchorOf(in AnchoredOptions options) => options.Anchor;

    public readonly AnchoredOptions WithToken(CancellationToken token) => new(_options.WithToken(token), anchor);

    /// <summary>The same entry under another deadline, with no anchor: the old anchor belongs to the old deadline, and a write of the new one counts it on the UTC clock alone.</summary>
    public readonly AnchoredOptions WithExpiration(DateTimeOffset expiration)
    {
        var changed = _options;
        changed.Expiration = expiration;
        return new(changed, default);
    }
}
