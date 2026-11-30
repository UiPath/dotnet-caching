namespace UiPath.Caching;

internal record struct CacheEntryOptions : ILayeredEntryOptions<CacheEntryOptions>
{
    private readonly CacheKey _callerKey;

    public CacheKey CacheKey { get; init; }

    /// <summary>The key the caller passed, before <see cref="ICacheKeyStrategy"/> composed <see cref="CacheKey"/> from it.</summary>
    public CacheKey CallerKey
    {
        get => _callerKey.IsNull ? CacheKey : _callerKey;
        init => _callerKey = value;
    }

    public TopicKey TopicKey { get; init; }

    public CancellationToken Token { get; init; }

    public DateTimeOffset Expiration { get; set; }

    public IDictionary<string, string?>? Metadata { get; set; }

    public static CacheEntryOptions EntryOf(in CacheEntryOptions options) => options;

    public static WriteAnchor? AnchorOf(in CacheEntryOptions options) => null;

    public CacheEntryOptions WithToken(CancellationToken token) => this with { Token = token };
}
