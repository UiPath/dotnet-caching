namespace UiPath.Caching;

internal record struct InternalHashCacheEntryOptions : ILayeredOptions<InternalHashCacheEntryOptions>
{
    public CacheKey CacheKey { get; init; }

    /// <summary>The key the caller passed, before <see cref="ICacheKeyStrategy"/> composed <see cref="CacheKey"/> from it.</summary>
    public CacheKey CallerKey
    {
        get => field.IsNull ? CacheKey : field;
        init;
    }

    public string[]? Fields { get; init; }

    public TopicKey TopicKey { get; init; }

    public CancellationToken Token { get; init; }
    
    public HashCacheSetOption SetOption { get; init; }

    /// <summary>The fields of this write are merged into a hash that holds others, so they are not the whole hash.</summary>
    public bool Partial { get; init; }

    /// <summary>The deadline had passed before this write was sent, so the write deletes the hash.</summary>
    public bool Lapsed { get; init; }

    /// <summary>The count of the hash's writes the entry is the state of; zero when it is not known.</summary>
    public long Version { get; set; }

    /// <summary>A merge is known to have found a hash in the inner tier, so the fields of the held copy can still be there.</summary>
    public bool Existed { get; set; }

    /// <summary>The entry being kept holds fields of a write the inner tier did not take.</summary>
    public bool NotLanded { get; set; }

    /// <summary>Where a write made while the inner tier is disconnected stands among those of the key, as <see cref="BackgroundWrites.Keeper.Order"/> tells of the others; zero, before them all, for a fill.</summary>
    public long Order { get; set; }

    /// <summary>The writes of this node laid over <see cref="Version"/> in the entry being kept.</summary>
    public OwnWrite[]? Own { get; set; }

    public DateTimeOffset Expiration { get; set; }

    public IDictionary<string, string?>? Metadata { get; set; }

    public InternalHashCacheEntryOptions WithToken(CancellationToken token) => this with { Token = token };
}
