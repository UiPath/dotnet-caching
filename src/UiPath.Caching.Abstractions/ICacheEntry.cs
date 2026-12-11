namespace UiPath.Caching;

public interface ICacheEntry
{
    /// <summary>When the entry leaves storage; <see cref="DateTimeOffset.MaxValue"/> means it has no TTL there.</summary>
    DateTimeOffset Expiration { get; }

    IDictionary<string, string?>? Metadata { get; }

    object? Value { get; }

    /// <summary>True when the entry is a cache hit (a stored value or an explicitly cached null); by default <see cref="Expiration"/> is after <see cref="DateTimeOffset.MinValue"/>. Override if a miss carries a real expiration.</summary>
    bool Found => Expiration > DateTimeOffset.MinValue;

    /// <summary>True when fail-safe returned this value in place of a live one.</summary>
    bool IsStale => false;

    ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null);
}
