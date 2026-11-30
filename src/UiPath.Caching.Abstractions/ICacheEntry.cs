namespace UiPath.Caching;

public interface ICacheEntry
{
    /// <summary>When the entry leaves storage; <see cref="DateTimeOffset.MaxValue"/> means it has no TTL there.</summary>
    DateTimeOffset Expiration { get; }

    IDictionary<string, string?>? Metadata { get; }

    object? Value { get; }

    /// <summary>
    /// True when the entry represents a cache hit (stored value or explicitly cached null). Default
    /// implementation: <see cref="Expiration"/> &gt; <see cref="DateTimeOffset.MinValue"/>. Override
    /// if your implementation populates a real expiration on miss.
    /// </summary>
    bool Found => Expiration > DateTimeOffset.MinValue;

    /// <summary>True when fail-safe returned this value in place of a live one.</summary>
    bool IsStale => false;

    ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null);
}
