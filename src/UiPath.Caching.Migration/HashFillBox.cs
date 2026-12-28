using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Where a hash fill that lost leaves the hash that was stored, so the router keeps that one.</summary>
internal sealed class HashFillBox<T>
    where T : class
{
    private DateTimeOffset _storedExpiration;

    /// <summary>The read before the fill found an in-place hash that does not decode, which a read of single fields may still serve once the filled hash ends.</summary>
    public bool ObservedUnreadable { get; init; }

    /// <summary>The <c>QuietRun</c> of the client from before the read that missed; null when nobody knows it.</summary>
    public string? ReadIn { get; init; }

    /// <summary>What the read before the generator saw, when it compared the two copies of an instance move; null for a read of one copy.</summary>
    public FillEvidence? Evidence { get; init; }

    /// <summary>No other client may take this fill, as none can hold it to what the read saw or to the winner.</summary>
    public bool Final => Lost || Evidence is not null;

    /// <summary>The fill deleted the in-place hash, so it is not without effect even when it stores nothing.</summary>
    public bool DeletedSource { get; set; }

    /// <summary>The fill lost to what the key holds, whatever that is: a hash, a cached empty hash or unreadable data.</summary>
    public bool Lost { get; set; }

    /// <summary>The winner is a cached empty hash, which is the answer for the key.</summary>
    public bool CachedEmpty { get; set; }

    public IDictionary<string, T?>? Stored { get; set; }

    /// <summary>The key holds data the cache cannot read.</summary>
    public bool Unreadable { get; set; }

    /// <summary>When the stored hash expires, as the winner's own read reported it; null for none.</summary>
    public DateTimeOffset? StoredExpiration
    {
        get => _storedExpiration == default ? null : _storedExpiration;
        set => _storedExpiration = value.GetValueOrDefault();
    }
}
