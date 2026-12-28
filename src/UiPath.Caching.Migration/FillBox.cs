using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Where a fill that lost leaves the value that was stored, so the router keeps that one.</summary>
internal sealed class FillBox<T>
    where T : class
{
    private DateTimeOffset _storedExpiration;

    public SourceStaleCandidate<T>? ObservedStale { get; init; }

    /// <summary>The <c>QuietRun</c> of the client from before the read that missed; null when nobody knows it.</summary>
    public string? ReadIn { get; init; }

    /// <summary>What the read before the generator saw, when it compared the two copies of an instance move; null for a read of one copy.</summary>
    public FillEvidence? Evidence { get; init; }

    public BatchFill Batch { get; init; }

    /// <summary>Why an instance move did not store the value, a <see cref="FillNotStored"/> reason; null for any other end.</summary>
    public string? NotStored { get; set; }

    /// <summary>No other client may take this fill, as none can hold it to what the read saw or to the winner.</summary>
    public bool Final => Lost || Evidence is not null || NotStored is not null;

    /// <summary>The key may have changed since the read, so the made value is kept nowhere.</summary>
    public bool Outdated => Lost || GuardRejected || NotStored is not (null or FillNotStored.NoEvidence);

    /// <summary>The fill lost to what the key holds, whatever that is: a value, a cached null or unreadable bytes. A lost fill is never sent to the other path.</summary>
    public bool Lost { get; set; }

    /// <summary>The key or cache changed after the read, so the fill was never sent.</summary>
    public bool GuardRejected { get; set; }

    /// <summary>The winner is a cached null, which is the answer for the key.</summary>
    public bool CachedNull { get; set; }

    public T? Stored { get; set; }

    /// <summary>The key holds bytes the cache cannot read.</summary>
    public bool Unreadable { get; set; }

    /// <summary>The stored value may have come out of a frame with a window, so the router keeps no local copy of it.</summary>
    public bool Uncached { get; set; }

    /// <summary>When the stored value expires, as the winner's own read reported it; null for none.</summary>
    public DateTimeOffset? StoredExpiration
    {
        get => _storedExpiration == default ? null : _storedExpiration;
        set => _storedExpiration = value.GetValueOrDefault();
    }
}
