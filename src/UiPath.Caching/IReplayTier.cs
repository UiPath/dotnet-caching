using UiPath.Caching.Negotiation;

namespace UiPath.Caching;

/// <summary>A shared tier that stamps its writes and sends a noted write again, in one atomic step, once the tier is back.</summary>
internal interface IReplayTier
{
    /// <summary>Whether the tier stamps its writes, which a replay needs.</summary>
    bool Replays { get; }

    /// <summary>The longest a note may wait: the removal grace less the command timeout, so a tombstone written just after the note outlives the script's landing.</summary>
    TimeSpan Horizon { get; }

    /// <summary>The clock the stamps come from and the offset to the server's.</summary>
    WriteStampClock? StampClock { get; }

    /// <summary>What the last node list view says about replaying, with the number of that view.</summary>
    ReplayView ReplayView { get; }

    /// <summary>The stamp of a write a note keeps, or zero while the clock is not known to be close to the server's. It does not need a fresh sample, so a write made late in an outage is kept.</summary>
    long NoteStampNow();

    /// <summary>Reads the node list once, now.</summary>
    Task ReadViewAsync(CancellationToken cancellationToken);

    /// <summary>Runs <paramref name="handler"/> after each view is taken, until the returned handle is disposed.</summary>
    IDisposable OnView(Action handler);

    ValueTask<ReplayAnswer> ReplaySetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, long stamp, CancellationToken cancellationToken);

    /// <param name="random">The random bits of the tombstone, fixed per note so a second try writes the same bytes.</param>
    ValueTask<ReplayAnswer> ReplayRemoveAsync(CacheKey cacheKey, long stamp, ushort random, CancellationToken cancellationToken);
}
