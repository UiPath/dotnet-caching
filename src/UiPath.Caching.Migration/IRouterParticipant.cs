namespace UiPath.Caching.Migration;

/// <summary>What the router and its core need from a cache whatever its value type.</summary>
internal interface IRouterParticipant
{
    /// <summary>Parts taken but not yet in use: <see cref="Commit"/> puts them to work, disposing first gives them back.</summary>
    internal interface IAttachment : IDisposable
    {
        void Commit();
    }

    bool IsSubscribed { get; }

    /// <summary>How long a write of unknown outcome keeps its key pending, at least.</summary>
    TimeSpan RegisteredPendingWindow { get; }

    /// <summary>The cache's topic once the library is attached.</summary>
    TopicKey? Topic { get; }

    /// <summary>The topic a direct cache of the value type uses, once the library is attached and the router opted into direct peer topics.</summary>
    TopicKey? DirectTopic => null;

    Task WhenPendingSettledAsync();

    /// <summary>The cache's pending keys with the time each window ends, for the log of a stop that could not wait for them.</summary>
    IReadOnlyList<(string Cache, string Key, DateTimeOffset Until)> PendingKeys();

    /// <summary>Stops scheduling the retries of trailing steps, once the admitted calls have drained, so a pending key waits only for commands already sent.</summary>
    Task StopRetriesAsync();

    /// <summary>Logs a warning naming the keys that still have a retry outstanding, for a stop that went past its bound.</summary>
    void WarnRetriesInFlight();

    /// <summary>Drops this node's local copies and joins to loads that began before.</summary>
    void ResetLocal();

    /// <summary>Drops this node's copy of one key, and a load of it that began before.</summary>
    void EvictLocal(string key);

    /// <summary>The final eviction and announcement of every pending key, and one pass over the invalidations that could not be published.</summary>
    Task FlushAsync();

    /// <summary>Clears this node's copies of the cache and announces a cache-level invalidation, for what a bounded stop could not settle.</summary>
    Task InvalidateAsync();

    ValueTask ClearAsync(CancellationToken cancellationToken = default);

    /// <summary>Takes the library parts without using them yet.</summary>
    IAttachment Prepare(LibraryParts library);
}
