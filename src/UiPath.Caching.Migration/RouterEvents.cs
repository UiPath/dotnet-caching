namespace UiPath.Caching.Migration;

internal static class RouterEvents
{
    /// <summary>The removal of <paramref name="key"/>, or the clear of the cache when it is null.</summary>
    public static ValueTask<bool> RemovalAsync(this CacheEventPublisher publisher, string? key, TopicKey topic, TimeProvider clock, EventCause cause)
    {
        if (key is null)
        {
            return publisher.TopicInvalidatedAsync(topic, cause);
        }

        return publisher.CacheRemovedAsync(new RouterEntryOptions(key, topic, clock.GetUtcNow()), entryType: null, cause);
    }
}
