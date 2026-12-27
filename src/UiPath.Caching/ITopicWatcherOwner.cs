namespace UiPath.Caching;

/// <summary>What a <see cref="TopicWatcher"/> tells the store that made it.</summary>
internal interface ITopicWatcherOwner
{
    void Heard(ICacheEvent value);

    void Lost();

    /// <summary>A topic invalidation, told after <see cref="Lost"/>.</summary>
    void Invalidated(TopicKey topic, ICacheEvent value)
    {
    }

    void Ended(TopicWatcher watcher);
}
