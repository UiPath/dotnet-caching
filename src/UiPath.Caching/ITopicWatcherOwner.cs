namespace UiPath.Caching;

/// <summary>What a <see cref="TopicWatcher"/> tells the store that made it.</summary>
internal interface ITopicWatcherOwner
{
    void Heard(ICacheEvent value);

    void Lost();

    void Ended(TopicWatcher watcher);
}
