using UiPath.Caching.Broadcast;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A topic provider of no known broadcast kind.</summary>
internal sealed class UnknownTopics : ITopicProvider
{
    public string Name => "unknown";

    public bool Enabled => true;

    public ICollection<TopicKey> Keys => [];

    public ITopic<ICacheEvent> Create(TopicKey topicKey) => throw new NotSupportedException();

    public void Remove(TopicKey topicKey)
    {
    }

    public void Dispose()
    {
    }
}
