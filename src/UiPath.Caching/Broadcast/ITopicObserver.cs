namespace UiPath.Caching.Broadcast;

/// <summary>An observer with a place on the topic: one key's events, or with a null key every event, told before the keyed observers.</summary>
internal interface ITopicObserver<in T> : IObserver<T> where T : IEvent
{
    string? Key { get; }
}
