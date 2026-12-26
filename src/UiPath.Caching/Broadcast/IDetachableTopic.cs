namespace UiPath.Caching.Broadcast;

/// <summary>A topic an observer can leave by itself, so its subscription costs no object. A change token joins once per local entry.</summary>
internal interface IDetachableTopic<out T> where T : IEvent
{
    /// <summary>Subscribes the observer as <see cref="ITopic{T}.Subscribe"/> does, with nothing to dispose. False when the topic cannot, and then it did not subscribe.</summary>
    bool TryAttach(ITopicObserver<T> observer);

    /// <summary>Removes an attached observer. It works on a disposed topic, and removing an observer that already left does nothing.</summary>
    void Detach(ITopicObserver<T> observer);

    /// <summary>
    /// Subscribes an observer that stands in for the keyed observers of many keys, when the topic can tell it every event and every loss where it tells them:
    /// after the observers with a place and the observers of the event's key, and before the observers with no place.
    /// Null when the topic cannot promise that order, and then it did not subscribe.
    /// </summary>
    IDisposable? SubscribeAfterKeys(IObserver<T> observer);
}
