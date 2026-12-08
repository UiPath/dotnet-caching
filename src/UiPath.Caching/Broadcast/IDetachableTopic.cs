namespace UiPath.Caching.Broadcast;

/// <summary>A topic an observer can leave by itself, so its subscription costs no object. A change token joins once per local entry.</summary>
internal interface IDetachableTopic<out T> where T : IEvent
{
    /// <summary>Subscribes the observer as <see cref="ITopic{T}.Subscribe"/> does, with nothing to dispose. False when the topic cannot, and then it did not subscribe.</summary>
    bool TryAttach(ITopicObserver<T> observer);

    /// <summary>Removes an attached observer. It works on a disposed topic, and removing an observer that already left does nothing.</summary>
    void Detach(ITopicObserver<T> observer);
}
