namespace UiPath.Caching.Broadcast;

/// <summary>An observer of every event and loss on the topic, told before the other observers and once more after them.</summary>
internal interface IFirstObserver<in T> : IObserver<T> where T : IEvent
{
    /// <summary>What <see cref="Told"/> gets when <see cref="Telling"/> threw.</summary>
    const long Unknown = -1;

    /// <summary>An event is about to reach the other observers. What it returns comes back with <see cref="Told"/>.</summary>
    long Telling(T value)
    {
        OnNext(value);
        return 0;
    }

    /// <summary>The other observers were told of the event, whatever they threw.</summary>
    void Told(T value, long telling)
    {
    }

    /// <summary>A loss is about to reach the other observers; <see cref="Lost"/> always follows.</summary>
    void Losing(MissedEventsReason reason) => (this as IMissedEventsObserver)?.OnEventsMissed(reason);

    /// <summary>The other observers were told of the loss, whatever they threw.</summary>
    void Lost()
    {
    }
}
