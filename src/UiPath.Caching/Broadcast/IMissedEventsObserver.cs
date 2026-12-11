namespace UiPath.Caching.Broadcast;

/// <summary>An observer a subject can expire, without ending its subscription, when events meant for it were lost. A subject may call it from another thread than <see cref="IObserver{T}.OnNext"/> and more than once for one loss, so expiring must be idempotent.</summary>
public interface IMissedEventsObserver
{
    void OnEventsMissed(MissedEventsReason reason);
}
