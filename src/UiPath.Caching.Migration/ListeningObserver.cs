using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Passes on the events of one instance only while the node listens there. A sign of missed events always goes on, since it only clears, and so does a clear from the other side, as such a sign.</summary>
internal sealed class ListeningObserver(RecordSide side, InstanceListening listening, PeerObserver inner) : IObserver<ICacheEvent>, IMissedEventsObserver, IInvalidationEventObserver
{
    public void OnNext(ICacheEvent value)
    {
        if (listening.Takes(side))
        {
            inner.OnNext(value);
        }
        else if (string.Equals(value.Type, KnownEventTypes.TopicInvalidated, StringComparison.OrdinalIgnoreCase))
        {
            inner.OnEventsMissed(MissedEventsReason.Lost);
        }
    }

    public void OnEventsMissed(MissedEventsReason reason) => inner.OnEventsMissed(reason);

    public void OnError(Exception error) => inner.OnError(error);

    public void OnCompleted() => inner.OnCompleted();
}
