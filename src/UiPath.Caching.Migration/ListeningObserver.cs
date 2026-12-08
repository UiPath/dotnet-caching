using UiPath.Caching.Broadcast;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Passes on the events of one instance only while the node listens there; a sign of missed events always goes on, since it only clears.</summary>
internal sealed class ListeningObserver(RecordSide side, InstanceListening listening, PeerObserver inner) : IObserver<ICacheEvent>, IMissedEventsObserver
{
    public void OnNext(ICacheEvent value)
    {
        if (listening.Takes(side))
        {
            inner.OnNext(value);
        }
    }

    public void OnEventsMissed(MissedEventsReason reason) => inner.OnEventsMissed(reason);

    public void OnError(Exception error) => inner.OnError(error);

    public void OnCompleted() => inner.OnCompleted();
}
