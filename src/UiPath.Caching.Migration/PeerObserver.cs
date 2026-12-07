using UiPath.Caching.Broadcast;

namespace UiPath.Caching.Migration;

/// <summary>Evicts on a peer's key event; anything that says events were or may have been missed clears the cache's local entries.</summary>
/// <param name="skipRouters">Drops the events of every router node too: on a direct cache's topic, a router's events are the copies of what this node hears on the router's own topic.</param>
internal sealed class PeerObserver(Uri ownSource, Action<string> evict, Action clear, bool skipRouters = false) : IObserver<ICacheEvent>, IMissedEventsObserver
{
    /// <summary>The query pair every router stack adds to its source identity.</summary>
    private static readonly string RouterStackQuery = $"stack={Uri.EscapeDataString(RouterServiceCollectionExtensions.StackName)}";

    public void OnNext(ICacheEvent value)
    {
        if (value.SameSource(ownSource) || (skipRouters && IsRouter(value.Source)))
        {
            return;
        }

        if (!string.Equals(value.Type, KnownEventTypes.TopicInvalidated, StringComparison.OrdinalIgnoreCase) && value.Key is { Length: > 0 } key)
        {
            evict(key);
        }
        else
        {
            clear();
        }
    }

    public void OnEventsMissed(MissedEventsReason reason) => clear();

    public void OnError(Exception error) => clear();

    public void OnCompleted() => clear();

    // Read from the text, since Uri does not split out a URN's query. Only the whole pair counts: a stack named UiPath.Caching.Migration2 is not a router.
    private static bool IsRouter(Uri? source)
    {
        var text = source?.OriginalString;
        var start = text?.IndexOf('?', StringComparison.Ordinal) ?? -1;
        if (start < 0)
        {
            return false;
        }

        var query = text.AsSpan(start + 1);
        foreach (var pair in query.Split('&'))
        {
            if (query[pair].Equals(RouterStackQuery, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }
}
