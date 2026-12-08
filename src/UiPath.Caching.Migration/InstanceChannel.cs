using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Broadcast;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>A cache's own topic on the destination of its instance move: the publisher there, the subscription that takes its events while the node listens there, and the cache's place in the switch clear.</summary>
internal sealed class InstanceChannel : IDisposable
{
    private readonly Func<StateRecord?> _state;
    private readonly CacheEventPublisher _publisher;
    private readonly TopicKey _topic;
    private readonly IDisposable _subscription;
    private readonly IDisposable _registration;

    private InstanceChannel(Func<StateRecord?> state, CacheEventPublisher publisher, TopicKey topic, ITopic<ICacheEvent> handle, IDisposable subscription, IDisposable registration)
    {
        _state = state;
        Handle = handle;
        _publisher = publisher;
        _topic = topic;
        _subscription = subscription;
        _registration = registration;
    }

    /// <summary>The state the node adopted for the group, which says where to publish; null when none is known.</summary>
    public StateRecord? State => _state();

    /// <summary>The cache's topic on the destination, whose subscription state counts in the cache's own.</summary>
    public ITopic<ICacheEvent> Handle { get; }

    public static InstanceChannel Open(InstanceTransport transport, Func<StateRecord?> state, string eventName, TopicKey topic, ICacheEventFactory events, PeerObserver peers, Action clearLocal)
    {
        var publisher = new CacheEventPublisher(eventName, transport.Destination, events, NullLogger.Instance);
        var handle = transport.Destination.Create(topic);
        var subscription = handle.Subscribe(new ListeningObserver(RecordSide.Dst, transport.Listening, peers));
        return new InstanceChannel(state, publisher, topic, handle, subscription, transport.Listening.Register(clearLocal));
    }

    /// <summary>Publishes the removal of <paramref name="key"/>, or the clear of the cache when it is null, on the destination.</summary>
    public ValueTask<bool> PublishAsync(string? key, TimeProvider clock) =>
        key is null
            ? _publisher.TopicInvalidatedAsync(_topic)
            : _publisher.CacheRemovedAsync(new RouterEntryOptions(key, _topic, clock.GetUtcNow()), entryType: null);

    public void Dispose()
    {
        _registration.Dispose();
        _subscription.Dispose();
    }
}
