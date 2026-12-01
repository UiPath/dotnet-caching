using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A peer with its own local tier that uses only the older store and invalidation channel.</summary>
internal sealed class LegacyCachePeer
{
    private readonly string _cacheName;
    private readonly ISourceCache<Item> _source;
    private readonly ConcurrentDictionary<string, Item> _local = new(StringComparer.Ordinal);

    public LegacyCachePeer(string cacheName, ISourceCache<Item> source)
    {
        _cacheName = cacheName;
        _source = source;
        Bridge = new FakeChannelBridge { OnPublished = Receive };
    }

    public FakeChannelBridge Bridge { get; }

    public bool ChannelDown { get; set; }

    public bool HasLocal(string key) => _local.ContainsKey(key);

    public async ValueTask<Item?> ReadAsync(string key, CancellationToken cancellationToken)
    {
        if (_local.TryGetValue(key, out var item))
        {
            return item;
        }

        var read = await _source.GetAsync(key, cancellationToken);
        if (read.Kind == ReadOutcome.Found && read.Value is { } value)
        {
            _local[key] = value;
        }

        return read.Value;
    }

    public async ValueTask RemoveAsync(string key, CancellationToken cancellationToken)
    {
        (await _source.RemoveAsync(key, cancellationToken)).Outcome.Should().Be(WriteOutcome.Committed);
        _local.TryRemove(key, out _);
        if (!ChannelDown)
        {
            Bridge.Deliver(new BridgeMessage(BridgeMessageKind.Key, _cacheName, key));
        }
    }

    private void Receive(BridgeMessage message)
    {
        if (ChannelDown || message.CacheName != _cacheName)
        {
            return;
        }

        switch (message.Kind)
        {
            case BridgeMessageKind.Key when message.Key is { } key:
                _local.TryRemove(key, out _);
                break;
            case BridgeMessageKind.Clear:
                _local.Clear();
                break;
        }
    }
}
