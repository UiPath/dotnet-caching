namespace UiPath.Caching.Migration;

/// <summary>The application's adapter over its older client's invalidation channel: the router publishes writes, deletes and clears through it and evicts on what it delivers.</summary>
public interface IChannelBridge
{
    /// <summary>Publishes the message in the older client's format without blocking, and honours <paramref name="cancellationToken"/>, which the router cancels at its source timeout. Carry <see cref="BridgeMessage.Origin"/> if the format can.</summary>
    ValueTask PublishAsync(BridgeMessage message, CancellationToken cancellationToken);

    /// <summary>Delivers every received message to <paramref name="onMessage"/>, which only evicts, returns at once and may run on several threads. Disposing the result stops delivery; a Subscribe that throws is called again later.</summary>
    IDisposable Subscribe(Action<BridgeMessage> onMessage);
}
