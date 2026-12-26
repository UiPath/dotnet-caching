namespace UiPath.Caching.Broadcast;

/// <summary>What a cache that keeps one observer on a topic for all its entries asks of its tokens' shared context, without the tokens' type argument.</summary>
internal interface ITokenContext
{
    /// <summary>The cache's tokens take an event of any type.</summary>
    bool TakesEveryType { get; }

    /// <summary>The cache keeps its entries over a subscription gap.</summary>
    bool IgnoreSubscriptionGaps { get; }

    /// <summary>Whether anything would show an ignored event: a debug log or a telemetry listener.</summary>
    bool TellsIgnored { get; }

    /// <summary>
    /// Told the identity of a token that did not join its topic, at the moment the token changes and under the token's lock, before any change callback.
    /// A memory cache stops serving the entry of a changed token at once; the cache that feeds such a token takes its entry out here.
    /// </summary>
    Action<object>? Changed { get; set; }

    /// <summary>Whether this node sent the event, decided as a token decides it.</summary>
    bool IsOwn(ICacheEvent cacheEvent);

    /// <summary>Logs and counts an event of this node for a key the cache holds, as the entry's own token does.</summary>
    void Ignored(ICacheEvent cacheEvent, ITopic<ICacheEvent> topic, Type? entryType);
}
