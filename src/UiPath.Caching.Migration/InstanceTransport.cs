using UiPath.Caching.Broadcast;

namespace UiPath.Caching.Migration;

/// <summary>What an instance move group gives its caches for invalidation on the destination: the topics there and the node's listening side.</summary>
internal sealed record InstanceTransport(ITopicProvider Destination, InstanceListening Listening);
