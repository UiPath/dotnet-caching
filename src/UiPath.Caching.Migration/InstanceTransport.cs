using UiPath.Caching.Broadcast;

namespace UiPath.Caching.Migration;

/// <summary>What an instance move group gives its caches for invalidation: the topics on each instance and the node's listening side.</summary>
internal sealed record InstanceTransport(ITopicProvider Destination, InstanceListening Listening, ITopicProvider? Source = null);
