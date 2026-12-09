using UiPath.Caching.Broadcast;

namespace UiPath.Caching.Migration;

/// <summary>What an instance move group gives its caches for invalidation: the topics on each instance and the node's listening side.</summary>
/// <param name="Source">The topics on the source, which the caches publish and listen on in place of the library's; null keeps the library's.</param>
internal sealed record InstanceTransport(ITopicProvider Destination, InstanceListening Listening, ITopicProvider? Source = null);
