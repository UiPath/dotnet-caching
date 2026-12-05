namespace UiPath.Caching.KeyMove;

internal sealed record InstanceMoveBroadcast(InstanceBroadcast Source, InstanceBroadcast Destination, bool DestinationPubSubOptIn, bool ClearsOnGap);
