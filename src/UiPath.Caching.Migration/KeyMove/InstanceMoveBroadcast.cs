namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMoveBroadcast(InstanceBroadcast Source, InstanceBroadcast Destination, bool DestinationPubSubOptIn, bool ClearsOnGap);
