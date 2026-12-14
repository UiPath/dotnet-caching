namespace UiPath.Caching.Broadcast.Redis;

internal sealed record GroupSnapshot(
    string Name,
    long? Lag,
    long Pending,
    long? EntriesRead,
    long ConsumerCount,
    DateTimeOffset? LastDelivered,
    double? ConsumersMaxIdleSeconds,
    long? ConsumersPending);
