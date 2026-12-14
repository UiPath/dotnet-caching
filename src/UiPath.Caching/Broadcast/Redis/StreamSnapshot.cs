namespace UiPath.Caching.Broadcast.Redis;

internal sealed record StreamSnapshot(
    RedisKey Stream,
    long Length,
    long ConsumerGroupCount,
    long RadixTreeKeys,
    long RadixTreeNodes,
    IReadOnlyList<GroupSnapshot> Groups,
    long SampledAt,
    long LeaseEnds);
