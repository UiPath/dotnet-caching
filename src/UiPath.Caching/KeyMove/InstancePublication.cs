using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>What an instance promotion publishes, under which fence, and the replacement fence.</summary>
internal readonly record struct InstancePublication(
    RedisValue Fence,
    RedisValue Value,
    long Life,
    long CapturedAt,
    bool OnlyIfAbsent,
    string NewFence,
    long FenceTtlMilliseconds,
    string Token,
    long SourceExpiry,
    RedisValue[] Witnessed);
