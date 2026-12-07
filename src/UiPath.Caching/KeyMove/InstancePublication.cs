using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>What an instance promotion publishes, under which fence, and the replacement fence.</summary>
/// <param name="SourceExpiry">
/// The absolute expiry SNAP read on the source's clock, or -1 or -3 for none. A forward copy records it, and a later unit compares it with its own snapshot's,
/// on that same clock. It never sets the copy's deadline, which stays on the target's clock.
/// </param>
/// <param name="Witnessed">The witness of the source the target held at VCHK; the publish refuses once that witness holds anything else.</param>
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
