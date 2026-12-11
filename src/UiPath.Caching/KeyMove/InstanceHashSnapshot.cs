using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>A SNAP of a hash: the snapshot with the digest as its value, and the fields and values as raw bytes, alternating.</summary>
internal readonly record struct InstanceHashSnapshot(InstanceSnapshot Snapshot, RedisValue[] Entries, InstanceHashRefusal Refusal)
{
    internal static InstanceHashSnapshot Refused(InstanceHashRefusal refusal) => new(default, [], refusal);
}
