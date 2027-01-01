namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The index entry that a witnessed write records, and the digest key of the set that write extends.</summary>
internal readonly record struct WitnessIndex(RedisKey Key, RedisValue Member, RedisKey? Digest = null)
{
    /// <summary>The sets a write's effect takes and checks in its script; null for an effect that does neither. The watched path never does: its writer asks before the first step.</summary>
    public EvidenceRoom? Room { get; init; }
}
