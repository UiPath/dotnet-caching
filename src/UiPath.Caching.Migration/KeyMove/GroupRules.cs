namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a node does for one group right now, from its snapshot, its last known state and the clock.</summary>
internal sealed record GroupRules(
    bool Relevant,
    ReadRule Reads,
    WriteRule Writes,
    ActedState? Acting,
    TimeSpan? WriteWait,
    bool WithdrawAcks,
    bool Ready,
    IReadOnlyList<string> Alerts,
    IReadOnlySet<string>? Managed = null)
{
    public static GroupRules Unaffected { get; } = new(false, ReadRule.Follow, WriteRule.Follow, null, null, false, true, []);

    /// <summary>False for a cache registered on this node that the state does not manage: it keeps the router's per-group path and is never gated.</summary>
    public bool IsManaged(string cacheId) => Managed is null || Managed.Contains(cacheId);
}
