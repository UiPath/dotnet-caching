namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Whether a node may work on a group with the failover evidence it uses now.</summary>
internal enum EvidenceVerdict
{
    Go,

    /// <summary>The node is about to change to the mode of the group.</summary>
    Wait,

    /// <summary>The node cannot use the mode of the group.</summary>
    Lost,
}
