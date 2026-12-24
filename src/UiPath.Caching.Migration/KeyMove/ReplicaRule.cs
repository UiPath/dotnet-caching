namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a barrier needs before a write on one server counts as done.</summary>
internal enum ReplicaRule
{
    /// <summary>ROLE must list a replica, and WAIT must count one.</summary>
    Listed,

    /// <summary>As <see cref="Listed"/>, and a primary that lists none and never listed one needs no WAIT.</summary>
    ListedOrNone,

    /// <summary>WAIT must count one, whatever ROLE lists or whether it answers.</summary>
    Acknowledged,

    /// <summary>No WAIT: the write is done once the same connection is still bound to the primary.</summary>
    Unconfirmed,
}
