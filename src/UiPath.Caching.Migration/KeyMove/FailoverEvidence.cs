namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What shows a move that a Redis server failed over.</summary>
internal enum FailoverEvidence
{
    /// <summary>The replication id of the server.</summary>
    Strong,

    /// <summary>The mark the move keeps on the server, which needs no replication id.</summary>
    Simple,
}
