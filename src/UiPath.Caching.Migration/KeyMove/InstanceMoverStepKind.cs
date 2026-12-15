namespace UiPath.Caching.Migration.KeyMove;

internal enum InstanceMoverStepKind
{
    /// <summary>A page was scanned and its keys handled; the next step goes on at once, at the host's pace.</summary>
    Moving,

    /// <summary>The mover waits: the state is held, the destination lacks headroom, or a reading is not available. The pass is kept.</summary>
    Waiting,

    /// <summary>The state is neither a durable copying state nor a forward done state before <c>lswept</c>; the pass was dropped.</summary>
    Stopped,

    /// <summary>A pass ended without a certificate; the next one has started.</summary>
    PassEnded,

    /// <summary>A confirming pass ended clean and moved nothing; the certificate is issued and another confirming pass has started.</summary>
    Drained,

    /// <summary>The sweep is certified and verified and <c>lswept</c> is stored; the leader closes the claim next.</summary>
    Swept,
}
