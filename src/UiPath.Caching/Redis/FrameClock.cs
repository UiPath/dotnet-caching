namespace UiPath.Caching.Redis;

/// <summary>Whose clock judges the logical life of an entry frame with a stale window when a value is read.</summary>
public enum FrameClock
{
    /// <summary>The Redis server's TTL, read in the same step as the value. A frame ends at the earlier of its own expiration and the key's deadline less its window, so a writer's clock that runs ahead cannot keep a value past the key. A value read costs a read script or a transaction of <c>GET</c> and <c>PTTL</c>.</summary>
    Server = 0,

    /// <summary>The frame's own expiration, compared with this node's UTC clock. A value read is one <c>GET</c> with no <c>PTTL</c>. The frame's expiration was written by another node's clock, so skew between the two moves the end of the frame: a reader behind the writer serves a value up to the skew past its expiration, never past the key's own TTL, which is at most the stale window later; a reader ahead of the writer misses early. A read can serve a frame for up to one round trip plus the skew after its key has expired, never past the frame's own expiration. Sent to the primary only. Ignored with <c>ReadFrom</c> set to <c>Replica</c>, and a layered cache over the provider keeps the server's clock.</summary>
    Client = 1,
}
