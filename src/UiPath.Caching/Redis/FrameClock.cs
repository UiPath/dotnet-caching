namespace UiPath.Caching.Redis;

/// <summary>Whose clock judges the end of an entry frame: a frame with a stale window on a value read, and the key's deadline in the value on an entry read.</summary>
public enum FrameClock
{
    /// <summary>The Redis server's TTL, read in the same step as the value. A frame ends at the earlier of its own expiration and the key's deadline less its window, so a writer's clock that runs ahead cannot keep a value past the key. A value read costs a read script or a transaction of <c>GET</c> and <c>PTTL</c>.</summary>
    Server = 0,

    /// <summary>The frame's own expiration, compared with this node's UTC clock. A value read is one <c>GET</c> with no <c>PTTL</c>. The frame's expiration was written by another node's clock, so skew between the two moves the end of the frame: a reader behind the writer serves a value up to the skew past its expiration, never past the key's own TTL, which is at most the stale window later; a reader ahead of the writer misses early. A read can serve a frame for up to one round trip plus the skew after its key has expired, never past the frame's own expiration. A value read still serves a value without a stale window while its key exists. With <c>EntryMetadataEnabled</c> and an open frame write gate, each write of a value without a stale window also stores the key's deadline in the value, which makes it 11 bytes larger. An entry read is then one <c>GET</c> (one <c>MGET</c> for a batch) with no <c>PTTL</c>, judged by that deadline on this node's clock. A layered cache over the provider reads Redis this way after a local miss. A layered reader behind the writer keeps its local copy up to the skew longer, never past its own read cap. On an entry read, a reader ahead asks the server with one <c>PTTL</c> once the deadline has passed on its clock. Sent to the primary only. Ignored with <c>ReadFrom</c> set to <c>Replica</c>.</summary>
    Client = 1,
}
