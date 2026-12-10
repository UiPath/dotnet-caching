using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Redis;

public class RedisCacheOptions : ICacheOptions
{
    public bool Enabled { get; set; } = true;

    public TimeSpan? DefaultExpiration { get; set; } = CachePolicy.DefaultDistributedExpiration;

    public string KeyPrefix { get; set; } = string.Empty;

    public ICacheEntryFactory? EntryFactory { get; set; }

    public ICacheKeyStrategy? CacheKeyStrategy { get; set; }

    public IRedisKeyStrategyFactory? RedisKeyStrategyFactory { get; set; }

    /// <summary>Joins app, keyspace and name with this format instead of <see cref="CacheOptions.Separator"/>; null keeps today's keys. Names are composed as before.</summary>
    /// <remarks>Set in code only, for example to <see cref="RedisKeyFormat.Dollar"/>: configuration cannot bind it, since a format has no public constructor and is made by <see cref="RedisKeyFormat.Create(char, bool)"/>.</remarks>
    public RedisKeyFormat? KeyFormat { get; set; }

    public bool? ConnectionMonitorEnabled { get; set; }

    public bool CacheNullValues { get; set; }

    public bool KeyReadTelemetryEnabled { get; set; }

    /// <summary>
    /// Wait for the server to apply a refresh rather than sending it fire-and-forget. Off by default, keeping
    /// the round trip off the sliding-expiration path. Fire-and-forget makes a refresh unverifiable:
    /// <c>RefreshAsync</c> returns <see langword="false"/> either way, a rejection is neither logged nor
    /// retried, and the new deadline is not yet in effect when the call returns.
    /// </summary>
    public bool AwaitRefresh { get; set; }

    /// <summary>
    /// Read a value and its expiration with one read-only script (<c>EVAL_RO</c>) on Redis 7 and later, which allocates
    /// less than a MULTI/EXEC transaction. Off by default: the script costs the server several times a plain GET and PTTL, which is what a read sends instead (as it does before Redis 7). When on, and on a server that cannot run the script,
    /// reads switch to the GET and PTTL pair: they switch to it for good, with a warning, if the first script fails for any reason,
    /// or later if the server refuses one as unknown or not permitted. Set to <see langword="true"/> to send the script.
    /// A rewrite for <c>Serializer.MigrateOnRead</c> follows it too: it sends a script only when this is on, and that script needs write-capable <c>EVAL</c>/<c>EVALSHA</c> (it runs on Redis 6 too), else it sends a transaction.
    /// </summary>
    public bool ReadScriptsEnabled { get; set; }

    /// <summary>
    /// Which node answers a read. <see cref="RedisReadFrom.Master"/> by default: the master answers in about a third of a replica's
    /// time and cannot return a key it has already removed, as a lagging replica can right after an invalidation; a replica answers only while no master is reachable. With
    /// <see cref="RedisReadFrom.Replica"/>, a key this node wrote, or heard invalidated through a live local entry, within <see cref="MasterReadWindow"/> still reads from the master.
    /// </summary>
    public RedisReadFrom ReadFrom { get; set; } = RedisReadFrom.Master;

    /// <summary>
    /// With <see cref="RedisReadFrom.Replica"/>, how long a key this node wrote or saw invalidated keeps reading from the master; 1 second by default.
    /// It must exceed the expected replica lag. A fire-and-forget refresh (<see cref="AwaitRefresh"/> off) starts the window when it is queued, not when it lands.
    /// </summary>
    public TimeSpan MasterReadWindow { get; set; } = RecentTouches.DefaultWindow;

    /// <summary>
    /// Whose clock judges an entry frame (see <see cref="EntryMetadataEnabled"/>): a frame with a stale window on a value read, and the key's deadline in the value on an entry read. <see cref="FrameClock.Server"/> by default: the read asks the server for the key's TTL in the same step.
    /// <see cref="FrameClock.Client"/> sends one <c>GET</c> with no <c>PTTL</c> and judges the frame by its own expiration against this node's UTC clock, which is faster and allocates less but trusts the clocks of the writing and reading nodes to agree.
    /// A reader behind the writer by some skew serves a value that long past its expiration, never past the key's own TTL; a reader ahead misses that long early. A <c>GET</c> answered just before the key ends can arrive after it, so a frame can be served for up to one round trip plus the skew after its key has expired, never past the frame's own expiration. A windowed frame whose expiration is the Never sentinel is a miss; a finite one on a key without a TTL is served until its own expiration. A <c>Client</c> read is sent to the primary only (<c>DemandMaster</c>), so it fails while the primary is unreachable and never reads a replica. With <see cref="ReadFrom"/> set to <see cref="RedisReadFrom.Replica"/> the option is ignored, with one warning when the cache is built. A value read still serves a value without a stale window while its key exists. With <see cref="EntryMetadataEnabled"/> and an open frame write gate, <c>Client</c> also stores the key's deadline in each value without a stale window, which makes it 11 bytes larger. An entry read, and so the Redis read of a layered cache after a local miss, is then one <c>GET</c> (one <c>MGET</c> for a batch) with no <c>PTTL</c>. The entry's expiration is the deadline in the value, judged on this node's clock. A layered reader behind the writer keeps its local copy up to the skew longer, never past its own read cap. On an entry read, a reader ahead asks the server with one <c>PTTL</c> once that deadline has passed on its clock. <c>ContainsAsync</c>, the TTL commands, batch value reads and a single-key <c>GetAsync</c> under <c>FailSafeAllowStaleReads</c> keep the server's clock either way.
    /// </summary>
    public FrameClock FrameClock { get; set; } = FrameClock.Server;

    /// <summary>How many fields of one hash a single Redis command carries; a hash call over more is split into commands of this size, so none blocks the server for long.</summary>
    /// <remarks>Each subset hash read includes the tags field. At a limit of 1, each command carries two fields, the requested field and the tag.</remarks>
    public int HashFieldBatchSize { get; set; } = 1000;

    /// <summary>Delete a value whose format header no registered serializer owns, once it is counted as unreadable; on by default. Off, the read is still a counted miss and the key is left in place until a write replaces it, as a <c>GetOrAdd</c> does after its generator runs.</summary>
    /// <remarks>
    /// Off, <c>TryAddAsync</c> returns false and <c>ContainsAsync</c> returns true for such a key until it expires or a <c>Set</c> or <c>GetOrAdd</c> replaces it.
    /// The classification applies to string values only; hash values are never removed.
    /// With an empty registry and serializer metrics on, every write records a json serializer-write metric and reads take the header-sniff path.
    /// </remarks>
    public bool RemoveUnreadable { get; set; } = true;

    /// <summary>Off by default (<see langword="null"/>). When set, a remove leaves a tombstone that lives this long, so a fill whose generator started before the remove does not put the value back.</summary>
    /// <remarks>
    /// Every read treats the tombstone as a miss. A fill after a generator refuses to write over a tombstone written after that generator started, or one whose age cannot be told, and a tombstone older than the generator is replaced.
    /// Set it to the longest generator time; it must be positive, and the same on every node that shares the keys. The key lives this long after a remove, about thirty bytes per removed key.
    /// Fenced: the value a generator makes, stored by the layered caches and by the Redis-only string cache, <c>GetOrAdd</c> in every overload, including a replacement of bytes no serializer can read, which is a compare-and-set. A refresh never changes a tombstone. Not fenced: hash caches, which are still deleted, an explicit <c>Set</c>, <c>TryAdd</c> and <c>SetIfChanged</c>, and a generator that outlives the grace.
    /// A node that does not set it reads a tombstone as a miss and leaves it, but a fill on that node writes over it. An eviction policy that evicts keys with a TTL (<c>volatile-*</c> or <c>allkeys-*</c>) can drop a tombstone, as can a failover that loses it, which then fences nothing.
    /// </remarks>
    public TimeSpan? RemoveTombstone { get; set; }

    /// <summary>Off by default. Stamps each string entry with the writing node's clock, and each removal's tombstone, so a later replay of a write that missed the shared tier can tell a newer write or removal from an older one.</summary>
    /// <remarks>
    /// Needs <see cref="EntryMetadataEnabled"/>, <see cref="RemoveTombstone"/> and format negotiation that is not forced. Every node that shares the keys must be this build or later: an older build reads a stamped entry as an unreadable value, which is a miss on every read and, with a serializer registry and <see cref="RemoveUnreadable"/>, a delete. To roll back, turn it off, wait out the longest TTL, then roll back.
    /// A node stamps only while its clock is known to be within one second of the server's, from the server time the node list reads already return: the ordering is as good as that bound. A set is stamped as it is stored, and a get-or-add or a fill when its generator started, so a removal that lands while the generator runs wins a replay. It costs 8 bytes per framed entry, or 11 where no frame was needed, and each stamped write checks the clock sample and the gate (three monotonic reads) and reads the clock once, a read or a hit does none of it. With the option on every string value is a frame, so <c>MigrateOnRead</c> skips them.
    /// </remarks>
    public bool WriteStamp { get; set; }

    /// <summary>Enables entry frame writes when format negotiation allows them. Off by default.</summary>
    public bool EntryMetadataEnabled { get; set; }

    /// <summary>How many keys the Redis-only cache holds of the sets and removals the router's library path made while Redis was down, to send them again once it is back. Zero or less (the default) keeps none.</summary>
    /// <remarks>
    /// Needs <see cref="WriteStamp"/>, or the router's own rule that frames only the writes of a group that has cut over to the library's format: it throws at the first build without either. Only the router's library path keeps writes on this cache; the cache's own writes report failure as before.
    /// A replay is one script per key on the server: a set wins only when its stamp is more than 2 seconds above the stored stamp, or the key is gone, and a removal writes its tombstone when the stored stamp is not newer. A stored value with no stamp is never overwritten.
    /// </remarks>
    public int DisconnectedWriteReplayLimit { get; set; }

    public FormatNegotiationOptions FormatNegotiation { get; set; } = new();

    /// <summary>Set by the router in code, never bound from configuration.</summary>
    internal LibraryFrameRule? LibraryFrames { get; set; }

    /// <summary>Whether any write of this stack may be framed: the option is on, or the router frames the writes of its cut-over groups.</summary>
    internal bool FramesInUse => EntryMetadataEnabled || LibraryFrames is not null;

    internal InstanceMoveOptions? InstanceMove { get; set; }

    /// <summary>The format of the node list and the stream maintainer's keys while a format move runs; null follows <see cref="KeyFormat"/>.</summary>
    internal RedisKeyFormat? PinnedKeyFormat { get; set; }

    /// <summary>Member-wise copy, so a caller can vary one setting without mutating the DI singleton.</summary>
    internal RedisCacheOptions ShallowCopy()
    {
        var copy = (RedisCacheOptions)MemberwiseClone();
        copy.FormatNegotiation = FormatNegotiation.Clone();
        return copy;
    }
}
