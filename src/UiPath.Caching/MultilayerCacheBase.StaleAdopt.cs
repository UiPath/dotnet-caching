namespace UiPath.Caching;

/// <summary>Adopting the expired copy a stale miss of the shared tier carries, so a cold node can fall back to it when its generator fails.</summary>
public abstract partial class MultilayerCacheBase
{
    private const int StaleMissStripes = 1024;
    private int _staleCopyIgnoredWarned;
    private int _staleCopySizeWarned;

    // Per stripe of keys, the UTC ticks until which a peer may still hold a copy from a stale miss this cache read; made at the first one.
    private long[]? _staleMissUntil;

    private protected bool HearsPeers => _topicProvider is not NullTopicProvider;

    /// <summary>Whether the cache receives peer events and its shared tier can return an expired copy.</summary>
    private protected bool StaleEligible => HearsPeers && _innerTier.GivesStaleCopies;

    private protected virtual string StaleCopyIgnoredReason =>
        HearsPeers ? "its shared tier does not hand back expired copies (RedisCacheOptions.EntryMetadataEnabled is off, or the tier is not Redis)" : "it hears no peer events";

    /// <summary>Warns once when a policy requests a copy this cache cannot adopt.</summary>
    private protected void WarnStaleCopyIgnored()
    {
        if (Volatile.Read(ref _staleCopyIgnoredWarned) == 0 && Interlocked.Exchange(ref _staleCopyIgnoredWarned, 1) == 0)
        {
            LogStaleCopyIgnored(Name, StaleCopyIgnoredReason);
        }
    }

    /// <summary>Notes that peers may hold the copy of <paramref name="miss"/> until it ends, so a fill that replaces it is announced.</summary>
    private protected void NoteStaleMiss(string name, IStaleMiss miss)
    {
        var stripes = Volatile.Read(ref _staleMissUntil);
        if (stripes is null)
        {
            Interlocked.CompareExchange(ref _staleMissUntil, new long[StaleMissStripes], null);
            stripes = Volatile.Read(ref _staleMissUntil)!;
        }

        ref var slot = ref stripes[StaleMissStripe(name)];
        var until = miss.Until.UtcTicks;
        var seen = Volatile.Read(ref slot);
        while (seen < until)
        {
            var prior = Interlocked.CompareExchange(ref slot, until, seen);
            if (prior == seen)
            {
                return;
            }

            seen = prior;
        }
    }

    /// <summary>Whether a peer may still hold a copy of the key from a stale miss this cache read.</summary>
    private protected bool MayHoldStaleCopy(string name) =>
        Volatile.Read(ref _staleMissUntil) is { } stripes && _clock.GetUtcNow().UtcTicks < Volatile.Read(ref stripes[StaleMissStripe(name)]);

    /// <summary>Keeps the copy of <paramref name="miss"/> as the key's fail-safe value, unless a peer change or lost events since <paramref name="epoch"/> and <paramref name="change"/>, or a newer kept value, refuse it.</summary>
    private protected void AdoptStale(string name, TopicKey topic, IStaleMiss miss, long epoch, long change, CachePolicy policy)
    {
        // Bounds measured on another clock than the cache's cannot be served by it.
        if (policy.FailSafeEnabled != true || !Keeps(miss.Kept))
        {
            return;
        }

        long size;
        try
        {
            size = LocalSize(miss.Kept);
        }
        catch (Exception ex)
        {
            // As a local write the size provider fails: the copy is not kept, and the read goes on.
            if (Volatile.Read(ref _staleCopySizeWarned) == 0 && Interlocked.Exchange(ref _staleCopySizeWarned, 1) == 0)
            {
                LogStaleCopySizeFailed(ex, Name);
            }
            else
            {
                LogStaleCopySizeFailedAgain(ex, Name);
            }

            return;
        }

        var stale = Volatile.Read(ref _stale) ?? CreateStale();
        InLocalTurn(
            name,
            (Stale: stale, Name: name, Topic: topic, Miss: miss, Size: size, Epoch: epoch, Change: change),
            static s => s.Stale.KeepExpired(s.Name, s.Topic, s.Miss.Kept, s.Miss.LogicalExpiration, s.Miss.Until, s.Size, s.Epoch, s.Change) is not null);
    }

    private protected virtual long LocalSize(ICacheEntry entry) => 0;

    private static int StaleMissStripe(string name) => (int)((uint)StringComparer.Ordinal.GetHashCode(name) % StaleMissStripes);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cache {Cache} ignores FailSafeDistributedEnabled: {Reason}, so it never falls back to the expired copy in Redis.")]
    private partial void LogStaleCopyIgnored(string cache, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cache {Cache} could not size the expired copy from Redis, so it does not keep it.")]
    private partial void LogStaleCopySizeFailed(Exception ex, string cache);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Cache {Cache} could not size the expired copy from Redis, so it does not keep it.")]
    private partial void LogStaleCopySizeFailedAgain(Exception ex, string cache);
}
