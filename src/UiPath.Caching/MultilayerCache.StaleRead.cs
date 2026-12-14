using UiPath.Caching.Config;

namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    private const string SourceLocal = "local";
    private const string SourceRedis = "redis";

    private static readonly ConditionalWeakTable<CachePolicy, CachePolicy> StaleReadsOff = [];

    private StaleReadMeter? _staleReads;
    private int _staleReadsIgnoredWarned;

    private StaleReadMeter StaleReads => Volatile.Read(ref _staleReads) ?? CreateStaleReads();

    /// <summary><paramref name="policy"/> with stale reads off and every other field as it is: an inner entry read must never answer an expired value as found. The same instance when the option is not on.</summary>
    internal static CachePolicy ForInnerRead(CachePolicy policy) =>
        policy.FailSafeAllowStaleReads == true ? StaleReadsOff.GetValue(policy, static p => WithStaleReadsOff(p)) : policy;

    private static CachePolicy WithStaleReadsOff(CachePolicy policy)
    {
        var off = CachePolicyMerger.Merge(new CachePolicy { FailSafeAllowStaleReads = false }, policy);

        // The merger leaves out the resolved write serializer, which the inner read still needs.
        return CachePolicyMerger.WriteSerializerOf(policy) is { } serializer ? CachePolicyMerger.WithWriteSerializer(off, serializer) : off;
    }

    /// <summary>The entry a caller gets for an inner read: a miss that carries an expired copy reaches it as the plain miss, without the copy.</summary>
    private static ICacheEntry<T?> PublicMiss<T>(ICacheEntry<T?> entry) =>
        entry is IStaleMiss miss ? (ICacheEntry<T?>)miss.Miss : EntryValidators.PublicEntry(entry);

    /// <summary>Whether a plain read under <paramref name="policy"/> may return the expired copy that the shared tier confirmed on the master. Warns once when the policy asks for it and the cache cannot serve it, unless the policy turned fail-safe off.</summary>
    private bool ServesStaleReads(CachePolicy policy)
    {
        if (policy.FailSafeAllowStaleReads != true || policy.FailSafeEnabled == false)
        {
            return false;
        }

        if (StaleRead.Wanted(policy) && StaleCopy.Wanted(policy) && StaleEligible && _sharesObservedClock)
        {
            return true;
        }

        WarnStaleReadsIgnored(StaleReadsIgnoredReason(policy));
        return false;
    }

    private string StaleReadsIgnoredReason(CachePolicy policy)
    {
        if (!StaleRead.Wanted(policy))
        {
            return "the policy has FailSafeEnabled off";
        }

        if (!StaleCopy.Wanted(policy))
        {
            return "the policy has FailSafeDistributedEnabled off";
        }

        if (!HearsPeers)
        {
            return "it hears no peer events";
        }

        return StaleEligible
            ? "its shared tier uses another TimeProvider"
            : "its shared tier does not hand back expired copies (RedisCacheOptions.EntryMetadataEnabled is off, or the tier is not Redis)";
    }

    /// <summary>The key's kept value for a plain read under <paramref name="policy"/> on a cache with no shared inner tier, or null. It neither reads nor starts a cooldown.</summary>
    private StaleReadEntry<T>? ReadKept<T>(CacheKey cacheKey, CachePolicy policy)
    {
        if (policy.FailSafeEnabled != true)
        {
            // A policy that turned fail-safe off, a named one that inherits the option among them, has nothing to warn about.
            if (policy.FailSafeEnabled is null)
            {
                WarnStaleReadsIgnored(StaleReadsIgnoredReason(policy));
            }

            return null;
        }

        // A value the tier evicted before its deadline is kept too; it is not stale until the deadline passes.
        var name = _entryBuilder.KeyStrategy.GetCacheKey<T>(cacheKey).Name;
        if (!TryGetStale<T>(name, policy, out var value, out var kept) || _clock.GetUtcNow() < value.LocalDeadline)
        {
            return null;
        }

        StaleReads.Served(SourceLocal);
        return new StaleReadEntry<T>(EntryValidators.PublicEntry(kept), value.LocalDeadline);
    }

    /// <summary>The twin of <see cref="GetInnerAsync{T}(CacheEntryOptions, CachePolicy, bool)"/> for a read that may return the confirmed expired copy. It never asks the kept values.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> GetInnerOrStaleAsync<T>(CacheEntryOptions options, CachePolicy policy, bool checkLocal = true)
    {
        var entry = await GetCacheEntryInnerAsync<T>(options, policy, checkLocal).ConfigureAwait(false);
        if (entry.Found)
        {
            return entry.Value;
        }

        return ServedCopy<T>(entry, policy) is { } stale ? stale.Value : default;
    }

    /// <summary>The twin of <see cref="GetCacheEntryInnerAsync{T}(CacheEntryOptions, CachePolicy, bool)"/> for a read that may return the confirmed expired copy, as a public entry.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<ICacheEntry<T?>> GetCacheEntryInnerOrStaleAsync<T>(CacheEntryOptions options, CachePolicy policy, bool checkLocal = true)
    {
        var entry = await GetCacheEntryInnerAsync<T>(options, policy, checkLocal).ConfigureAwait(false);
        return ServedCopy<T>(entry, policy) ?? PublicMiss(entry);
    }

    /// <summary>The stale answer for a miss that carries a copy within this caller's bounds, or null.</summary>
    private StaleReadEntry<T>? ServedCopy<T>(ICacheEntry<T?> entry, CachePolicy policy)
    {
        if (entry is not IStaleMiss miss || !StaleRead.Serves(miss, policy, _clock))
        {
            return null;
        }

        StaleReads.Served(SourceRedis);
        return new StaleReadEntry<T>(EntryValidators.PublicEntry(miss.Kept), miss.LogicalExpiration);
    }

    private StaleReadMeter CreateStaleReads()
    {
        Interlocked.CompareExchange(ref _staleReads, new StaleReadMeter(Name, Telemetry, _clock, _logger), null);
        return _staleReads;
    }

    /// <summary>Warns once when a call-site policy allows stale reads that this cache cannot serve; the read then answers as without the option.</summary>
    private void WarnStaleReadsIgnored(string reason)
    {
        if (Interlocked.Exchange(ref _staleReadsIgnoredWarned, 1) == 0)
        {
            LogStaleReadsIgnored(Name, reason);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cache {Cache} ignores FailSafeAllowStaleReads: {Reason}, so its reads return no expired value.")]
    private partial void LogStaleReadsIgnored(string cache, string reason);
}
