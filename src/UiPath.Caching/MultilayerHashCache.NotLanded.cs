using System.Collections.Immutable;

namespace UiPath.Caching;

internal sealed partial class MultilayerHashCache
{
    // Held copies with fields of a write the inner tier did not take, or of a hash it had lost, marked under the key's merge lock. They stay as the fallback while it takes no writes; once a merge lands, they are not the hash it left.
    private readonly ConditionalWeakTable<object, LostWrites> _notLanded = [];

    /// <summary>One write of a hash to the inner tier: counted when peers add its fields in place, and a merge over a copy held here so that it tells whether it found a hash. A write that was not asked, or a tier that cannot tell, reads as one that found none.</summary>
    private ValueTask<VersionedWrite> WriteHashAsync<T>(in InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, PeerFieldLimits limits, CancellationToken token)
    {
        var inner = new HashCacheEntryOptions(options.Expiration, null, options.Metadata, options.SetOption);
        if (_versioned is { } versioned)
        {
            return versioned.SetVersionedAsync<T?>(options.CacheKey, values, inner, policy, limits, token);
        }

        // Asked only over a copy, the one thing the answer can keep. A copy kept after this look, and before an awaited merge lands, goes when it does.
        return options.Partial && _innerCache is ISharedHashTier tier && MayHold(options.CacheKey.Name)
            ? tier.MergeUncountedAsync<T?>(options.CacheKey, values, inner, policy, token)
            : WritePlainAsync(_innerCache.SetAsync<T?>(options.CacheKey, values, inner, policy, token));

        [AsyncMethodBuilder(typeof(Pooled<>))]
        static async ValueTask<VersionedWrite> WritePlainAsync(ValueTask<bool> writing) => new(await writing.ConfigureAwait(false), 0, null);
    }

    /// <summary><see cref="MultilayerCacheBase.LinkBuilt"/>, and <paramref name="to"/> takes the mark of <paramref name="from"/> with its fields.</summary>
    // Under the key's merge lock, or in a token's callback, which takes no lock: its entry is stored only when no write of the key is in flight or has ended since.
    private void LinkMade(object? from, object to)
    {
        LinkBuilt(from, to);
        if (from is not null && _notLanded.TryGetValue(from, out var lost))
        {
            _notLanded.AddOrUpdate(to, lost);
        }
    }

    /// <summary>What a keep marks its entry with; null for a write that landed. <paramref name="part"/> is what the write brings, null when that is the whole hash.</summary>
    private LostWrite? LostBy<T>(in InternalHashCacheEntryOptions options, IDictionary<string, T?>? part, TimeSpan? maxExpiration) =>
        options.NotLanded && _sharedInner
            ? new LostWrite(options.Order, part?.Keys, options.Metadata is not null, _localMemorySetter.DeadlineFor(options.Expiration, maxExpiration))
            : null;

    /// <summary>The entry a keep makes of <paramref name="value"/>, over <paramref name="held"/> if any.</summary>
    private ICacheEntry<IDictionary<string, T?>> MakeEntry<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> value, in LostWrite? lost, object? held = null)
    {
        var entry = CreateEntry(value, options);
        LinkMade(held, entry);
        if (lost is { } write)
        {
            Mark(entry, write);
        }

        return entry;
    }

    /// <summary>The write whose fields <paramref name="entry"/> was made of did not land: marks it, and what the key holds when that was made over it. What is made from either later takes the mark with it.</summary>
    private void MarkNotLanded(string name, object? entry, in LostWrite write)
    {
        if (entry is null || !_sharedInner)
        {
            return;
        }

        lock (MergeLock(name))
        {
            // Not found when a peer's refresh has just changed its token, and is about to make the next entry from it.
            Mark(entry, write);
            if (TryHeld(name, out var held))
            {
                if (held is not null && !ReferenceEquals(held, entry) && BuiltOver(held, entry))
                {
                    Mark(held, write);
                }

                return;
            }
        }

        // What the key holds may be made over it.
        ApplyLocal(name, (Cache: this, Name: name), static s => s.Cache.DropOverheard(s.Name));
    }

    private void Mark(object entry, in LostWrite write) =>
        _notLanded.AddOrUpdate(entry, new LostWrites(_notLanded.TryGetValue(entry, out var under) ? under : null, write));

    /// <summary>False when the memory cache throws, which must keep no write from the inner tier or its event from the peers: a copy may be held, and may be marked.</summary>
    private bool TryHeld(string name, out object? held)
    {
        held = null;
        try
        {
            _ = _memoryCache.TryGetValue(name, out held);
            return true;
        }
        catch (Exception)
        {
            return false;
        }
    }

    private bool MayHold(string name) => !TryHeld(name, out var held) || held is not null;

    /// <summary>The writes under the held copy that did not land; null when there is none. A look that throws reads as a mark older than any merge.</summary>
    private LostWrites? LostUnder(string name, out ICacheEntry? held)
    {
        held = null;
        if (!_sharedInner)
        {
            return null;
        }

        if (!TryHeld(name, out var found))
        {
            return LostWrites.Unknown;
        }

        held = found as ICacheEntry;
        return held is not null && _notLanded.TryGetValue(held, out var lost) ? lost : null;
    }

    /// <summary>In the key's local turn, for a merge that landed: whether the held copy can have fields that the hash it left has not, since a write under the copy did not land, or the merge found no hash. Not when such a write is newer than the merge: it is not lost while the copy stays, and a later merge that lands drops it.</summary>
    private bool LandedApart(LostWrites? lost, bool existed, long order) => _sharedInner && (lost is null ? !existed : lost.Newest <= order);

    /// <summary>In the key's local turn, for a background merge that landed apart from the held copy: drops it, with what was merged over it since. A whole write issued since is not made of the merge and stays.</summary>
    private void DropApart(string name, object? entry, long order)
    {
        if (entry is null)
        {
            // Not merged over the copy, which held another type or came later: only a mark tells that it is not the hash.
            if (LostUnder(name, out _) is not null)
            {
                DropOverheard(name);
            }
        }
        else if (!LeftToLater(name, entry, order))
        {
            DropReplacement(name, entry, renewed: false);
        }
    }

    /// <summary>Whether the held copy was made over <paramref name="entry"/> while another background write of the key waits: marked, it stays for that one to drop as it lands, or as the fallback when it does not.</summary>
    private bool LeftToLater(string name, object entry, long order)
    {
        if (!_background.Followed(name))
        {
            return false;
        }

        lock (MergeLock(name))
        {
            if (!TryHeld(name, out var held) || held is null || ReferenceEquals(held, entry) || !BuiltOver(held, entry))
            {
                return false;
            }

            // None of the merge's own fields is lost.
            Mark(held, new LostWrite(order, Array.Empty<string>(), false));
            return true;
        }
    }

    /// <summary>A merge that landed, over a copy with a newer write that did not: the copy takes what it brings, but for what the newer write wrote, and keeps its local deadline.</summary>
    private bool KeepUnderNewer<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> value, LostWrites lost, long order, CachePolicy policy)
    {
        var fields = new Dictionary<string, T?>(value.Count);
        foreach (var (field, written) in value)
        {
            if (!lost.Wrote(field, order))
            {
                fields.Add(field, written);
            }
        }

        if (lost.Described(order))
        {
            // The merge then takes the metadata of the copy.
            options.Metadata = null;
        }

        return (fields.Count == 0 && options.Metadata is null) || MemorySet(options, fields, lost.LocalDeadline - _clock.GetUtcNow(), policy: policy);
    }

    /// <param name="Order">When the write was issued.</param>
    /// <param name="Fields">What it wrote, null for the whole hash.</param>
    /// <param name="Metadata">Whether it brought metadata.</param>
    /// <param name="LocalDeadline">That of the copy it was kept in; none for a write that failed later.</param>
    private readonly record struct LostWrite(long Order, ICollection<string>? Fields, bool Metadata, DateTimeOffset? LocalDeadline = null);

    /// <summary>The writes under a held copy that did not land, by when they were issued. Never changed, since copies made from one another share it.</summary>
    private sealed class LostWrites
    {
        /// <summary>Of a copy that could not be looked at.</summary>
        public static readonly LostWrites Unknown = new(null, new LostWrite(0, Array.Empty<string>(), false));

        private readonly long _whole;
        private readonly long _described;
        private readonly ImmutableDictionary<string, long> _fields;

        /// <param name="under">Those the copy had before.</param>
        /// <param name="write">The one it has more.</param>
        public LostWrites(LostWrites? under, in LostWrite write)
        {
            var order = write.Order;
            Newest = Math.Max(under?.Newest ?? 0, order);
            LocalDeadline = write.LocalDeadline ?? under?.LocalDeadline ?? default;
            _whole = write.Fields is null ? Math.Max(under?._whole ?? 0, order) : under?._whole ?? 0;
            _described = write.Metadata ? Math.Max(under?._described ?? 0, order) : under?._described ?? 0;
            _fields = under?._fields ?? [];
            if (write.Fields is not { } fields)
            {
                return;
            }

            foreach (var field in fields)
            {
                _fields = _fields.SetItem(field, Math.Max(_fields.GetValueOrDefault(field), order));
            }
        }

        public long Newest { get; }

        /// <summary>That of the copy the last one kept while it was issued; passed when none was.</summary>
        public DateTimeOffset LocalDeadline { get; }

        /// <summary>Whether one issued after <paramref name="order"/> wrote the field.</summary>
        public bool Wrote(string field, long order) => _whole > order || _fields.GetValueOrDefault(field) > order;

        /// <summary>Whether one issued after <paramref name="order"/> brought metadata, or wrote the whole hash, which leaves none of an earlier write.</summary>
        public bool Described(long order) => Math.Max(_whole, _described) > order;
    }
}
