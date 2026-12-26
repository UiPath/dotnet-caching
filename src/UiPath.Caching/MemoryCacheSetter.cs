using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

internal abstract partial class MemoryCacheSetter(
    string cacheName,
    IChangeTokenFactory changeTokenFactory,
    ITopicProvider topicProvider,
    IMemoryCache memoryCache,
    ILogger logger,
    TimeProvider clock,
    IMultilayerCacheOptions cacheOptions,
    IMemoryCacheOptions memoryCacheOptions,
    ICachingTelemetryProvider telemetryProvider,
    KeyMasker? masker = null,
    bool ignoreSubscriptionGaps = false
        )
{

    private const string EventRefreshMetadataFailed = "Caching." + nameof(MemoryCacheSetter) + "." + nameof(RefreshMetadata) + ".Failed";
    private const string PropCacheKey = "CacheKey";
    private const string PropTopicKey = "TopicKey";
    private const string PropTransportId = "TransportId";
    private readonly KeyMasker _masker = masker ?? KeyMasker.Off;

    // A custom factory cannot be told the cache keeps entries over a subscription gap, so it is handed a topic that hides one.
    private readonly System.Runtime.CompilerServices.ConditionalWeakTable<ITopic<ICacheEvent>, ITopic<ICacheEvent>> _gapFiltered = [];

    // What the built-in factory's tokens for this cache share, asked of it once.
    private object? _tokenContext;

    private long _writes;

    // Bound once: a method group allocates a delegate at every conversion.
    private Action<object?>? _refreshMetadata;
    private Action<object?, bool>? _invalidating;
    private Func<object?, bool>? _peerRefresh;

    /// <summary>How many local writes have committed, counted as each one returns: a caller that read it before its own read of the tier, and missed a value, sees it move once that value's write has returned.</summary>
    internal long Writes => Volatile.Read(ref _writes);

    /// <summary>Told which keys a received event invalidated, so the tier below can read them from the master for a moment.</summary>
    internal ISharedTier? Invalidations { get; init; }

    /// <summary>Told the name of each key a peer's event invalidated, to drop its local entry again after a delay; not told of a loss, which clears everything.</summary>
    internal Action<string>? RepeatInvalidation { get; init; }

    /// <summary>Takes a peer's write to a held key for a background refresh; false drops the entry.</summary>
    internal Func<RefreshMetadataState, bool>? PeerRefresh { get; init; }

    /// <summary>On a layered string cache with a shared tier: an event never rebuilds the entry it changes.</summary>
    internal bool DropsOnRefreshEvent { get; init; }

    /// <summary>The library's own factory made the memory cache; one of another factory may track linked entries, whose tokens an entry made from them needs.</summary>
    internal bool OwnMemoryCache { get; init; }

    /// <summary>Records the local deadline for snapshots on a local-only string cache.</summary>
    internal bool RecordsLocalDeadline { get; init; }

    /// <summary>Hands each extendable item the memory cache's entry that stores it, for <see cref="TryExtendLocal{TOptions}"/>.</summary>
    internal bool HoldsMemoryEntry { get; init; }

    /// <summary>Told when the token of an entry a peer's write refreshes changes, for any reason.</summary>
    internal Action<RefreshMetadataState>? PeerRefreshChanged { get; init; }

    /// <summary>Told, with the key and the entry, when an entry's token changes, before anything refreshes it; the flag is true for a peer's refresh that rebuilds the entry.</summary>
    internal Action<string, ICacheEntry, bool>? TokenChanged { get; init; }

    /// <summary>Told the entry a peer's refresh changed and the one built from it, before that one is stored.</summary>
    internal Action<ICacheEntry, ICacheEntry>? Linked { get; init; }

    /// <summary>The key's local turns, for a cache whose writes may land while a peer's refresh rebuilds its entry.</summary>
    internal BackgroundWrites? Turns { get; init; }

    /// <summary>On a cache with no shared tier: nothing brings a value back, so a rebuild gives way only to a change of its own key.</summary>
    internal bool OnlyTier { get; init; }

    protected TimeProvider Clock { get; } = clock;

    protected virtual bool AppliesPeerUpdates => false;

    private ICacheEntrySizeProvider SizeProvider { get; } = memoryCacheOptions.SizeProvider ?? new DefaultCacheEntrySizeProvider();

    /// <summary>Generic over the options so the caches' option structs come in as they are, not boxed into the interface.</summary>
    public bool Set<TOptions>(TOptions options, ICacheEntry item, Type entryType, TimeSpan? maxExpiration, PeerRefreshTarget? refresh = null)
        where TOptions : ICacheEntryOptions =>
        Set(options, item, entryType, maxExpiration, refresh, out _, out _);

    /// <summary>Stores <paramref name="item"/> as the key's entry; <paramref name="commit"/>, when given, is told the memory cache's entry, for <see cref="TryExtend{TOptions}"/>.</summary>
    public bool Set<TOptions>(TOptions options, ICacheEntry item, Type entryType, TimeSpan? maxExpiration, PeerRefreshTarget? refresh, out DateTimeOffset deadline, out long size, StaleValues? kept = null, LocalCommit? commit = null)
        where TOptions : ICacheEntryOptions
    {
        deadline = options.Expiration;
        size = 0;
        ICacheChangeToken? token = null;
        try
        {
            var topic = topicProvider.Create(options.TopicKey);

            // Over a shared tier an event never rebuilds the entry it changes, so the entry needs no token of its own until an event reaches it.
            if (DropsOnRefreshEvent && item is CacheEntryFactory.LocalEntry local && SetShared(options, item, local, entryType, maxExpiration, refresh, topic, kept, commit, out deadline, out size) is { } shared)
            {
                return shared;
            }

            RefreshMetadataState? state = null;
            if (changeTokenFactory is IMaskedChangeTokenFactory masked)
            {
                state = new RefreshMetadataState(options.CacheKey, options.TopicKey, item, entryType, maxExpiration, options.CallerKey, refresh);
                var context = _tokenContext ??= masked.CreateContext(cacheName, _masker, ignoreSubscriptionGaps);
                token = masked.Create(options.CacheKey, topic, entryType, options.CallerKey, context, state);
            }
            else
            {
                token = changeTokenFactory.Create(options.CacheKey, TopicForCustomFactory(topic), cacheName, entryType);
            }

            // The null token never changes and owns nothing to dispose, so it is not wired to the entry: the wiring costs a token list, a callback list and a thread-pool task per eviction.
            var wired = !ReferenceEquals(token, NullCacheChangeToken.Instance);
            if (wired)
            {
                state ??= new RefreshMetadataState(options.CacheKey, options.TopicKey, item, entryType, maxExpiration, options.CallerKey, refresh);
                Wire(token, state);
            }

            // Filled in place rather than through MemoryCacheEntryOptions, which is copied into the entry and discarded.
            // The entry is committed when disposed, and only once its value is set, so a throw before that stores nothing.
            var entry = memoryCache.CreateEntry(options.CacheKey.Name);
            try
            {
                entry.AbsoluteExpiration = deadline = GetCacheExpiration(options.Expiration, maxExpiration);
                if (wired)
                {
                    AttachToken(entry, token, item, kept);
                }

                if (memoryCacheOptions.SizeLimit.HasValue)
                {
                    entry.Size = size = SizeProvider.GetSize(EntryValidators.PublicEntry(item));
                }

                kept?.RegisterEviction(entry);

                if (item is ILocalEntry recorded)
                {
                    RecordLocalEntry(entry, recorded, deadline);
                }

                if (HoldsMemoryEntry && item is CacheEntryFactory.ExtendableEntry extendable)
                {
                    HandOver(entry, extendable, options.Expiration, deadline);
                }

                entry.Value = item;
                commit?.Hold(entry, state);
            }
            finally
            {
                Commit(entry, options.CacheKey.Name);
            }

            // The cache detaches, and so disposes, the token of an entry it replaces or removes. An entry that lost the commit to a concurrent write, or expired on insert, is released only by its eviction callback on the thread pool, and a rewritten key piles those up while the pool is busy: released here instead.
            if (wired && !(memoryCache.TryGetValue(options.CacheKey.Name, out var current) && ReferenceEquals(current, item)))
            {
                Release(token);
            }

            // After the commit, not before: a write that began before a reader counted, and committed after the reader missed it, must still move the count.
            Interlocked.Increment(ref _writes);
            return true;
        }
        catch (Exception ex)
        {
            Release(token);
            memoryCache.Remove(options.CacheKey.Name);
            LogSetLocalFailed(ex, LoggedKey.For(_masker, options.CallerKey, options.CacheKey.Name, entryType));
            return false;
        }
    }

    /// <summary>The size the tier charges <paramref name="item"/>; zero in a tier with no size limit.</summary>
    public long SizeOf(ICacheEntry item) => memoryCacheOptions.SizeLimit.HasValue ? SizeProvider.GetSize(EntryValidators.PublicEntry(item)) : 0;

    /// <summary>The deadline the tier gives an entry written now.</summary>
    internal DateTimeOffset DeadlineFor(DateTimeOffset expiration, TimeSpan? maxExpiration) => GetCacheExpiration(expiration, maxExpiration);

    /// <summary>
    /// Gives the entry that <paramref name="commit"/> stored the deadline a new store of <paramref name="item"/> would get, in place: the entry keeps its token, its callbacks and its size.
    /// False, with nothing stored, when the deadline has passed or the entry is no longer the key's: the caller then stores the item again.
    /// </summary>
    internal bool TryExtend<TOptions>(TOptions options, ICacheEntry item, LocalCommit commit, TimeSpan? maxExpiration, out DateTimeOffset deadline, out long size)
        where TOptions : ICacheEntryOptions
    {
        deadline = GetCacheExpiration(options.Expiration, maxExpiration);
        size = 0;
        // A store would expire on insert; it is left to do so, and to tell its eviction as it does.
        if (commit.Entry is not { } held || deadline <= Clock.GetUtcNow())
        {
            return false;
        }

        held.AbsoluteExpiration = deadline;

        // Checked after the move: an entry that left before it, on its old deadline or for any other reason, is stored again, as a second store would have done.
        if (!(memoryCache.TryGetValue(options.CacheKey.Name, out var current) && ReferenceEquals(current, item)))
        {
            return false;
        }

        commit.State?.MaxExpiration = maxExpiration;

        if (memoryCacheOptions.SizeLimit.HasValue)
        {
            size = held.Size ?? 0;
        }

        // Only a cache over a shared tier moves an entry, and it records no local deadline.
        Interlocked.Increment(ref _writes);
        return true;
    }

    /// <summary>
    /// Moves the deadline of the entry the key holds to the one a new store would get, in place, with nothing stored.
    /// False when the key has no extendable entry, the deadline has passed or the entry left the key meanwhile.
    /// <paramref name="item"/> is the item of an entry that was moved, also when it then left the key; null when nothing moved.
    /// </summary>
    internal bool TryExtendLocal<TOptions>(TOptions options, TimeSpan? maxExpiration, out ICacheEntry? item)
        where TOptions : ICacheEntryOptions
    {
        item = null;
        if (!memoryCache.TryGetValue(options.CacheKey.Name, out var found) || found is not CacheEntryFactory.ExtendableEntry extendable)
        {
            return false;
        }

        var deadline = GetCacheExpiration(options.Expiration, maxExpiration);
        if (deadline <= Clock.GetUtcNow())
        {
            return false;
        }

        // Against a second store of the item, so the entry, its deadline and the expiration stay those of one writer.
        // Callers hold this object and may lock it too, which delays a refresh and the entry's eviction callback, so nothing in here calls out.
        lock (extendable)
        {
            if (extendable.MemoryEntry is not { } held)
            {
                return false;
            }

            held.AbsoluteExpiration = deadline;
            extendable.MoveExpiration(options.Expiration);
            if (RecordsLocalDeadline)
            {
                ((ILocalEntry)extendable).LocalDeadline = deadline;
            }

            // Pairs with a token's callback, which marks the entry and then expires it: either this sees the mark, or its deadline comes first.
            Interlocked.MemoryBarrier();
            if (((ILocalEntry)extendable).TokenChanged)
            {
                held.AbsoluteExpiration = DateTimeOffset.MinValue;
                return false;
            }
        }

        // Every extendable entry is a typed one, which is an ICacheEntry.
        item = (ICacheEntry)extendable;

        // Checked after the move: a write or a removal that landed meanwhile wins.
        return memoryCache.TryGetValue(options.CacheKey.Name, out var current) && ReferenceEquals(current, extendable);
    }

    internal void RefreshMetadata(object? state)
    {
        if (state is RefreshMetadataState metadataState)
        {
            if (Turns is null || !OnlyTier || !Renews(metadataState.Token))
            {
                RefreshOver(metadataState);
                return;
            }

            // Exact where a stripe's count is shared: a neighbour's change must not cost the value.
            var name = metadataState.CacheKey.Name;
            var watch = Turns.BeginFill(name);
            try
            {
                Turns.Track();
                Changed(metadataState, renews: true);
                if (metadataState.Token is not IPeerAwareToken { LeftUnchanged: true })
                {
                    RefreshMetadata(metadataState, watch);
                }
            }
            finally
            {
                Turns.EndFill(name, watch);
            }
        }
    }

    protected abstract ICacheEntryOptions CreateEntry(RefreshMetadataState metadataState, CancellationToken cancellationToken);

    /// <summary>True when the entry was updated in place of being dropped; a cache that cannot apply a peer's update drops.</summary>
    protected virtual bool TryApplyPeerUpdate(RefreshMetadataState metadataState, PeerUpdate update) => false;

    protected virtual void Renewed(ICacheEntry held, ICacheEntry renewed) => Linked?.Invoke(held, renewed);

    private static void PostEviction(object key, object? value, EvictionReason reason, object? state) =>
        Release(state);

    /// <summary>Gives the memory cache's entry the token of a wired write, and the callback that releases the token when the entry leaves.</summary>
    private static void AttachToken(Microsoft.Extensions.Caching.Memory.ICacheEntry entry, ICacheChangeToken token, ICacheEntry item, StaleValues? kept)
    {
        // The cache's lists make room for four items on their first one. Sized to what this write adds.
        Reserve(entry.ExpirationTokens, item is ILocalEntry { Observed.IsSet: true } ? 2 : 1);
        entry.ExpirationTokens.Add(token);
        Reserve(entry.PostEvictionCallbacks, kept is null ? 1 : 2);
        entry.RegisterPostEvictionCallback(PostEviction, token);
    }

    /// <summary>Only for the empty list the memory cache hands out. Any other list of a custom cache is left as it is.</summary>
    private static void Reserve<T>(IList<T> items, int count)
    {
        if (items is List<T> { Count: 0 } list && list.Capacity < count)
        {
            list.Capacity = count;
        }
    }

    /// <summary>Unsubscribes the token. Disposing it again, as its eviction callback will, is a no-op.</summary>
    private static void Release(object? token)
    {
        if (token is IDisposable disposable)
        {
            disposable.Dispose();
        }
    }

    private void HandOver(Microsoft.Extensions.Caching.Memory.ICacheEntry entry, CacheEntryFactory.ExtendableEntry item, DateTimeOffset expiration, DateTimeOffset deadline)
    {
        // Not yet in the cache on its first store, so no other thread has it.
        // No path stores one item twice on a cache with no distributed tier today; the locked branch keeps the item consistent if one ever does.
        if (item.MemoryEntry is null)
        {
            item.MemoryEntry = entry;
            return;
        }

        lock (item)
        {
            item.MemoryEntry = entry;
            item.MoveExpiration(expiration);
            // Stamped again: an extension may have run since the first stamp.
            if (RecordsLocalDeadline)
            {
                ((ILocalEntry)item).LocalDeadline = deadline;
            }
        }
    }

    /// <summary>Stamps the local deadline on an entry that records it, and bounds the memory cache's entry by what the item observed.</summary>
    private void RecordLocalEntry(Microsoft.Extensions.Caching.Memory.ICacheEntry entry, ILocalEntry recorded, DateTimeOffset deadline)
    {
        if (RecordsLocalDeadline)
        {
            // Stamp the stored entry in place because it is compared by reference.
            // A promoted entry is rewritten in its key's turn, so the later write wins.
            recorded.LocalDeadline = deadline;
        }

        if (recorded.Observed is { IsSet: true } observed)
        {
            // Every store of the item carries it again, so the copy leaves at its bound however often it is rewritten.
            entry.ExpirationTokens.Add(new FreshUntilToken(Clock, observed.FreshUntil));
        }
    }

    /// <summary>The key changed on the master whatever the event carried; a replica may still hold the old value, which the local tier would cache again.</summary>
    private void Wire(ICacheChangeToken token, RefreshMetadataState state)
    {
        state.Token = token;
        if ((Invalidations != null || RepeatInvalidation != null) && token is IPeerAwareToken source)
        {
            source.RegisterInvalidatingCallback(_invalidating ??= Invalidating, state);
        }

        if (state.Refresh is not null && PeerRefresh is not null && token is IPeerAwareToken peerRefresh)
        {
            peerRefresh.RegisterPeerRefresh(_peerRefresh ??= RefreshOnPeerWrite, state);
        }

        token.RegisterChangeCallback(_refreshMetadata ??= RefreshMetadata, state);
        if (AppliesPeerUpdates && token is IPeerAwareToken peer)
        {
            HandlePeerUpdates(peer, state);
        }
    }

    // Its own method, so only a cache that applies peer updates pays for the closure. In Wire the compiler would create it on every write.
    private void HandlePeerUpdates(IPeerAwareToken token, RefreshMetadataState held) =>
        token.PeerUpdateHandler = update => TryApplyPeerUpdate(held, update);

    private void Invalidating(object? state, bool eventsLost)
    {
        if (eventsLost)
        {
            Invalidations?.InvalidatedAll();
        }
        else if (state is RefreshMetadataState metadataState)
        {
            Invalidations?.Invalidated(metadataState.CacheKey);
            RepeatInvalidation?.Invoke(metadataState.CacheKey.Name);
        }
    }

    private bool RefreshOnPeerWrite(object? state) =>
        state is RefreshMetadataState { Refresh: not null } held && PeerRefresh?.Invoke(held) == true;

    // Over a shared tier the copy is dropped, as on a removal: the next read takes the tier's own expiration.
    private bool Renews(ICacheChangeToken token) => !DropsOnRefreshEvent && (token.MetadataHasChanged || token.Expiration is not null);

    private void Changed(RefreshMetadataState state, bool renews)
    {
        // First, so a fail-safe keep that runs after the token fired sees it, whatever its eviction tells later.
        (state.CacheEntity as ILocalEntry)?.MarkTokenChanged();
        TokenChanged?.Invoke(state.CacheKey.Name, state.CacheEntity, renews);
        if (state.Refresh is not null)
        {
            PeerRefreshChanged?.Invoke(state);
        }
    }

    private void RefreshOver(RefreshMetadataState state)
    {
        var renews = Renews(state.Token);
        // Before anything looks the key up, which would expire the entry and release its token; the mark first, so a change after the check refuses the rebuild.
        var mark = renews && Turns is not null ? Turns.MarkInTurn(state.CacheKey.Name) : BackgroundWrites.Untracked;
        var left = renews && state.Token is IPeerAwareToken { Released: true };
        Changed(state, renews);
        if (!left)
        {
            RefreshMetadata(state, mark);
        }
    }

    private ITopic<ICacheEvent> TopicForCustomFactory(ITopic<ICacheEvent> topic) =>
        ignoreSubscriptionGaps ? _gapFiltered.GetValue(topic, static t => new GapFilteringTopic(t)) : topic;

    private void RefreshMetadata(RefreshMetadataState metadataState, long mark)
    {
        var token = metadataState.Token;
        // A custom factory's token cannot report before it changes: reported late rather than not at all.
        if (token is not IPeerAwareToken)
        {
            Invalidations?.Invalidated(metadataState.CacheKey);
        }

        if (!Renews(token))
        {
            return;
        }

        bool set = default;

        try
        {
            using var cts = new CancellationTokenSource(cacheOptions.Timeout, Clock);
            var options = CreateEntry(metadataState, cts.Token);
            var newEntry = metadataState.CacheEntity.NewEntry(options.Expiration, options.Metadata);
            // Same value, new expiry or metadata: the entry it replaces keeps its tracking, and its last read still counts.
            if (metadataState.CacheEntity is ILocalEntry held && newEntry is ILocalEntry renewed)
            {
                renewed.Track(held.IsTracked);
                if (held.LastRead is not ILocalEntry.NeverRead and var lastRead)
                {
                    renewed.MarkRead(lastRead);
                }
            }

            Renewed(metadataState.CacheEntity, newEntry);
            set = Rebuild(options, newEntry, metadataState, mark);

        }
        catch (Exception ex)
        {
            LogRefreshFailed(ex, LoggedKey.For(_masker, metadataState.CallerKey, metadataState.CacheKey.Name, metadataState.EntryType));
        }
        finally
        {
            if (!set)
            {
                RefreshFailed(metadataState);
            }
        }

    }

    private void RefreshFailed(RefreshMetadataState held) =>
        telemetryProvider.TryTrackEvent(EventRefreshMetadataFailed,
        [
            new(PropCacheKey, held.CacheKey),
            new(PropTopicKey, held.TopicKey),
            new(PropTransportId, held.Token.TransportId ?? string.Empty),
        ]);

    // A key this node wrote or removed since the mark, or is writing, is left to that write: only a rebuild that failed answers false. Never waits for the key's local turn, since the token's callback may hold a lock the turn waits for.
    private bool Rebuild(ICacheEntryOptions options, ICacheEntry renewed, RefreshMetadataState held, long mark)
    {
        var name = held.CacheKey.Name;
        if (Turns is null)
        {
            return Set(options, renewed, held.EntryType, held.MaxExpiration, held.Refresh);
        }

        if (!OnlyTier)
        {
            return Turns.TryFill(name, mark, this, setter => setter.Set(options, renewed, held.EntryType, held.MaxExpiration, held.Refresh)) != false;
        }

        // Not left for later when the turn is taken: until it is stored, nothing here holds the value or hears of the key.
        return Turns.TryExclusive(name, this, setter => setter.StoreRenewed(options, renewed, held, mark))
            ?? Set(options, renewed, held.EntryType, held.MaxExpiration, held.Refresh);
    }

    /// <summary>In the key's local turn, where nothing else has the value: stores the rebuilt entry unless the key was written or removed since the event, or holds another entry. False only when the store failed.</summary>
    private bool StoreRenewed(ICacheEntryOptions options, ICacheEntry renewed, RefreshMetadataState held, long watch)
    {
        var name = held.CacheKey.Name;
        if (!Turns!.FillIntact(name, watch) || memoryCache.TryGetValue(name, out _))
        {
            return true;
        }

        if (!Set(options, renewed, held.EntryType, held.MaxExpiration, held.Refresh))
        {
            return false;
        }

        // Pairs with the token's next change: either this sees it, or its callback finds the rebuilt entry.
        Interlocked.MemoryBarrier();
        if (!Renews(held.Token))
        {
            memoryCache.Remove(name);
        }

        return true;
    }

    private DateTimeOffset GetCacheExpiration(DateTimeOffset expiration, TimeSpan? maxExpiration)
    {
        if (maxExpiration.HasValue)
        {
            var maxExp = Clock.ToDateTimeOffset(maxExpiration.Value);
            if (expiration > maxExp)
            {
                return maxExp;
            }
        }

        return expiration;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Unable to set local memory for {CacheKey}")]
    private partial void LogSetLocalFailed(Exception exception, LoggedKey cacheKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Unable to refresh cache cacheKey {CacheKey}")]
    private partial void LogRefreshFailed(Exception exception, LoggedKey cacheKey);
}
