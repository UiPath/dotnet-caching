using System.Collections.Concurrent;

namespace UiPath.Caching;

/// <content>
/// One observer per topic for all the entries of a cache, in place of a change token per entry.
/// <para>
/// A store reads the generation of its key's stripe where a token of its own would have joined the topic. It commits under the
/// stripe's lock, and only when the generation still stands. The observer moves the generation under the same lock before it
/// looks the event's key up. So an event told at any moment of a store meets one of the two: the store finds its stripe moved and
/// keeps nothing, or the lookup finds the committed entry and takes it out.
/// </para>
/// <para>
/// The observer is told after the topic's observers with a place, among them the guard that refuses a fill from a read begun
/// before the event. A fill that holds its stripe when the guard is told has stored by the time the lookup runs.
/// </para>
/// </content>
internal abstract partial class MemoryCacheSetter
{
    private const int GenerationStripes = 1024;

    // Divides the stripes, so one lock covers whole stripes.
    private const int CommitLocks = 256;

    private readonly Lock _shareGate = new();

    // Made by the first store that can share; a cache that cannot never makes one.
    private Sharing? _sharing;
    private TopicShare? _lastShare;
    private bool _sharingOff;

    /// <summary>The stripe whose generation an event for the key moves: tests look for two keys that share one.</summary>
    internal static int StripeOf(string name) => Stripe(Hash(name));

    /// <summary>Ends every topic observer of the cache, before its memory cache is disposed. A store after this takes a token of its own.</summary>
    internal void EndSharing()
    {
        lock (_shareGate)
        {
            _sharingOff = true;
        }

        Volatile.Write(ref _lastShare, null);
        if (Volatile.Read(ref _sharing) is { } sharing)
        {
            foreach (var share in sharing.Shares.Values)
            {
                share.End();
            }

            sharing.Shares.Clear();
        }
    }

    /// <summary>What a store registered the entry with, here or in another cache.</summary>
    private static SharedRegistration? RegistrationOf(CacheEntryFactory.LocalEntry item) => item.Registration switch
    {
        SharedRegistration registration => registration,
        SharedEntryState held => held.Registration,
        _ => null,
    };

    private static int Hash(string name) => StringComparer.Ordinal.GetHashCode(name);

    private static int Stripe(int hash) => (int)((uint)hash % GenerationStripes);

    /// <summary>
    /// Stores <paramref name="item"/> with no token of its own, registered with its topic's observer.
    /// Null, with nothing stored, when this store cannot share: the caller then stores it with a token.
    /// </summary>
    private bool? SetShared<TOptions>(TOptions options, ICacheEntry item, CacheEntryFactory.LocalEntry local, Type entryType, TimeSpan? maxExpiration, PeerRefreshTarget? refresh, ITopic<ICacheEvent> topic, StaleValues? kept, LocalCommit? commit, out DateTimeOffset deadline, out long size)
        where TOptions : ICacheEntryOptions
    {
        deadline = options.Expiration;
        size = 0;

        // Once per item, and only for an entry kind with room for it: any other takes a token, and the cache joins no topic for it.
        if (!local.Registers || local.Registration is not null || Volatile.Read(ref _sharingOff) || (_sharing ?? StartSharing()) is not { } sharing)
        {
            return null;
        }

        var key = options.CacheKey;
        var name = key.Name;
        var hash = Hash(name);

        // Where a token of the entry's own would join the topic, and before the topic's observer joins it when this store is its first: an event or a loss told from here on moves what is read here.
        var generation = sharing.Generation(hash);
        if (ShareOf(sharing, topic, out var losses) is not { } share)
        {
            return null;
        }

        // An item that another store took meanwhile, here or in another cache, keeps what it holds and takes a token.
        if (!local.TryRegister(share.Registration(options.TopicKey, entryType, refresh, key, options.CallerKey), null))
        {
            return null;
        }

        var entry = memoryCache.CreateEntry(name);
        try
        {
            entry.AbsoluteExpiration = deadline = GetCacheExpiration(options.Expiration, maxExpiration);
            if (memoryCacheOptions.SizeLimit.HasValue)
            {
                entry.Size = size = SizeProvider.GetSize(EntryValidators.PublicEntry(item));
            }

            if (kept is not null)
            {
                // The cache's list makes room for four items on its first one. Sized to what this write adds.
                Reserve(entry.PostEvictionCallbacks, 1);
                kept.RegisterEviction(entry);
            }

            RecordLocalEntry(entry, local, deadline);
            commit?.Hold(entry);
        }
        catch
        {
            // Its value is not set, so nothing is committed.
            entry.Dispose();
            throw;
        }

        bool moved;
        lock (sharing.Lock(hash))
        {
            // Checked and committed in one step, under the lock the observer moves the generation under: the entry is never in the cache with an event before it that it has not met.
            moved = sharing.Moved(hash, generation) || share.Losses != losses;
            if (moved)
            {
                // What the key held leaves with it, as the memory cache takes it out for an entry whose token changed before the commit.
                memoryCache.Remove(name);
            }
            else
            {
                entry.Value = item;
            }

            // Committed when disposed, and only once its value is set.
            entry.Dispose();

            // An event of another thread waits for the lock before it looks the key up, and a loss before it walks the keys. Read again all the same, for one told on this thread from inside the commit: the lock lets its own thread in.
            if (!moved && (sharing.Moved(hash, generation) || share.Losses != losses))
            {
                moved = true;
                memoryCache.Remove(name);
            }
        }

        if (moved)
        {
            Missed(key, item, share.Losses != losses);
        }

        // After the commit, not before: a write that began before a reader counted, and committed after the reader missed it, must still move the count.
        Interlocked.Increment(ref _writes);
        return true;
    }

    /// <summary>Commits the entry of a store with a token of its own, under the lock a shared removal checks under once the cache shares.</summary>
    private void Commit(Microsoft.Extensions.Caching.Memory.ICacheEntry entry, string name)
    {
        if (Volatile.Read(ref _sharing) is not { } sharing)
        {
            entry.Dispose();
            return;
        }

        lock (sharing.Lock(Hash(name)))
        {
            entry.Dispose();
        }
    }

    private Sharing? StartSharing()
    {
        lock (_shareGate)
        {
            if (_sharingOff)
            {
                return null;
            }

            if (_sharing is { } started)
            {
                return started;
            }

            // The observer walks the memory cache's keys after a loss, and takes an entry out itself: only the library's own memory cache is known to list its keys, to need no token for that, and to hand no entry's token to an entry made from it.
            if (DropsOnRefreshEvent
                && OwnMemoryCache
                && memoryCache.GetType() == typeof(MemoryCache)
                && changeTokenFactory is IMaskedChangeTokenFactory masked
                && (_tokenContext ??= masked.CreateContext(cacheName, _masker, ignoreSubscriptionGaps)) is ITokenContext { TakesEveryType: true } context)
            {
                var sharing = new Sharing(this, masked, context, _tokenContext);
                context.Changed = identity => Hide(sharing, identity);
                Volatile.Write(ref _sharing, sharing);
                return sharing;
            }

            _sharingOff = true;
            return null;
        }
    }

    /// <summary>The topic's observer, the one used last when it is the topic's; null when the topic cannot have one. A loss told from here on is after <paramref name="losses"/>.</summary>
    private TopicShare? ShareOf(Sharing sharing, ITopic<ICacheEvent> topic, out long losses)
    {
        if (Volatile.Read(ref _lastShare) is { } last && ReferenceEquals(last.Topic, topic))
        {
            losses = last.Losses;
            return last;
        }

        return Subscribe(sharing, topic, out losses);
    }

    /// <summary>The topic's observer, made and joined to the topic by the first store under it; null when the topic cannot have one. A loss told while the store waits here, or while the observer joins, is after <paramref name="losses"/>.</summary>
    private TopicShare? Subscribe(Sharing sharing, ITopic<ICacheEvent> topic, out long losses)
    {
        // A topic of another kind: nothing is kept of it, since its provider may make one for each store.
        if (topic is not IDetachableTopic<ICacheEvent> detachable || sharing.Refusing.TryGetValue(topic, out _))
        {
            losses = 0;
            return null;
        }

        // Before the wait: a loss that ends during it has walked the keys without this store's.
        losses = sharing.Shares.TryGetValue(topic, out var known) ? known.Losses : 0;

        // One at a time: a store never gets an observer that has not joined its topic yet.
        lock (_shareGate)
        {
            if (_sharingOff)
            {
                return null;
            }

            if (!sharing.Shares.TryGetValue(topic, out var share) || !ReferenceEquals(share, known))
            {
                // One made since then: every loss it counts was told during the wait.
                losses = 0;
            }

            if (share is not null)
            {
                Volatile.Write(ref _lastShare, share);
                return share;
            }

            // Refused during the wait.
            if (sharing.Refusing.TryGetValue(topic, out _))
            {
                return null;
            }

            share = new TopicShare(sharing, topic);
            // Before it joins: a topic that completes while the observer joins removes it.
            sharing.Shares[topic] = share;
            IDisposable? subscription;
            try
            {
                subscription = detachable.SubscribeAfterKeys(share);
            }
            catch
            {
                sharing.Shares.TryRemove(new KeyValuePair<ITopic<ICacheEvent>, TopicShare>(topic, share));
                throw;
            }

            if (subscription is null)
            {
                // One that tells its observers in an order of its own: its entries take tokens.
                sharing.Shares.TryRemove(new KeyValuePair<ITopic<ICacheEvent>, TopicShare>(topic, share));
                sharing.Refusing.TryAdd(topic, share);
                return null;
            }

            share.Attach(subscription);
            if (!share.Ended)
            {
                Volatile.Write(ref _lastShare, share);
            }

            return share;
        }
    }

    /// <summary>An event reached the topic's observer, after the guard of the fills and after the tokens of the entries that have one.</summary>
    private void Heard(TopicShare share, Sharing sharing, ICacheEvent value)
    {
        if (share.Ended || value.Key is not { } name)
        {
            return;
        }

        try
        {
            if (sharing.Context.IsOwn(value))
            {
                // No token is made for the node's own events: only what the token of a held entry shows of them is kept.
                if (sharing.Context.TellsIgnored && Find(share, name) is { } own)
                {
                    sharing.Context.Ignored(value, share.Topic, RegistrationOf(own)?.EntryType);
                }

                return;
            }

            // Before the lookup: a store that this lookup does not find commits after the move, and so does not commit.
            sharing.Move(Hash(name));
            if (Find(share, name) is not { } item)
            {
                return;
            }

            if (Held(share, sharing, name, item) is { Token: IObserver<ICacheEvent> token })
            {
                // The token decides as one that had joined the topic: it hands a peer's write to the refresh, or changes.
                token.OnNext(value);
            }
            else
            {
                // Before the entry leaves, as a token tells it: a reader that misses it then takes the key from the primary.
                Told(new CacheKey(name, RegistrationOf(item)!.Casing));
                Drop(sharing, name, item);
                TokenChanged?.Invoke(name, (ICacheEntry)item, false);
            }
        }
        catch (ObjectDisposedException) when (share.Ended)
        {
            // The cache was disposed while the event was told.
        }
    }

    /// <summary>Events were lost, or the subscription had a gap: every entry registered with the observer is expired, as its own token would expire it.</summary>
    private void Lost(TopicShare share, Sharing sharing, MissedEventsReason reason)
    {
        if (share.Ended || (reason == MissedEventsReason.SubscriptionGap && sharing.Context.IgnoreSubscriptionGaps))
        {
            return;
        }

        // Before the walk: a store in flight that the walk does not meet finds the count moved.
        share.CountLoss();
        sharing.AwaitCommits();

        // Told while it joined its topic: no entry is registered with it yet.
        if (!share.InUse)
        {
            return;
        }

        var expired = 0;
        try
        {
            foreach (var key in ((MemoryCache)memoryCache).Keys)
            {
                if (key is string name
                    && memoryCache.TryGetValue(name, out var value)
                    && value is CacheEntryFactory.LocalEntry item
                    && Expired(share, sharing, name, item, reason, first: expired == 0))
                {
                    expired++;
                }
            }
        }
        catch (ObjectDisposedException) when (share.Ended)
        {
            // The cache was disposed while the loss was told.
        }

        if (expired > 0)
        {
            LogSharedLoss(share.Topic.TopicKey, expired);
        }
    }

    /// <summary>Whether the entry is registered with the observer; the loss then expired it.</summary>
    private bool Expired(TopicShare share, Sharing sharing, string name, CacheEntryFactory.LocalEntry item, MissedEventsReason reason, bool first)
    {
        if (!ReferenceEquals(RegistrationOf(item)?.Share, share))
        {
            return false;
        }

        if (item.Registration is SharedEntryState { State.Token: IMissedEventsObserver token } held && held.IsOf(name))
        {
            token.OnEventsMissed(reason);
            return true;
        }

        if (first)
        {
            Invalidations?.InvalidatedAll();
        }

        Drop(sharing, name, item);
        TokenChanged?.Invoke(name, (ICacheEntry)item, false);
        return true;
    }

    private void Completed(TopicShare share, Sharing sharing)
    {
        // Its entries stay until they expire, as the entries of tokens on a completed topic do.
        share.End();
        sharing.Shares.TryRemove(new KeyValuePair<ITopic<ICacheEvent>, TopicShare>(share.Topic, share));
        Interlocked.CompareExchange(ref _lastShare, null, share);
    }

    /// <summary>The key's entry, when it is registered with the observer.</summary>
    private CacheEntryFactory.LocalEntry? Find(TopicShare share, string name) =>
        memoryCache.TryGetValue(name, out var value) && value is CacheEntryFactory.LocalEntry item && ReferenceEquals(RegistrationOf(item)?.Share, share)
            ? item
            : null;

    /// <summary>
    /// The state and the token of an entry that an event reached; made by the first event, since most entries never get one.
    /// Null when they are of another key: an entry factory may give one entry to two keys, and the token hears only the key it was made for.
    /// </summary>
    private RefreshMetadataState? Held(TopicShare share, Sharing sharing, string name, CacheEntryFactory.LocalEntry item)
    {
        while (true)
        {
            switch (item.Registration)
            {
                case SharedEntryState held when ReferenceEquals(held.Registration.Share, share):
                    return held.IsOf(name) ? held.State : null;
                case SharedRegistration registration when ReferenceEquals(registration.Share, share):
                    var key = new CacheKey(name, registration.Casing);
                    var callerKey = registration.CallerKey.IsNull ? key : registration.CallerKey;
                    var state = new RefreshMetadataState(key, registration.TopicKey, (ICacheEntry)item, registration.EntryType, maxExpiration: null, callerKey, registration.Refresh);
                    var token = sharing.Factory.Create(name, share.Topic, registration.EntryType, callerKey, sharing.TokenContext, state, detached: true);
                    Wire(token, state);
                    if (item.TryRegister(new SharedEntryState(registration, state), registration))
                    {
                        return state;
                    }

                    // Another thread made them first.
                    break;
                default:
                    return null;
            }
        }
    }

    /// <summary>Told by a token that has no entry of the memory cache to hide, at the moment it changes: the memory cache stops serving the entry of a changed token at once, so the entry is taken out here, before the change is told.</summary>
    private void Hide(Sharing sharing, object identity)
    {
        if (identity is RefreshMetadataState held)
        {
            // Marked first, so a fail-safe keep that runs after this sees it, whatever the eviction tells later.
            (held.CacheEntity as ILocalEntry)?.MarkTokenChanged();
            Evict(sharing, held.CacheKey.Name, held.CacheEntity);
        }
    }

    /// <summary>What the entry's own token would have told of an event, or of a loss, that came while the entry was being stored.</summary>
    private void Missed(CacheKey key, ICacheEntry item, bool lost)
    {
        if (lost)
        {
            Invalidations?.InvalidatedAll();
        }
        else
        {
            Told(key);
        }

        (item as ILocalEntry)?.MarkTokenChanged();
        TokenChanged?.Invoke(key.Name, item, false);
    }

    private void Told(CacheKey key)
    {
        Invalidations?.Invalidated(key);
        RepeatInvalidation?.Invoke(key.Name);
    }

    /// <summary>Takes the entry out where no token of the key does it.</summary>
    private void Drop(Sharing sharing, string name, CacheEntryFactory.LocalEntry item)
    {
        // Marked first, so a fail-safe keep that runs after this sees it, whatever the eviction tells later.
        ((ILocalEntry)item).MarkTokenChanged();
        Evict(sharing, name, item);
    }

    /// <summary>Removes the key only while it holds <paramref name="item"/>. Every store of the cache commits under the same lock, so a newer entry is never removed in its place.</summary>
    private void Evict(Sharing sharing, string name, object item)
    {
        lock (sharing.Lock(Hash(name)))
        {
            if (memoryCache.TryGetValue(name, out var current) && ReferenceEquals(current, item))
            {
                memoryCache.Remove(name);
            }
        }
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Clear local cache: topic {Topic} lost invalidations, {Count} entries expired")]
    private partial void LogSharedLoss(TopicKey topic, int count);

    /// <summary>What the stores and the topic observers of one cache share.</summary>
    private sealed class Sharing(MemoryCacheSetter setter, IMaskedChangeTokenFactory factory, ITokenContext context, object tokenContext)
    {
        // Moved by one for an event of another node for a key of the stripe.
        private readonly long[] _generations = new long[GenerationStripes];

        // The hash of the key of the event that moved the stripe last.
        private readonly int[] _movedBy = new int[GenerationStripes];
        private readonly Lock[] _locks = NewLocks();

        public MemoryCacheSetter Setter { get; } = setter;

        public IMaskedChangeTokenFactory Factory { get; } = factory;

        public ITokenContext Context { get; } = context;

        /// <summary>The same context, as the factory takes it.</summary>
        public object TokenContext { get; } = tokenContext;

        public ConcurrentDictionary<ITopic<ICacheEvent>, TopicShare> Shares { get; } = new(ReferenceEqualityComparer.Instance);

        /// <summary>The topics that could not take an observer, asked once each and not kept alive for it.</summary>
        public ConditionalWeakTable<ITopic<ICacheEvent>, TopicShare> Refusing { get; } = [];

        /// <summary>The lock of the key's stripe: a store commits under it, and the observer moves the stripe and takes an entry out under it.</summary>
        public Lock Lock(int hash) => _locks[(uint)hash % CommitLocks];

        public long Generation(int hash) => Interlocked.Read(ref _generations[Stripe(hash)]);

        /// <summary>An event of another node for the key.</summary>
        public void Move(int hash)
        {
            var stripe = Stripe(hash);
            lock (Lock(hash))
            {
                _movedBy[stripe] = hash;
                Interlocked.Increment(ref _generations[stripe]);
            }
        }

        /// <summary>
        /// Under the stripe's lock: whether an event that may be for the key was told since <paramref name="since"/> was read.
        /// One event for a key with another hash is not: without this a store would be dropped for an event of any key of its stripe.
        /// </summary>
        public bool Moved(int hash, long since)
        {
            var stripe = Stripe(hash);
            var now = Interlocked.Read(ref _generations[stripe]);
            return now != since && !(now == since + 1 && _movedBy[stripe] != hash);
        }

        /// <summary>Waits for the stores that checked the count of losses before it moved: each is committed, or finds the count moved.</summary>
        public void AwaitCommits()
        {
            foreach (var held in _locks)
            {
                lock (held)
                {
                    // Nothing to do under it: a store checks and commits while it holds the lock.
                }
            }
        }

        private static Lock[] NewLocks()
        {
            var locks = new Lock[CommitLocks];
            for (var i = 0; i < locks.Length; i++)
            {
                locks[i] = new Lock();
            }

            return locks;
        }
    }

    /// <summary>The cache's one observer of a topic. It has no place on the topic, so the library's subject tells it after the observers that have one.</summary>
    private sealed class TopicShare(Sharing owner, ITopic<ICacheEvent> topic) : IObserver<ICacheEvent>, IMissedEventsObserver
    {
        // The registrations handed out last. A cache stores few kinds of entries, so its entries share a handful of them.
        private readonly SharedRegistration?[] _recent = new SharedRegistration?[4];

        // The way to the cache; null once ended, since an entry that a caller keeps points here.
        private Sharing? _sharing = owner;
        private long _losses;
        private IDisposable? _subscription;
        private int _next;
        private volatile bool _ended;
        private volatile bool _inUse;

        public ITopic<ICacheEvent> Topic => topic;

        public bool Ended => _ended;

        /// <summary>How many times events of the topic were lost.</summary>
        public long Losses => Interlocked.Read(ref _losses);

        /// <summary>An entry may be registered with the observer.</summary>
        public bool InUse => _inUse;

        public void CountLoss() => Interlocked.Increment(ref _losses);

        public void Attach(IDisposable subscription)
        {
            Volatile.Write(ref _subscription, subscription);
            if (_ended)
            {
                Interlocked.Exchange(ref _subscription, null)?.Dispose();
            }
        }

        public void End()
        {
            _ended = true;
            Volatile.Write(ref _sharing, null);
            Interlocked.Exchange(ref _subscription, null)?.Dispose();
        }

        /// <summary>
        /// What an entry of this kind points to: the same object for every entry of the kind while the cache stores a few kinds.
        /// An entry whose key a key strategy renamed gets one of its own, which keeps the key the caller passed.
        /// </summary>
        public SharedRegistration Registration(TopicKey topicKey, Type entryType, PeerRefreshTarget? refresh, CacheKey key, CacheKey callerKey)
        {
            // Set before the entry can be found, and never cleared.
            if (!_inUse)
            {
                _inUse = true;
            }

            if (!string.Equals(callerKey.Name, key.Name, StringComparison.Ordinal))
            {
                return new SharedRegistration(this, topicKey, entryType, refresh, key.Casing, callerKey);
            }

            for (var i = 0; i < _recent.Length; i++)
            {
                if (_recent[i] is { } recent && recent.Is(topicKey, entryType, refresh, key.Casing))
                {
                    return recent;
                }
            }

            var created = new SharedRegistration(this, topicKey, entryType, refresh, key.Casing, default);
            _recent[(uint)Interlocked.Increment(ref _next) % (uint)_recent.Length] = created;
            return created;
        }

        public void OnNext(ICacheEvent value)
        {
            if (Volatile.Read(ref _sharing) is { } sharing)
            {
                sharing.Setter.Heard(this, sharing, value);
            }
        }

        public void OnEventsMissed(MissedEventsReason reason)
        {
            if (Volatile.Read(ref _sharing) is { } sharing)
            {
                sharing.Setter.Lost(this, sharing, reason);
            }
        }

        public void OnError(Exception error) => OnEventsMissed(MissedEventsReason.Lost);

        public void OnCompleted()
        {
            if (Volatile.Read(ref _sharing) is { } sharing)
            {
                sharing.Setter.Completed(this, sharing);
            }
        }
    }

    /// <summary>What an entry with no token of its own points to: its topic's observer, and what an event needs to make the entry's state.</summary>
    private sealed class SharedRegistration(TopicShare share, TopicKey topicKey, Type entryType, PeerRefreshTarget? refresh, CacheKeyCasing casing, CacheKey callerKey)
    {
        public TopicShare Share { get; } = share;

        /// <summary>The key the caller passed, when a key strategy made another of it; null when the entry's key is the caller's.</summary>
        public CacheKey CallerKey { get; } = callerKey;

        public TopicKey TopicKey { get; } = topicKey;

        public Type EntryType { get; } = entryType;

        public PeerRefreshTarget? Refresh { get; } = refresh;

        public CacheKeyCasing Casing { get; } = casing;

        public bool Is(TopicKey topicKey, Type entryType, PeerRefreshTarget? refresh, CacheKeyCasing casing) =>
            CallerKey.IsNull
            && ReferenceEquals(EntryType, entryType)
            && Casing == casing
            && string.Equals(TopicKey.Name, topicKey.Name, StringComparison.Ordinal)
            && (refresh is { } asked
                ? Refresh is { } own && ReferenceEquals(own.Reader, asked.Reader) && ReferenceEquals(own.Policy, asked.Policy)
                : Refresh is null);
    }

    /// <summary>What an entry points to once an event reached it: the state and the token a store with a token of its own makes at once.</summary>
    private sealed class SharedEntryState(SharedRegistration registration, RefreshMetadataState state)
    {
        public SharedRegistration Registration { get; } = registration;

        public RefreshMetadataState State { get; } = state;

        /// <summary>Whether the state was made for the key.</summary>
        public bool IsOf(string name) => string.Equals(State.CacheKey.Name, name, StringComparison.Ordinal);
    }
}
