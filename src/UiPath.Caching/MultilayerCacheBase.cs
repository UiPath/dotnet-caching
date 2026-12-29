using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

public abstract partial class MultilayerCacheBase : IDisposable
{
    protected readonly ILogger _logger;
    protected readonly IMemoryCache _memoryCache;
    protected readonly ICacheEntryFactory _cacheEntryFactory;
    protected readonly IMultilayerCacheOptions _multiLayerCacheOptions;
    protected readonly IDisposable _monitor;
    protected readonly TimeProvider _clock;
    protected readonly CacheEventPublisher _eventPublisher;
    protected readonly IConnectionState _connectionState;
    protected readonly ITopicProvider _topicProvider;
    protected readonly bool _useLocalOnlyWhenDisconnected;
    private protected readonly bool _clearLocalOnReconnect;
    private protected readonly RehydrationCoordinator _rehydrator;
    private protected readonly CachePolicy _defaultPolicy;
    private protected readonly InFlight<InFlightKey, object?> _innerReads = new();

    /// <summary>The single-flight table for inner reads that can adopt a stale copy.</summary>
    private protected readonly InFlight<InFlightKey, object?> _staleInnerReads = new();
    private protected readonly KeyMasker _masker;
    private protected readonly BackgroundWrites _background;
    private protected readonly InnerTier _innerTier;

    /// <summary>Whether a refresh moves an entry of the local tier in place: the tier is the only one, and both the entries and the memory cache are the library's own.</summary>
    private protected readonly bool _extendsLocalEntries;

    /// <summary>Drops a key's local entry again a while after a peer's invalidation of it; null when the option is off.</summary>
    private protected readonly RepeatInvalidations? _repeats;

    // Hardcoded fallback values for the lock fields. Merged in as the lowest-priority policy
    // (after provider-specific + user DefaultCachePolicy) so every cache instance has a fully
    // resolved Lock — every field non-null — by the time validation runs.
    // 
    // DistributedExpiration is deliberately not floored here: the floor is a write-side rule
    // (ResolveWriteDuration), and leaving it out keeps "nothing configured" observable as null.
    private const string FailSafeServedEvent = "uipath.caching.fail_safe.served";
    private const string FailSafeTagCache = "cache.name";
    private const string FailSafeTagReason = "reason";
    private const string FailSafeTagSource = "source";

    private readonly PeerWriteGuard? _peerWrites;
    // Without a shared tier: heard only for the generators in progress.
    private readonly PeerWriteGuard? _peerFills;
    private readonly IDistributedLock _distributedLock;
    private readonly IDistributedLockKeyStrategy _lockKeyStrategy;
    private readonly TimeSpan _distributedLockExpiry;
    private readonly TimeSpan _distributedLockTimeout;
    private readonly TimeSpan _localLockTimeout;
    private readonly bool _localLockEnabled;
    private readonly bool _distributedLockEnabled;
    private readonly bool _distributedLockSkipReread;
    private readonly bool _systemClock;
    private readonly IMemoryCacheOptions _memoryOptions;
    private readonly Uri? _sourceUri;
    private readonly bool _failSafeConfigured;
    private StaleValues? _stale;
    // The last number given to an entry that another was built over or kept in place of.
    private long _replacements;
    private bool _disposed;

    protected MultilayerCacheBase(
        string cacheName,
        object innerCache,
        IMemoryCacheFactory memoryCacheFactory,
        ITopicFactory topicFactory,
        ICacheEventFactory cacheEventFactory,
        ICachingTelemetryProvider telemetryProvider,
        IMultilayerCacheOptions multiLayerCacheOptions,
        IMemoryCacheOptions memoryOptions,
        CacheOptions cacheOptions,
        IDistributedLock distributedLock,
        ICachePolicyFactory policyFactory,
        TimeProvider clock,
        ILogger logger,
        IKeyMaskingPolicy? keyMaskingPolicy = null)
    {
        ArgumentNullException.ThrowIfNull(clock);
        _innerTier = InnerTier.For(innerCache, multiLayerCacheOptions);
        _masker = KeyMasker.For(keyMaskingPolicy, cacheName);
        _logger = logger;
        _multiLayerCacheOptions = multiLayerCacheOptions;
        _defaultPolicy = CachePolicyMerger.Merge(
            CachePolicyMerger.Merge(CachePolicyFromMultilayerOptions.Build(multiLayerCacheOptions), policyFactory.Default),
            Defaults.Policy);
        CachePolicyFactoryValidator.ValidateAgainstEffectiveDefault(policyFactory, cacheOptions.DistributedLockPollInterval, _defaultPolicy);
        _memoryCache = memoryCacheFactory.Get(memoryOptions);
        _memoryOptions = memoryOptions;
        _sourceUri = cacheOptions.SourceUri ?? CacheOptions.MachineUri;
        Telemetry = telemetryProvider;
        _extendsLocalEntries = ExtendsLocalEntries(_innerTier.IsShared, _multiLayerCacheOptions.EntryFactory, memoryCacheFactory);
        _cacheEntryFactory = EntryFactory(_extendsLocalEntries, _multiLayerCacheOptions.EntryFactory);
        _failSafeConfigured = _defaultPolicy.FailSafeEnabled == true || policyFactory.Keys.Any(key => policyFactory.Resolve(key)?.FailSafeEnabled == true);
        _clock = clock;
        _systemClock = ReferenceEquals(clock, TimeProvider.System);
        var redisOptions = multiLayerCacheOptions as InMemoryRedisCacheOptions;
        _background = new BackgroundWrites(
            _innerTier.IsShared ? Math.Max(0, redisOptions?.MaxBackgroundWrites ?? InMemoryRedisCacheOptions.DefaultMaxBackgroundWrites) : 0,
            DrainTimeout(redisOptions),
            cacheName,
            logger,
            telemetryProvider,
            clock,
            key => BackgroundIssued?.Invoke(key))
        {
            SharedTier = _innerTier.IsShared,
        };
        _repeats = RepeatsFor(redisOptions, clock);
        BatchChunkSize = Math.Max(1, redisOptions?.BatchChunkSize ?? InMemoryRedisCacheOptions.DefaultBatchChunkSize);
        BatchConcurrentChunks = Math.Max(1, redisOptions?.BatchConcurrentChunks ?? InMemoryRedisCacheOptions.DefaultBatchConcurrentChunks);
        BatchTopicInvalidationThreshold = redisOptions?.BatchTopicInvalidationThreshold;
        _topicProvider = topicFactory.Get(_multiLayerCacheOptions.Topic);
        _eventPublisher = new CacheEventPublisher(cacheName, _topicProvider, cacheEventFactory, logger, _masker);
        var connectionMonitorEnabled = multiLayerCacheOptions.ConnectionMonitorEnabled ?? cacheOptions.ConnectionMonitorEnabled;
        _connectionState = connectionMonitorEnabled ? GetConnectionMonitor(_innerTier.Connection, _topicProvider) : NullConnectionStateMonitor.Instance;
        _connectionState.OnConnectionRestored += (_, _) => PruneEndedStaleDropNotes();
        _useLocalOnlyWhenDisconnected = (multiLayerCacheOptions.UseLocalOnlyWhenDisconnected ?? true) && connectionMonitorEnabled;
        _clearLocalOnReconnect = (multiLayerCacheOptions.ClearLocalOnReconnect ?? true) && connectionMonitorEnabled;
        if (_innerTier.IsShared && _topicProvider is not NullTopicProvider)
        {
            _peerRefresher = new PeerRefresher(this);
            _peerWrites = new PeerWriteGuard(_background, _topicProvider, _sourceUri, clock, logger);
            if (innerCache is not IFillTier { IsFenced: true })
            {
                RecordFills();
            }
        }

        if (!_innerTier.IsShared && _topicProvider is not NullTopicProvider)
        {
            _peerFills = new PeerWriteGuard(_background, _topicProvider, _sourceUri, clock, logger, fillsOnly: true);
        }

        // From the start, so no write is out of turn when a peer's event removes an entry by its key: nothing would bring that write back.
        if (!_innerTier.IsShared && !_extendsLocalEntries && _topicProvider is not NullTopicProvider)
        {
            _background.Track();
        }

        _distributedLock = distributedLock;
        _lockKeyStrategy = multiLayerCacheOptions.LockKeyStrategy ?? new DefaultDistributedLockKeyStrategy(cacheOptions.Separator);
        var defaultLock = _defaultPolicy.Lock!;
        _distributedLockExpiry = defaultLock.DistributedLockExpiry!.Value;
        _distributedLockTimeout = defaultLock.DistributedLockTimeout!.Value;
        _localLockTimeout = defaultLock.LocalSingleFlightTimeout!.Value;
        _localLockEnabled = defaultLock.LocalSingleFlightEnabled!.Value;
        _distributedLockEnabled = defaultLock.DistributedLockEnabled!.Value;
        _distributedLockSkipReread = defaultLock.DistributedLockSkipReread!.Value;
        Name = cacheName;
        _rehydrator = new RehydrationCoordinator(cacheName, _clock, distributedLock, _lockKeyStrategy, telemetryProvider, logger, _masker);

        // A cache configured with fail-safe tracks every local write and removal from the start, so none that began before the first keep can be
        // undone by it; one only given fail-safe at a call site starts tracking at its first such write.
        if (_failSafeConfigured)
        {
            CreateStale();
        }

        _monitor = _memoryCache.Monitor(multiLayerCacheOptions, Telemetry, GetType().Name, cacheName, clock);
    }

    public string Name { get; }

    /// <summary>Test seam: runs as a background write of a key is issued, before its local write.</summary>
    internal Action<string>? BackgroundIssued { get; set; }

    internal bool BackgroundWritesActive => _background.Active;

    internal bool FillsTracked => _background.Counting;

    internal bool FillsWatched => _background.Filling;

    /// <summary>Test seam: the source of the local jitter.</summary>
    internal Random LocalJitterRandom { get; set; } = Random.Shared;

    protected ICachingTelemetryProvider Telemetry { get; }

    /// <summary>The fail-safe values, once a fail-safe policy kept one; null before.</summary>
    private protected StaleValues? StaleOrNull => Volatile.Read(ref _stale);

    private protected bool Disposed => Volatile.Read(ref _disposed);
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>An inner copy not yet past the rehydrate threshold: more than <c>(1 - threshold) * duration</c> left. A copy without a deadline is never fresh.</summary>
    internal static bool InnerCopyFreshEnough(DateTimeOffset expiration, DateTimeOffset now, double threshold, TimeSpan duration) =>
        expiration != DateTimeOffset.MaxValue && expiration - now > (1 - threshold) * duration;

    protected static TimeSpan ApplyJitter(TimeSpan duration, TimeSpan? maxJitter)
    {
        // TimeSpan.MaxValue means "no TTL"; jittering it would clamp it under the sentinel and back onto EXPIRE.
        if (duration <= TimeSpan.Zero || duration == TimeSpan.MaxValue || maxJitter is not { } max || max <= TimeSpan.Zero)
        {
            return duration;
        }
        // Bounded under the sentinel, so the sum can neither overflow nor land on it; the clock fits it into the DateTime range.
        var bonusTicks = Random.Shared.NextInt64(Math.Min(max.Ticks, TimeSpan.MaxValue.Ticks - duration.Ticks));
        return duration + new TimeSpan(bonusTicks);
    }

    /// <summary>Runs <paramref name="runGeneratorAndStoreAsync"/>, under the key's distributed lock when one is enabled: the lock is taken, the cache read again, and the generator run only on a miss. With no distributed lock it runs the generator at once; de-duplicating callers of one process is the run table's job, not a lock's.</summary>
    protected async ValueTask<TResult> RunUnderLocksAsync<TResult>(
        CacheKey cacheKey,
        Func<ValueTask<TResult>> readCachedAsync,
        Func<TResult, bool> isHit,
        Func<CancellationToken, ValueTask<TResult>> runGeneratorAndStoreAsync,
        CancellationToken token,
        LockProfile? policyLock = null)
    {
        if (!DistributedLockOn(policyLock))
        {
            return await runGeneratorAndStoreAsync(token).ConfigureAwait(false);
        }

        await using var lease = await AcquireDistributedLockAsync(cacheKey, policyLock, token).ConfigureAwait(false);
        var fromCache = await readCachedAsync().ConfigureAwait(false);
        return isHit(fromCache) ? fromCache : await runGeneratorAndStoreAsync(token).ConfigureAwait(false);
    }

    protected Task<TResult> InvokeFactoryAsync<TResult>(
        CacheKey cacheKey,
        Func<CancellationToken, Task<TResult>> factory,
        TimeSpan? factoryTimeout,
        CancellationToken token) =>
        FactoryTimeout.RunAsync(factory, factoryTimeout, cacheKey, Name, Telemetry, token, clock: _clock);

    /// <summary>The L2 write lifetime: a caller value as-is, else <see cref="ResolveDuration"/> jittered.</summary>
    protected TimeSpan ResolveWriteDuration(CachePolicy policy, TimeSpan? callerExpiration = null) =>
        callerExpiration ?? ApplyJitter(ResolveDuration(policy), policy.JitterMaxDuration);

    /// <summary>The configured L2 lifetime, floored and unjittered: policy, then options default, then <see cref="CachePolicy.DefaultDistributedExpiration"/>. The rehydrate threshold measures against this, so it cannot depend on a per-write draw.</summary>
    protected TimeSpan ResolveDuration(CachePolicy policy) =>
        policy.DistributedExpiration
        ?? _multiLayerCacheOptions.DefaultExpiration
        ?? CachePolicy.DefaultDistributedExpiration;

    protected bool GetInnerCacheDisconnected() => _useLocalOnlyWhenDisconnected && !_connectionState.IsConnected;

    protected virtual void Dispose(bool disposing)
    {
        if (!_disposed)
        {
            // Before the stores go: a late fail-safe generator that ends meanwhile finds the cache disposed, not a disposed store.
            Volatile.Write(ref _disposed, true);
            if (disposing)
            {
                _repeats?.Dispose();
                _peerWrites?.Dispose();
                _peerFills?.Dispose();
                _undoing?.Cancel();
                _background.Drain();
                _monitor.Dispose();
                _peerRefresher?.Dispose();
                _stale?.Dispose();
                _memoryCache.Dispose();
                if (_connectionState is IDisposable connectionState)
                {
                    connectionState.Dispose();
                }
            }
        }
    }

    /// <summary>Gives <paramref name="to"/> the last read of the entry it replaces.</summary>
    private protected static void InheritRead(object? from, object? to)
    {
        if (from is ILocalEntry { LastRead: not ILocalEntry.NeverRead and var last } && to is ILocalEntry inheriting)
        {
            inheriting.MarkRead(last);
        }
    }

    /// <summary>Sets whether a local hit marks <paramref name="entry"/>, before it is published.</summary>
    private protected static void Track(object? entry, bool tracked) =>
        (entry as ILocalEntry)?.Track(tracked);

    /// <summary>A delete the caller cancels may have landed, so it answers false inside the turn and the invalidations still go out.</summary>
    private protected static async ValueTask<bool> RemoveInnerAsync(ValueTask<bool> removing, CancellationToken token)
    {
        try
        {
            return await removing.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return false;
        }
    }

    /// <summary>Gives <paramref name="to"/>, the copy a refresh keeps in place of <paramref name="from"/>, that refresh's number.</summary>
    private protected static void LinkRefresh(object? from, object? to)
    {
        if (from is ILocalEntry { ReplacedBy: var refresh } && to is ILocalEntry copy)
        {
            copy.Replaces = refresh;
        }
    }

    private protected static CachePolicy WithoutFailSafe(CachePolicy policy) =>
        policy.FailSafeEnabled != true ? policy : FailSafeOff.Table.GetValue(policy, static p => CachePolicyMerger.Merge(new CachePolicy { FailSafeEnabled = false }, p));

    /// <summary>A timeout a cancellation source takes: <c>CancelAfter</c> throws beyond <see cref="int.MaxValue"/> milliseconds, so a misconfigured <c>Lock.LocalSingleFlightTimeout</c> degrades to that.</summary>
    private protected static TimeSpan BoundedTimeout(TimeSpan timeout) =>
        timeout.TotalMilliseconds > int.MaxValue ? TimeSpan.FromMilliseconds(int.MaxValue) : timeout;

    /// <summary>The smaller of two caps, where <c>null</c> sets no cap.</summary>
    private protected static TimeSpan? Smaller(TimeSpan? cap, TimeSpan? other)
    {
        if (cap is not { } a)
        {
            return other;
        }

        return other is { } b && b < a ? b : a;
    }

    /// <summary>Whether an entry a hash lookup returned is an observed one, which the hash cache never answers from; reads no clock.</summary>
    private protected static bool Foreign(object? entry) => entry is ObservedEntry;

    /// <summary>Whether an entry a lookup returned may answer as a hit: false only for an observed entry whose freshness ended on the monotonic clock, whatever the store did meanwhile.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private protected bool Live(object? entry) => entry is not ObservedEntry observed || FreshNow(observed);

    /// <summary>Whether an entry read from the inner tier may be kept locally: an entry without bounds only from a tier that keeps bounds.</summary>
    private protected virtual bool Keeps(object fetched) => false;

    /// <summary>Notes a local hit, so a peer's write to the entry refreshes it rather than drops it while the read is recent.</summary>
    private protected void MarkRead(object? entry)
    {
        if (_peerRefresher is null)
        {
            return;
        }

        if (entry is ILocalEntry tracked)
        {
            tracked.MarkRead(NowSeconds());
        }
    }

    /// <summary>Whole seconds of the cache's monotonic clock, at least 1.</summary>
    // Every local hit marks a read: on the system clock the tick count costs far less than a timestamp and a 64-bit division.
    // An injected clock keeps its own time, so tests can move it.
    private protected int NowSeconds() =>
        _systemClock ? (int)(Environment.TickCount64 / 1000) + 1 : (int)(_clock.GetTimestamp() / _clock.TimestampFrequency) + 1;

    /// <summary>How long a hit read from the inner tier stays local: <see cref="CachePolicy.LocalExpirationOnRead"/> when set, jittered, else the write cap. While the tier reads as down, the smaller of the disconnected cap and that read cap, unjittered.</summary>
    private protected TimeSpan? ReadLifetime(CachePolicy policy)
    {
        // The read cap is what a shared inner read is keyed by, so every call that joins one keeps the same cap.
        var readCap = policy.LocalExpirationOnRead ?? policy.LocalExpiration ?? _multiLayerCacheOptions.LocalMaxExpiration;
        return GetInnerCacheDisconnected() ? Smaller(DisconnectedLifetime(policy), readCap) : WithLocalJitter(readCap, policy);
    }

    /// <summary>A positive connected cap plus the policy's local jitter, one draw per call; any other cap as it is, and <see cref="TimeSpan.MaxValue"/> stays no cap.</summary>
    // Bounded under the sentinel, as ApplyJitter bounds it, so the sum can neither overflow nor land on it.
    private protected TimeSpan? WithLocalJitter(TimeSpan? cap, CachePolicy policy) =>
        policy.LocalJitterMaxDuration is { Ticks: > 0 } jitter && cap is { Ticks: > 0 } positive && positive != TimeSpan.MaxValue
            ? positive + new TimeSpan(LocalJitterRandom.NextInt64(Math.Min(jitter.Ticks, TimeSpan.MaxValue.Ticks - positive.Ticks)))
            : cap;

    /// <summary>How long this node's own write, taken by the inner tier, stays local: the disconnected cap while the tier reads as down, else the write cap, jittered.</summary>
    private protected TimeSpan? WriteLifetime(CachePolicy policy) =>
        GetInnerCacheDisconnected() ? DisconnectedLifetime(policy) : ConnectedLifetime(policy);

    private protected Task DrainBackgroundAsync() => _background.DrainAsync();

    /// <summary>Taken before an inner read of the key whose value may be kept locally; peers' writes on <paramref name="topic"/> after it refuse the fill.</summary>
    private protected long MarkInnerRead(string key, TopicKey topic)
    {
        WatchPeerWrites(topic);
        return _background.Mark(key);
    }

    /// <summary>Called before a write goes to the inner tier: a peer's change heard while it is in flight refuses its local keep.</summary>
    private protected void WatchPeerWrites(TopicKey topic) => _peerWrites?.Watch(topic);

    /// <summary>Watches the key for changes while its generator runs, in a cache without a shared tier, whose fill has only its local keep to guard.</summary>
    private protected long BeginOnlyTierFill(string name, TopicKey topic)
    {
        // Before the watch: the caller that attaches the topic waits for it.
        var hears = _peerFills?.Watch(topic) ?? true;
        var fill = _background.BeginFill(name, topic: topic);
        if (!hears)
        {
            // Another caller still attaches the topic, so a peer's change can pass unheard: the value is not kept.
            _background.NoteChange(name);
        }

        return fill;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Fail-safe returned the last value of {CacheKey} after a generator {Reason}.")]
    private protected partial void LogFailSafeServed(Exception? ex, LoggedKey cacheKey, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Inner copy of {CacheKey} not kept locally: a write of it, or of a key sharing its stripe, came after the read began.")]
    private protected partial void LogInnerCopyNotKept(LoggedKey cacheKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Inner cache read before rehydrating cacheKey {CacheKey} failed; the value is generated instead.")]
    private protected partial void LogRehydrateInnerReadFailed(Exception ex, LoggedKey cacheKey);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Inner cache read before rehydrating cacheKey {CacheKey} outlasted its budget; the value is generated instead.")]
    private protected partial void LogRehydrateInnerReadTimedOut(LoggedKey cacheKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Keeping the inner copy of cacheKey {CacheKey} before rehydrating failed; the value is generated instead.")]
    private protected partial void LogRehydrateAdoptFailed(Exception ex, LoggedKey cacheKey);

    [LoggerMessage(Level = LogLevel.Trace, Message = "Inner cache is not connected. Setting local only for cacheKey {CacheKey}")]
    private protected partial void LogSettingLocalOnly(LoggedKey cacheKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Inner cache set value for {CacheKey}")]
    private protected partial void LogInnerCacheSetError(Exception ex, LoggedKey cacheKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Set {CacheKey} is in the inner cache but its event was not published; other nodes keep their local copy until it expires.")]
    private protected partial void LogSetEventError(Exception ex, LoggedKey cacheKey);

    private protected bool ApplyLocal<TState>(string key, TState state, Func<TState, bool> change) => _background.Apply(key, state, change);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Removed {CacheKey} from the local tier again after the repeat-invalidation delay.")]
    private protected partial void LogInvalidationRepeated(LoggedKey cacheKey);

    /// <summary>The second removal after a peer's invalidation: drops whatever the key holds now, a refill that raced the peer's write included.</summary>
    private protected void RemoveRepeated(string key)
    {
        if (Disposed)
        {
            return;
        }

        try
        {
            RemoveLocal(key);
            LogInvalidationRepeated(LoggedKey.Composed(_masker, key));
        }
        catch (Exception) when (Disposed)
        {
            // The cache was disposed meanwhile.
        }
    }

    private protected void RemoveLocal(string key) =>
        _background.Apply(key, (Cache: this, Key: key), static s =>
        {
            s.Cache.RemovingLocal(s.Key);
            s.Cache.RemoveEntry(s.Key);
            return true;
        });

    /// <summary>In the key's local turn, in place of keeping a write that a peer's change, or a write of this node that overlapped it, may have replaced: the next read takes the key from the inner tier.</summary>
    private protected bool DropOverheard(string key)
    {
        try
        {
            RemovingLocal(key);
            RemoveEntry(key);
            return true;
        }
        catch (Exception ex)
        {
            // The write has landed: as with a local set that fails, its event is still sent.
            LogDropFailed(ex, LoggedKey.Composed(_masker, key));
            return false;
        }
    }

    /// <summary>Runs in the key's local turn, before <see cref="RemoveLocal"/> takes its entry.</summary>
    private protected virtual void RemovingLocal(string name)
    {
    }

    /// <summary>Removes the key's local entry and its fail-safe value.</summary>
    private protected void RemoveEntry(string name)
    {
        // The fallback first: a miss that follows the removal must not find it. Whatever this drops loses its entry just below.
        Volatile.Read(ref _stale)?.Drop(name);
        _memoryCache.Remove(name);

        // A write that kept its value between the two steps above lost its entry to the second. No turn orders the two when this removal began before
        // the first write under fail-safe started them, or runs in a token's callback, which takes none.
        DropKeptUnlessLive(name);
    }

    /// <summary>Drops the key's fail-safe value unless the local tier holds its entry: a value whose entry was replaced, removed or has expired is older than whatever asks, while a live one belongs to a write since, which this must not undo.</summary>
    private protected void DropKeptUnlessLive(string name)
    {
        if (Volatile.Read(ref _stale) is not { } stale)
        {
            return;
        }

        // A keep of an older write still in flight is refused from here on.
        stale.Advance(name);
        // Looked for again after each drop: a refresh may have moved the value meanwhile, which stores it anew.
        while (stale.Find(name) is { } kept && !IsLocalEntry(name, kept.Entry))
        {
            stale.Drop(name, kept);
        }
    }

    /// <summary>Keeps <paramref name="entry"/>, just written locally, as the key's fail-safe value when <paramref name="policy"/> has fail-safe on; any other write drops the value kept before.</summary>
    private protected void KeepStale(string name, TopicKey topic, ICacheEntry entry, DateTimeOffset localDeadline, long size, long epoch, long change, CachePolicy? policy)
    {
        if (policy?.FailSafeEnabled != true)
        {
            // Not by key: a write that began before fail-safe was first used is in no turn, and a newer write may have kept its value since this one committed.
            DropKeptUnlessLive(name);
            return;
        }

        var stale = Volatile.Read(ref _stale) ?? CreateStale();
        var kept = stale.Keep(name, topic, entry, localDeadline, size, policy.FailSafeMaxStaleAge ?? StaleValues.DefaultMaxStaleAge, epoch, change);

        // A peer's change heard between the commit and the keep took the entry first and drops the value; an entry that only expired meanwhile keeps it.
        if (kept is not null)
        {
            stale.Settle(name, kept, entry, IsLocalEntry(name, entry), custom: entry is not ILocalEntry, changed: entry is ILocalEntry { TokenChanged: true });
        }
    }

    /// <summary>Runs a local write in the key's local turn, which the first write under fail-safe starts: its commit and what it does to the key's kept value are then one step against any other write or removal of the key.</summary>
    private protected bool InLocalTurn<TState>(string key, TState state, Func<TState, bool> write)
    {
        _background.Track();
        return _background.Exclusive(key, state, write);
    }

    /// <summary>The kept values' epoch for a write under a fail-safe policy, read before the write commits locally. The store exists and watches the topic first, so a gap during the first such write is heard too.</summary>
    private protected long KeepEpoch(TopicKey topic) => (Volatile.Read(ref _stale) ?? CreateStale()).EpochFor(topic);

    /// <summary>The key's change generation, read before the entry is written locally, after <see cref="KeepEpoch"/> made the store.</summary>
    private protected long KeepChange(string name) => Volatile.Read(ref _stale)?.ChangeFor(name) ?? 0;

    /// <summary>Whether <paramref name="value"/> is still the key's fail-safe value, read in the key's local turn: no write or removal of the key is half done.</summary>
    private protected bool StillKept(string name, StaleValue value) =>
        _background.Exclusive(name, (Cache: this, Name: name, Value: value), static s => s.Cache._stale?.IsCurrent(s.Name, s.Value) == true);

    /// <summary>The key's fail-safe value under <paramref name="policy"/>, within that policy's own stale age, while the local tier may be read.</summary>
    private protected bool TryGetStale<T>(string name, CachePolicy policy, [NotNullWhen(true)] out StaleValue? value, [NotNullWhen(true)] out ICacheEntry<T?>? entry)
    {
        if (policy.FailSafeEnabled == true && Volatile.Read(ref _stale) is { } stale && (_connectionState.IsConnected || _useLocalOnlyWhenDisconnected))
        {
            return stale.TryGet(name, policy.FailSafeMaxStaleAge ?? StaleValues.DefaultMaxStaleAge, out value, out entry);
        }

        value = null;
        entry = null;
        return false;
    }

    /// <summary>The key's fail-safe value while the cooldown after fail-safe last returned it runs: a miss returns it without reading the inner tier or running the generator.</summary>
    private protected bool TryGetCooling<T>(string name, CachePolicy policy, [NotNullWhen(true)] out ICacheEntry<T?>? entry)
    {
        if (TryGetStale<T>(name, policy, out var value, out var kept) && value.Cooling(_clock))
        {
            entry = new StaleEntry<T>(value, kept);
            return true;
        }

        entry = null;
        return false;
    }

    /// <summary>Returns the key's fail-safe value in place of a generation, and starts its cooldown.</summary>
    private protected ICacheEntry<T?> ServeStale<T>(LoggedKey key, StaleValue value, ICacheEntry<T?> entry, CachePolicy policy, string reason, Exception? failure, Task<ICacheEntry<T?>?>? late = null)
    {
        value.Cool(_clock, policy.FailSafeCooldown ?? StaleValues.DefaultCooldown);
        Telemetry.TryTrackEvent(FailSafeServedEvent, [new(FailSafeTagCache, Name), new(FailSafeTagReason, reason), new(FailSafeTagSource, value.Adopted ? "redis" : "local")]);
        LogFailSafeServed(failure, key, reason);
        return new StaleEntry<T>(value, entry, failure, late);
    }

    private protected TimeSpan? DisconnectedLifetime(CachePolicy policy) =>
        policy.LocalExpirationDisconnected ?? _multiLayerCacheOptions.LocalMaxExpirationDisconnected;

    private protected TimeSpan? ConnectedLifetime(CachePolicy policy) =>
        WithLocalJitter(policy.LocalExpiration ?? _multiLayerCacheOptions.LocalMaxExpiration, policy);

    /// <summary>A refresh to a deadline that has passed ends the key, a value being generated for it included; one that extends the key leaves that value as it is.</summary>
    private protected void NoteElapsedRefresh(string name, DateTimeOffset expiration, CachePolicy policy)
    {
        var cap = GetInnerCacheDisconnected() ? DisconnectedLifetime(policy) : policy.LocalExpiration ?? _multiLayerCacheOptions.LocalMaxExpiration;
        if (expiration <= _clock.GetUtcNow() || cap <= TimeSpan.Zero)
        {
            _background.NoteChangeInTurn(name);
        }
    }

    /// <summary>Whether a newer write, a removal or an invalidation has not replaced the entry since.</summary>
    private protected bool IsLocalEntry(string name, object entry) =>
        _memoryCache.TryGetValue(name, out var current) && ReferenceEquals(current, entry);

    /// <summary>Write, then promote and publish; a failed step is counted and leaves the value local for the disconnected cap.</summary>
    private protected async ValueTask DetachedWriteAsync<TState>(TState state, Func<TState, CancellationToken, ValueTask<bool>> write, Action<TState> promote, Func<TState, ValueTask<bool>>? publish, CancellationToken token)
    {
        var written = false;
        try
        {
            written = await write(state, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogBackgroundWriteFailed(ex, Name);
        }

        if (!written)
        {
            // A custom inner tier may answer a cancelled write with false; a drain cancel is counted apart.
            token.ThrowIfCancellationRequested();

            _background.Failed("write");
            return;
        }

        try
        {
            promote(state);
        }
        catch (Exception ex)
        {
            LogBackgroundWriteNotExtended(ex, Name);
        }

        if (publish is not null && !await publish(state).ConfigureAwait(false))
        {
            _background.Failed("event");
        }
    }

    /// <summary>Writes locally after an inner write: for the normal lifetime when the inner tier took it, and with <paramref name="keepRefused"/> for the disconnected cap when it refused it.</summary>
    private protected bool KeepAfterInnerWrite<TState>(bool written, bool keepRefused, CachePolicy policy, TState state, Func<TState, TimeSpan?, bool> memorySet, CancellationToken token)
    {
        if (written)
        {
            return memorySet(state, ConnectedLifetime(policy));
        }

        // A custom inner tier may answer a canceled write with false, so the caller token tells a refusal from a cancellation.
        if (keepRefused && !token.IsCancellationRequested)
        {
            // Kept as a disconnected write is kept, so the callers waiting on the local lock reuse it.
            memorySet(state, policy.LocalExpirationDisconnected ?? _multiLayerCacheOptions.LocalMaxExpirationDisconnected);
        }

        return false;
    }

    /// <summary>As <see cref="KeepAfterInnerWrite"/> for the entries of one batch write: each written entry draws its own local jitter, so the batch does not leave the local tier at one instant.</summary>
    private protected bool KeepEachAfterInnerWrite<TState>(bool written, bool keepRefused, CachePolicy policy, TState state, int count, Func<TState, int, TimeSpan?, bool> memorySet, CancellationToken token)
    {
        if (!written && (!keepRefused || token.IsCancellationRequested))
        {
            return false;
        }

        // A refused write is kept as a disconnected write is, unjittered, so the callers waiting on the local lock reuse it.
        var refusedCap = written ? null : policy.LocalExpirationDisconnected ?? _multiLayerCacheOptions.LocalMaxExpirationDisconnected;
        var kept = true;
        for (var i = 0; i < count; i++)
        {
            // One that cannot be kept leaves the others, whose older copies must still go.
            kept &= memorySet(state, i, written ? ConnectedLifetime(policy) : refusedCap);
        }

        return written && kept;
    }

    /// <summary>The key as a log line should show it. Nothing is rendered unless the line is written.</summary>
    private protected LoggedKey Logged(CacheKey key, Type? valueType = null) => LoggedKey.For(_masker, key, valueType);

    /// <summary>Shows the composed key but judges, and masks, the caller's own key inside it.</summary>
    private protected LoggedKey Logged(CacheEntryOptions options, Type? valueType = null) =>
        LoggedKey.For(_masker, options.CallerKey, options.CacheKey.Name, valueType);

    /// <inheritdoc cref="Logged(CacheEntryOptions, Type?)"/>
    private protected LoggedKeys Logged(IReadOnlyCollection<CacheEntryOptions> options, Type? valueType = null) => new(_masker, options, valueType);

    /// <inheritdoc cref="Logged(CacheEntryOptions, Type?)"/>
    private protected LoggedKey Logged(InternalHashCacheEntryOptions options, Type? valueType = null) =>
        LoggedKey.For(_masker, options.CallerKey, options.CacheKey.Name, valueType);

    /// <inheritdoc cref="Logged(CacheKey, Type?)"/>
    private protected LoggedKeys Logged(IReadOnlyCollection<CacheKey> keys, Type? valueType = null) => new(_masker, keys, valueType);

    /// <summary>A key the site only has in composed form; with no caller key to judge it is masked whole.</summary>
    private protected LoggedKey LoggedComposed(CacheKey composed, Type? valueType = null) =>
        LoggedKey.Composed(_masker, composed.Name, valueType);

    /// <inheritdoc cref="LoggedComposed(CacheKey, Type?)"/>
    private protected LoggedKeys LoggedComposed(IReadOnlyCollection<CacheKey> composed, Type? valueType = null) =>
        new(_masker, composed, valueType, composedOnly: true);

    /// <summary>Validates a caller-supplied duration and pairs it with the deadline it implies, for the entry options and for the L1 cap and rehydrate trigger. No jitter: a caller-supplied lifetime is honored exactly.</summary>
    private protected (DateTimeOffset Expiration, TimeSpan Duration) CallerWrite(TimeSpan expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        var duration = CacheExpiration.ThrowIfNotPositive(expiration, paramName);
        return (_clock.ToDateTimeOffset(duration), duration);
    }

    /// <inheritdoc cref="CallerWrite(TimeSpan, string)"/>
    private protected (DateTimeOffset Expiration, TimeSpan Duration) CallerWrite(DateTimeOffset expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null) =>
        (expiration, CacheExpiration.ToDuration(expiration, _clock.GetUtcNow(), paramName));

    /// <summary>Write expiration from the policy chain, jittered.</summary>
    private protected DateTimeOffset GetExpiration(CachePolicy policy) =>
        _clock.ToDateTimeOffset(ResolveWriteDuration(policy));

    /// <summary>Write expiration from an options object: <c>ExpireTime</c>, then <c>TimeToLive</c>, then the policy chain.</summary>
    private protected DateTimeOffset GetExpiration(HashCacheEntryOptions options, CachePolicy policy) =>
        options.ExpireTime ?? _clock.ToDateTimeOffset(options.TimeToLive ?? ResolveWriteDuration(policy));

    /// <summary>Write expiration for a caller-supplied duration, validated.</summary>
    private protected DateTimeOffset GetExpiration(TimeSpan expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null) =>
        CallerWrite(expiration, paramName).Expiration;

    /// <summary>Write expiration for a caller-supplied instant, validated.</summary>
    private protected DateTimeOffset GetExpiration(DateTimeOffset expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null) =>
        CacheExpiration.ThrowIfNotFuture(expiration, _clock.GetUtcNow(), paramName);

    /// <summary><see cref="CallerWrite(TimeSpan, string)"/> for a tier that takes the anchor: the timestamp, then the one UTC reading that makes the deadline.</summary>
    private protected (DateTimeOffset Expiration, TimeSpan Duration, WriteAnchor Anchor) CallerWriteAnchored(TimeSpan expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        var duration = CacheExpiration.ThrowIfNotPositive(expiration, paramName);
        var anchor = WriteAnchor.Capture(_clock, duration, out var deadline);
        return (deadline, duration, anchor);
    }

    /// <summary><see cref="CallerWrite(DateTimeOffset, string)"/> for a tier that takes the anchor: the timestamp, then the one UTC reading that validates the instant and gives its life.</summary>
    private protected (DateTimeOffset Expiration, TimeSpan Duration, WriteAnchor Anchor) CallerWriteAnchored(DateTimeOffset expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        if (expiration == DateTimeOffset.MaxValue)
        {
            return (expiration, TimeSpan.MaxValue, default);
        }

        var stamp = _clock.GetTimestamp();
        var duration = CacheExpiration.ToDuration(expiration, _clock.GetUtcNow(), paramName);
        return (expiration, duration, new WriteAnchor(stamp, duration));
    }

    /// <summary><see cref="GetExpiration(CachePolicy)"/> with its anchor: the jitter is drawn first, then the timestamp and the UTC reading that makes the deadline.</summary>
    private protected (DateTimeOffset Expiration, WriteAnchor Anchor) GetExpirationAnchored(CachePolicy policy)
    {
        var anchor = WriteAnchor.Capture(_clock, ResolveWriteDuration(policy), out var deadline);
        return (deadline, anchor);
    }

    /// <summary><see cref="GetExpiration(TimeSpan, string)"/> with the anchor of <see cref="CallerWriteAnchored(TimeSpan, string)"/>.</summary>
    private protected (DateTimeOffset Expiration, WriteAnchor Anchor) GetExpirationAnchored(TimeSpan expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        var (deadline, _, anchor) = CallerWriteAnchored(expiration, paramName);
        return (deadline, anchor);
    }

    /// <summary><see cref="GetExpiration(DateTimeOffset, string)"/> with its anchor: the instant is validated on the one UTC reading that gives its life.</summary>
    private protected (DateTimeOffset Expiration, WriteAnchor Anchor) GetExpirationAnchored(DateTimeOffset expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        var (deadline, _, anchor) = CallerWriteAnchored(expiration, paramName);
        return (deadline, anchor);
    }

    /// <summary>A jittered duration made a deadline with its anchor: the jitter, then the timestamp and the UTC reading that makes the deadline.</summary>
    private protected (DateTimeOffset Expiration, WriteAnchor Anchor) JitteredAnchored(TimeSpan duration, TimeSpan? maxJitter)
    {
        var anchor = WriteAnchor.Capture(_clock, ApplyJitter(duration, maxJitter), out var deadline);
        return (deadline, anchor);
    }

    /// <summary>One place for the in-process policy: a per-call <see cref="LockProfile"/> wins over the options. <c>Enabled</c> turns the shared run per key on; <c>Timeout</c> is how long a <c>TryAddAsync</c> waits for a run that holds its key. It bypasses the options validators, so the timeout falls back when out of range.</summary>
    private protected (bool Enabled, TimeSpan Timeout) ResolveLocalLock(LockProfile? policyLock) =>
        (policyLock?.LocalSingleFlightEnabled ?? _localLockEnabled,
         PositiveOrFallback(policyLock?.LocalSingleFlightTimeout, _localLockTimeout));

    /// <summary>Whether callers of one process share a run per key: <c>Lock.LocalSingleFlightEnabled</c>.</summary>
    private protected bool SharesRuns(LockProfile? policyLock) => ResolveLocalLock(policyLock).Enabled;

    private protected bool DistributedLockOn(LockProfile? policyLock) => policyLock?.DistributedLockEnabled ?? _distributedLockEnabled;

    /// <summary>Whether an uncontended lock after the caller's own inner miss may skip the read under the lock: <c>Lock.DistributedLockSkipReread</c>.</summary>
    private protected bool SkipsRereadUnderLock(LockProfile? policyLock) => policyLock?.DistributedLockSkipReread ?? _distributedLockSkipReread;

    /// <summary>The key's distributed lock, with the timeout and expiry of the call's profile. Per-call profiles bypass the options validators, so a value out of range falls back to the cache-wide one.</summary>
    private protected ValueTask<IAsyncDisposable> AcquireDistributedLockAsync(CacheKey cacheKey, LockProfile? policyLock, CancellationToken token) =>
        _distributedLock.AcquireAsync(
            _lockKeyStrategy.GetLockKey(cacheKey),
            PositiveOrFallback(policyLock?.DistributedLockExpiry, _distributedLockExpiry),
            NonNegativeOrFallback(policyLock?.DistributedLockTimeout, _distributedLockTimeout),
            token);

    /// <summary>As <see cref="AcquireDistributedLockAsync"/>, with whether the lock was contended; a lock that cannot tell counts as contended.</summary>
    private protected ValueTask<(IAsyncDisposable Lease, bool Contended)> AcquireDistributedLeaseAsync(CacheKey cacheKey, LockProfile? policyLock, CancellationToken token)
    {
        var key = _lockKeyStrategy.GetLockKey(cacheKey);
        var expiry = PositiveOrFallback(policyLock?.DistributedLockExpiry, _distributedLockExpiry);
        var timeout = NonNegativeOrFallback(policyLock?.DistributedLockTimeout, _distributedLockTimeout);
        return _distributedLock is IReportsLockContention reporting
            ? reporting.AcquireReportingContentionAsync(key, expiry, timeout, token)
            : ContendedAsync(_distributedLock.AcquireAsync(key, expiry, timeout, token));

        static async ValueTask<(IAsyncDisposable, bool)> ContendedAsync(ValueTask<IAsyncDisposable> lease) => (await lease.ConfigureAwait(false), true);
    }

    private static TimeSpan DrainTimeout(InMemoryRedisCacheOptions? options)
    {
        var timeout = options?.BackgroundWriteDrainTimeout ?? InMemoryRedisCacheOptions.DefaultBackgroundWriteDrainTimeout;
        if (timeout == Timeout.InfiniteTimeSpan)
        {
            return timeout;
        }

        return timeout < TimeSpan.Zero ? TimeSpan.Zero : BoundedTimeout(timeout);
    }

    private static bool ExtendsLocalEntries(bool shared, ICacheEntryFactory? configured, IMemoryCacheFactory memoryCacheFactory) =>
        !shared && (configured is null or CacheEntryFactory) && memoryCacheFactory is IExtendsInPlace;

    private static ICacheEntryFactory EntryFactory(bool extendsLocalEntries, ICacheEntryFactory? configured) =>
        extendsLocalEntries ? new CacheEntryFactory(extendable: true) : configured ?? new CacheEntryFactory();

    private static TimeSpan PositiveOrFallback(TimeSpan? value, TimeSpan fallback) =>
        value is { } v && v > TimeSpan.Zero ? v : fallback;

    private static TimeSpan NonNegativeOrFallback(TimeSpan? value, TimeSpan fallback) =>
        value is { } v && v >= TimeSpan.Zero ? v : fallback;

    private StaleValues CreateStale()
    {
        var created = new StaleValues(_topicProvider, _sourceUri, _clock, _memoryOptions, _memoryCache, _logger);
        var won = Interlocked.CompareExchange(ref _stale, created, null);
        if (won is null)
        {
            return created;
        }

        created.Dispose();
        return won;
    }

    private RepeatInvalidations? RepeatsFor(InMemoryRedisCacheOptions? options, TimeProvider clock) =>
        options?.RepeatInvalidationAfter is { } after && after > TimeSpan.Zero ? new RepeatInvalidations(clock, after, RemoveRepeated) : null;

    private IConnectionState GetConnectionMonitor(params object?[] connectionStates)
    {
        var lst = connectionStates.OfType<IConnectionState>().ToArray();
        return lst.Length == 0 ? NullConnectionStateMonitor.Instance : new ConnectionStateMonitor(Telemetry, _multiLayerCacheOptions.ConnectionMonitorPeriod ?? TimeSpan.FromSeconds(5), _clock, lst);
    }

    /// <summary>The clock read of <see cref="Live"/>, out of line so a hit on a plain entry inlines only the class test.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool FreshNow(ObservedEntry observed) => observed.Observed.Fresh(_clock.GetTimestamp());

    [LoggerMessage(Level = LogLevel.Warning, Message = "A background write in {Cache} failed.")]
    private partial void LogBackgroundWriteFailed(Exception exception, string cache);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A background write in {Cache} could not extend the local entry.")]
    private partial void LogBackgroundWriteNotExtended(Exception exception, string cache);

    // Out of the base type, whose static constructor builds every logger delegate: building a cache reads these at host start.
    private static class Defaults
    {
        internal static readonly CachePolicy Policy = new()
        {
            RefreshLocalOnPeerWrite = true,
            Lock = new LockProfile
            {
                LocalSingleFlightEnabled = true,
                DistributedLockEnabled = false,
                LocalSingleFlightTimeout = TimeSpan.FromMilliseconds(500),
                DistributedLockTimeout = TimeSpan.FromMilliseconds(500),
                DistributedLockExpiry = TimeSpan.FromSeconds(5),
                DistributedLockSkipReread = false,
            },
        };
    }

    private static class FailSafeOff
    {
        internal static readonly ConditionalWeakTable<CachePolicy, CachePolicy> Table = [];
    }
}
