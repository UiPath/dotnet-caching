using System.Collections.Concurrent;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

public abstract partial class MultilayerCacheBase
{
    /// <summary>The <see cref="CachePolicy.RefreshLocalRetryWindow"/> a policy that sets none gets: several times a write's propagation plus one refresh read (about 10 ms at p99 on a 1 ms round trip), and well under the cache <c>Timeout</c>, so the documented staleness bound of about 4 x <c>Timeout</c> is unchanged.</summary>
    internal static readonly TimeSpan DefaultRefreshLocalRetryWindow = TimeSpan.FromMilliseconds(100);

    /// <summary>Refreshes held entries on a peer's write; null when no shared tier or no broadcast tells this node of one.</summary>
    private protected readonly PeerRefresher? _peerRefresher;

    // An empty entry of the library for each entry of a custom type that was linked, which has no field for the numbers.
    private readonly ConditionalWeakTable<object, ILocalEntry> _links = [];

    /// <summary>Tests hold the refresher before each drain.</summary>
    internal Task? PeerRefreshHold
    {
        get => _peerRefresher?.Hold;
        set
        {
            if (_peerRefresher is { } refresher)
            {
                refresher.Hold = value;
            }
        }
    }

    /// <summary>Tests lower the refresher's queue cap.</summary>
    internal int PeerRefreshMaxQueued
    {
        get => _peerRefresher?.MaxQueued ?? 0;
        set
        {
            if (_peerRefresher is { } refresher)
            {
                refresher.MaxQueued = value;
            }
        }
    }

    /// <summary>Tests report the counted outcomes of the refresher at once.</summary>
    internal void FlushPeerRefreshMetrics() => _peerRefresher?.Flush();

    /// <summary>How <paramref name="entry"/>, kept under <paramref name="policy"/>, is refreshed on a peer's write; null, and dropped then, when nothing refreshes it, no policy is in scope, the policy opts out, or the entry cannot be linked to the copy a refresh would keep (a custom entry factory made it).</summary>
    private protected PeerRefreshTarget? RefreshTarget(IPeerRefreshReader reader, CachePolicy? policy, object entry) =>
        _peerRefresher is null || policy is null || policy.RefreshLocalOnPeerWrite == false || entry is not ILocalEntry ? null : new PeerRefreshTarget(reader, policy);

    /// <summary>Removes the key locally, only while it still holds <paramref name="held"/>.</summary>
    private protected void DropLocal(string name, object held) =>
        ApplyLocal(name, (Cache: this, Name: name, Held: held), static s =>
        {
            if (!s.Cache.IsLocalEntry(s.Name, s.Held))
            {
                return false;
            }

            s.Cache.RemoveEntry(s.Name);
            return true;
        });

    /// <summary>Removes the key while it holds <paramref name="held"/>, outside the stripe lock, as a token change expires an entry: safe under a token's notify lock. A write that replaces it meanwhile may be removed too, which costs a miss.</summary>
    private protected void EvictLocal(string name, object held)
    {
        if (IsLocalEntry(name, held))
        {
            RemoveEntry(name);
        }
    }

    /// <summary>After <paramref name="stored"/> was stored under a new token in place of <paramref name="entry"/>, or is that entry stored again: drops it when the earlier token changed meanwhile.</summary>
    private protected bool Promoted(string name, object entry, object stored, bool kept)
    {
        // Pairs with the token's callback: either this sees the change, or the callback finds what was stored.
        Interlocked.MemoryBarrier();
        if (entry is not ILocalEntry { TokenChanged: true })
        {
            return kept;
        }

        EvictLocal(name, stored);
        return false;
    }

    /// <summary>The token of <paramref name="changed"/> changed: what the key holds goes when it is that entry, stored again, or was built over it, directly or through others, since no token of its own is told. A whole write or a read that replaced it stays.</summary>
    // Runs in the token's callback, so it takes neither the stripe lock nor the merge lock.
    private protected void DropBuiltOver(string name, object changed)
    {
        // Pairs with the store of what was built: either this finds it, or the store sees the change.
        Interlocked.MemoryBarrier();
        try
        {
            while (_memoryCache.TryGetValue(name, out object? later) && later is not null && BuiltOver(later, changed) && Expire(name, later))
            {
                // Looked at again: what was built over it meanwhile goes too.
            }
        }
        catch (Exception) when (Disposed)
        {
            // The cache was disposed meanwhile.
        }
        catch (Exception ex)
        {
            LogDropFailed(ex, LoggedKey.Composed(_masker, name));
        }
    }

    private protected virtual void Dropping(object held)
    {
    }

    /// <summary>Links <paramref name="to"/>, made from what <paramref name="from"/> holds, to it and to all it was made over; before <paramref name="to"/> is stored.</summary>
    private protected void LinkBuilt(object? from, object? to)
    {
        if (from is null || to is null)
        {
            return;
        }

        var over = Links(from);
        if (over.Replaces != ILocalEntry.NoRefresh)
        {
            over.ReplacedBy = over.Replaces;
        }
        else
        {
            over.NumberReplacement(ref _replacements);
        }

        LinkRefresh(over, Links(to));
    }

    /// <summary>Whether <paramref name="later"/> is <paramref name="changed"/>, or was made over it, directly or through others.</summary>
    private protected bool BuiltOver(object later, object changed) =>
        ReferenceEquals(later, changed)
        || (Links(later) is { Replaces: not ILocalEntry.NoRefresh and var number } && number == Links(changed).ReplacedBy);

    /// <summary>Where <paramref name="entry"/> keeps the numbers that link it: itself, unless a custom factory made it with a type of its own.</summary>
    private protected ILocalEntry Links(object entry) =>
        entry as ILocalEntry ?? _links.GetValue(entry, static _ => (ILocalEntry)new CacheEntryFactory().Create<object?>(null, default));

    [LoggerMessage(Level = LogLevel.Warning, Message = "Unable to drop the local copy of {CacheKey}")]
    private protected partial void LogDropFailed(Exception ex, LoggedKey cacheKey);

    /// <summary>Removes <paramref name="held"/>, and without a shared tier nothing that replaces it meanwhile: a write lost there is lost for good. False when it stays, since the key's local turn is taken.</summary>
    private bool Expire(string name, object held)
    {
        if (_innerTier.IsShared)
        {
            MarkDropping(held);
            EvictLocal(name, held);
            return true;
        }

        if (held is CacheEntryFactory.ExtendableEntry { MemoryEntry: { } entry })
        {
            MarkDropping(held);
            entry.AbsoluteExpiration = DateTimeOffset.MinValue;
            return true;
        }

        return _background.TryExclusive(name, (Cache: this, Name: name, Held: held), static s =>
        {
            s.Cache.MarkDropping(s.Held);
            s.Cache.EvictLocal(s.Name, s.Held);
            return true;
        }) is not null;
    }

    // Its own token has not changed, but one that stores it again or builds over it must find it dropped.
    private void MarkDropping(object held)
    {
        (held as ILocalEntry)?.MarkTokenChanged();
        Dropping(held);
        Interlocked.MemoryBarrier();
    }

    /// <summary>Whether no local hit has read the entry within the policy's local expiration, or the cache's default when the policy sets none.</summary>
    private bool IsIdle(ILocalEntry entry, CachePolicy? policy)
    {
        var window = IdleWindow(policy);
        var last = entry.LastRead;
        return last == ILocalEntry.NeverRead || NowSeconds() - last > window.TotalSeconds;
    }

    private TimeSpan IdleWindow(CachePolicy? policy)
    {
        if (policy?.LocalExpiration is { } own && own > TimeSpan.Zero)
        {
            return own;
        }

        if (_multiLayerCacheOptions.LocalMaxExpiration is { } max && max > TimeSpan.Zero)
        {
            return max;
        }

        return TimeSpan.FromSeconds(60);
    }

    /// <summary>Reads the keys peers wrote again, off the dispatcher thread and in batches, and keeps what it read in place of the held entries.</summary>
    private protected sealed partial class PeerRefresher(MultilayerCacheBase cache) : IDisposable
    {
        private const string MetricStarted = "uipath.caching.peer_refresh.started";
        private const string MetricKept = "uipath.caching.peer_refresh.kept";
        private const string MetricDiscarded = "uipath.caching.peer_refresh.discarded";
        private const string MetricDropped = "uipath.caching.peer_refresh.dropped";
        private const string EventDropped = "uipath.caching.peer_refresh.dropped";
        private const string MetricReadMs = "uipath.caching.peer_refresh.read_ms";
        private const string TagCache = "cache.name";
        private const string TagReason = "reason";
        private const string ReasonIdle = "idle";
        private const string ReasonNewerLocal = "newer_local";
        private const string ReasonNotFound = "not_found";
        private const string ReasonFailed = "failed";
        private const string ReasonTimedOut = "timed_out";
        private const string ReasonDeclined = "declined";
        private const string ReasonOverflow = "overflow";
        private const string ReasonStillDirty = "still_dirty";
        private const string ReasonExpired = "expired";
        private const string ReasonNotKept = "not_kept";

        // Where Reasons lists it.
        private const int IdleIndex = 0;

        private static readonly string[] Reasons = [ReasonIdle, ReasonNotFound, ReasonFailed, ReasonTimedOut, ReasonDeclined, ReasonOverflow, ReasonStillDirty, ReasonExpired, ReasonNotKept];

        // Outcomes are counted as they happen and reported per drained batch, and at intervals while only idle drops arrive.
        private static readonly TimeSpan FlushInterval = TimeSpan.FromSeconds(10);

        private readonly ILogger _logger = cache._logger;
        // Taken to add a key and to dispose; a key's own transitions lock its item.
        private readonly Lock _gate = new();
        private readonly ConcurrentDictionary<string, Item> _items = new(StringComparer.Ordinal);
        private readonly ConcurrentQueue<Item> _order = new();
        private readonly Lock _flushGate = new();
        private readonly long[] _dropped = new long[Reasons.Length];
        private readonly SemaphoreSlim _signal = new(0);
        // The one loop drains one batch at a time, so each drain reuses this list and the array it grew to.
        private readonly List<Taken> _batch = [];
        private readonly CancellationTokenSource _stop = new();
        private Task? _loop;
        private bool _disposed;
        private int _pending;
        // Numbers the kept refreshes: a replaced entry and the copy kept in its place carry the same number, so an event that reaches only the replaced entry's token finds the copy, and neither references the other.
        private long _started;
        private long _kept;
        private long _discarded;
        private long _flushedAt = cache._clock.GetTimestamp();
        private Tags? _tags;

        private enum Phase
        {
            Queued,
            Reading,
        }

        internal int MaxQueued { get; set; } = 10_000;

        /// <summary>Queued and reading keys.</summary>
        internal int Pending => Volatile.Read(ref _pending);

        /// <summary>Test seam: awaited before each drain.</summary>
        internal Task? Hold { get; set; }

        /// <summary>Queues the held entry's key for a refresh; false, and the entry is dropped, when it cannot be refreshed. Runs on the dispatcher thread, so it never blocks on a read.</summary>
        public bool TryEnqueue(RefreshMetadataState held)
        {
            if (Volatile.Read(ref _disposed) || !cache._connectionState.IsConnected)
            {
                return false;
            }

            // Not read within the local expiration: this node has no use for a fresher copy, so it drops as it did before refreshing existed.
            if (held.CacheEntity is ILocalEntry tracked && cache.IsIdle(tracked, held.Refresh?.Policy))
            {
                Interlocked.Increment(ref _dropped[IdleIndex]);
                FlushIfDue();
                return false;
            }

            // Before the key is queued: a mark taken while counting is off would keep every refresh out.
            cache._background.Track();

            var name = held.CacheKey.Name;
            while (true)
            {
                var queued = _items.TryGetValue(name, out var item) ? TryCoalesce(item, held) : TryAdd(name, held);
                if (queued is { } result)
                {
                    return result;
                }
            }
        }

        /// <summary>A held entry's token changed: a removal, loss or write that reached only the token of an entry a refresh replaced drops what the refresh kept. Runs on the dispatcher thread.</summary>
        public void TokenChanged(RefreshMetadataState held)
        {
            if (Volatile.Read(ref _disposed))
            {
                return;
            }

            // Runs under the token's notify lock, as every change callback does, on the thread that delivers events: takes neither the item nor the stripe lock, which a keep holds.
            // Pairs with the keep: either this sees the copy installed, or the keep sees the token changed.
            Interlocked.MemoryBarrier();
            try
            {
                if (RefreshedCopy(held) is { } copy)
                {
                    cache.EvictLocal(held.CacheKey.Name, copy);
                }
            }
            catch (ObjectDisposedException) when (Volatile.Read(ref _disposed))
            {
                // The cache was disposed meanwhile.
            }
        }

        public void Dispose()
        {
            Task? loop;
            lock (_gate)
            {
                if (Volatile.Read(ref _disposed))
                {
                    return;
                }

                Volatile.Write(ref _disposed, true);
                loop = _loop;
            }

            foreach (var item in _items.Values)
            {
                lock (item)
                {
                    Remove(item);
                }
            }

            _order.Clear();
            Flush();
            _stop.Cancel();
            if (loop is null)
            {
                Release();
            }
        }

        /// <summary>Reports the outcomes counted since the last report, one metric each.</summary>
        internal void Flush()
        {
            try
            {
                // One report at a time, so a caller that flushes finds what another flush took already recorded.
                using var scope = _flushGate.EnterScope();
                var tags = CachedTags();
                TrackCount(MetricStarted, ref _started, tags.Cache);
                TrackCount(MetricKept, ref _kept, tags.Cache);
                TrackCount(MetricDiscarded, ref _discarded, tags.Discarded);
                for (var i = 0; i < _dropped.Length; i++)
                {
                    TrackCount(MetricDropped, ref _dropped[i], tags.Dropped[i]);
                }
            }
            catch (Exception ex)
            {
                cache.Telemetry.TryTrackException(ex);
            }
        }

        /// <summary>The copy a kept refresh installed in place of the held entry, while it is the local entry; null when none is, or a later write replaced it.</summary>
        private object? RefreshedCopy(RefreshMetadataState held) =>
            held.CacheEntity is ILocalEntry { ReplacedBy: not ILocalEntry.NoRefresh and var refresh }
            && cache._memoryCache.TryGetValue(held.CacheKey.Name, out var current)
            && current is ILocalEntry { Replaces: var replaces }
            && replaces == refresh
                ? current
                : null;

        /// <summary>Folds the write into the key's queued or reading refresh; null when the item ended meanwhile.</summary>
        private bool? TryCoalesce(Item item, RefreshMetadataState held)
        {
            lock (item)
            {
                if (item.Removed)
                {
                    return null;
                }

                // The read may have begun before this write: it reads once more.
                if (item.Phase == Phase.Reading)
                {
                    item.Dirty = true;
                }

                // A concurrent loss or a local write may have replaced the entry the event hit: nothing is kept for it.
                if (!cache.IsLocalEntry(item.Name, held.CacheEntity))
                {
                    return false;
                }

                item.State = held;
                return true;
            }
        }

        /// <summary>Queues the key; null when another write queued it meanwhile.</summary>
        private bool? TryAdd(string name, RefreshMetadataState held)
        {
            lock (_gate)
            {
                // Under the lock that disposes: the local tier is disposed only after this refresher.
                if (Volatile.Read(ref _disposed))
                {
                    return false;
                }

                if (_items.ContainsKey(name))
                {
                    return null;
                }

                if (!cache.IsLocalEntry(name, held.CacheEntity))
                {
                    // A write a refresh's read may predate, heard only by the token of the entry it replaced.
                    if (RefreshedCopy(held) is { } copy)
                    {
                        cache.DropLocal(name, copy);
                    }

                    return false;
                }

                if (Volatile.Read(ref _pending) < MaxQueued)
                {
                    var item = new Item(name, held, cache._clock.GetTimestamp());
                    _items[name] = item;
                    Interlocked.Increment(ref _pending);
                    _order.Enqueue(item);
                    _loop ??= Task.Run(RunAsync, CancellationToken.None);
                    // Under the lock, so it cannot follow the loop disposing the signal.
                    _signal.Release();
                    return true;
                }
            }

            Dropped(held, ReasonOverflow);
            return false;
        }

        private async Task RunAsync()
        {
            var stop = _stop.Token;
            try
            {
                while (true)
                {
                    await _signal.WaitAsync(stop).ConfigureAwait(false);
                    while (!_order.IsEmpty)
                    {
                        if (Hold is { } hold)
                        {
                            await hold.WaitAsync(stop).ConfigureAwait(false);
                        }

                        await DrainAsync(stop).ConfigureAwait(false);
                    }
                }
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                // Disposed.
            }
            finally
            {
                Release();
            }
        }

        /// <summary>Refreshes one batch. A failure past the per-key handling drops the batch's keys and leaves the loop running: a stopped loop would leave every later refresh queued for good.</summary>
        private async Task DrainAsync(CancellationToken stop)
        {
            var batch = _batch;
            try
            {
                Take(batch);
                if (batch.Count > 0)
                {
                    await RefreshAsync(batch, stop).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (!stop.IsCancellationRequested)
            {
                foreach (var taken in batch)
                {
                    Abandon(taken.Item, ex);
                }
            }
            finally
            {
                // Lets go of the batch's items and states; the array stays for the next drain.
                batch.Clear();
                Flush();
            }
        }

        /// <summary>Takes up to a batch of queued keys into <paramref name="batch"/> for a read; a key that waited past the timeout drops instead.</summary>
        private void Take(List<Taken> batch)
        {
            var timeout = BoundedTimeout(cache._multiLayerCacheOptions.Timeout);
            // An infinite Timeout bounds neither the wait in the queue nor the read.
            var bounded = timeout != Timeout.InfiniteTimeSpan;
            while (batch.Count < cache.BatchChunkSize && _order.TryDequeue(out var item))
            {
                lock (item)
                {
                    if (item.Removed)
                    {
                        continue;
                    }

                    try
                    {
                        // A key that waited past the timeout is still read while the retry window allows it.
                        if (bounded && cache._clock.GetElapsedTime(item.EnqueuedAt) > timeout && !WithinRetryWindow(item))
                        {
                            End(item, ReasonExpired);
                            continue;
                        }

                        item.Phase = Phase.Reading;
                        item.Dirty = false;
                        batch.Add(new Taken(item, item.State, cache._background.Mark(item.Name), cache.StaleDropNow()));
                    }
                    catch (Exception ex)
                    {
                        End(item, ReasonFailed, ex);
                    }
                }
            }
        }

        /// <summary>Reads the batch, one inner read per value type and policy, and settles each key on what its read found.</summary>
        private async Task RefreshAsync(List<Taken> batch, CancellationToken stop)
        {
            var limit = BoundedTimeout(cache._multiLayerCacheOptions.Timeout);
            // Timed by the cache's clock, so a test moves the deadline instead of waiting for it.
            using var deadline = limit == Timeout.InfiniteTimeSpan ? new CancellationTokenSource() : new CancellationTokenSource(limit, cache._clock);
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(stop, deadline.Token);
            // Every key under one target, as when the cache's keys share one policy: one read, with no grouping and no copy of the batch.
            var target = batch[0].Held.Refresh!.Value;
            if (OneTarget(batch, target))
            {
                var keys = new CacheKey[batch.Count];
                for (var i = 0; i < keys.Length; i++)
                {
                    keys[i] = batch[i].Held.CacheKey;
                }

                var (found, failure, error) = await ReadAsync(target, keys, timeout, stop).ConfigureAwait(false);
                if (!stop.IsCancellationRequested)
                {
                    for (var i = 0; i < batch.Count; i++)
                    {
                        Settle(batch[i], found?[i], failure, error);
                    }
                }

                return;
            }

            var reads = batch
                .GroupBy(static t => t.Held.Refresh!.Value)
                .Select(g => g.ToArray())
                .Select(taken => (Taken: taken, Read: ReadAsync(taken[0].Held.Refresh!.Value, [.. taken.Select(static t => t.Held.CacheKey)], timeout, stop)))
                .ToArray();
            foreach (var (taken, read) in reads)
            {
                var (found, failure, error) = await read.ConfigureAwait(false);
                if (stop.IsCancellationRequested)
                {
                    return;
                }

                for (var i = 0; i < taken.Length; i++)
                {
                    Settle(taken[i], found?[i], failure, error);
                }
            }

            static bool OneTarget(List<Taken> batch, PeerRefreshTarget target)
            {
                for (var i = 1; i < batch.Count; i++)
                {
                    if (!EqualityComparer<PeerRefreshTarget>.Default.Equals(batch[i].Held.Refresh!.Value, target))
                    {
                        return false;
                    }
                }

                return true;
            }
        }

        /// <summary>One read from the master, within the cache timeout; on failure the reason the keys drop, none when the refresher stopped.</summary>
        private async Task<(PeerRead[]? Found, string? Failure, Exception? Error)> ReadAsync(PeerRefreshTarget target, CacheKey[] keys, CancellationTokenSource timeout, CancellationToken stop)
        {
            Interlocked.Add(ref _started, keys.Length);
            var started = cache._clock.GetTimestamp();
            try
            {
                var reading = ReadOnMasterAsync(target, keys, timeout.Token);
                try
                {
                    // The inner tier may not cancel a command in flight; the wait is bounded, not only the read.
                    var found = await reading.WaitAsync(timeout.Token).ConfigureAwait(false);
                    return found.Length == keys.Length ? (found, null, null) : (null, ReasonFailed, new InvalidOperationException($"The inner tier returned {found.Length} entries for {keys.Length} keys."));
                }
                catch (OperationCanceledException)
                {
                    reading.Forget();
                    throw;
                }
            }
            catch (Exception) when (stop.IsCancellationRequested)
            {
                return (null, null, null);
            }
            catch (OperationCanceledException) when (timeout.IsCancellationRequested)
            {
                return (null, ReasonTimedOut, null);
            }
            catch (Exception ex)
            {
                return (null, ReasonFailed, ex);
            }
            finally
            {
                TrackReadMs(cache._clock.GetElapsedTime(started).TotalMilliseconds);
            }
        }

        /// <summary>Holds the master scope until the read ends, abandoned or not: commands it sends after its first await demand the master too.</summary>
        private async Task<PeerRead[]> ReadOnMasterAsync(PeerRefreshTarget target, CacheKey[] keys, CancellationToken token)
        {
            using (cache._innerTier.Shared?.DemandMaster())
            {
                return await target.Reader.ReadAsync(cache, keys, target.Policy, token).ConfigureAwait(false);
            }
        }

        /// <summary>Keeps, re-reads or drops the key. Under the item's lock, so a peer write that marks it lands before the keep, and is read again, or after, on the replaced entry's token, where its successor drops.</summary>
        private void Settle(Taken taken, PeerRead? read, string? failure, Exception? error)
        {
            var item = taken.Item;
            lock (item)
            {
                if (item.Removed)
                {
                    return;
                }

                try
                {
                    if (failure is not null)
                    {
                        // A read that timed out is tried again while the retry window allows; a read that failed drops, as the inner tier may be down.
                        if (failure == ReasonTimedOut && WithinRetryWindow(item))
                        {
                            Requeue(item);
                        }
                        else
                        {
                            End(item, failure, error);
                        }
                    }
                    else if (item.Dirty)
                    {
                        if (MayRetry(item))
                        {
                            Requeue(item);
                        }
                        else
                        {
                            End(item, ReasonStillDirty);
                        }
                    }
                    else if (read is not { Found: true } found)
                    {
                        End(item, ReasonNotFound);
                    }
                    else if (!cache.Keeps(found.Entry!))
                    {
                        // The peer's write made the held entry out of date, and the reread may not take its place.
                        End(item, ReasonNotKept);
                    }
                    else
                    {
                        // A value Redis holds now has replaced the expired copy a failed removal left, so its note has no copy to refuse.
                        cache.ClearStaleDrop(item.Name, taken.StartedAt);
                        Keep(item, found, taken.Mark);
                    }
                }
                catch (Exception ex)
                {
                    End(item, ReasonFailed, ex);
                }
            }
        }

        private void Keep(Item item, PeerRead read, long mark)
        {
            var held = item.State;
            // Numbered before the keep: the copy carries the number before any thread can see it installed.
            if (held.CacheEntity is ILocalEntry replaced)
            {
                replaced.NumberReplacement(ref cache._replacements);
            }

            switch (held.Refresh!.Value.Reader.Keep(cache, held, read, mark, out var installed))
            {
                case PeerKeep.Kept:
                    if (installed is not null)
                    {
                        Interlocked.MemoryBarrier();
                        // The replaced entry's token changed before the copy was installed, so its change found none.
                        if (held.Token.HasChanged)
                        {
                            cache.DropLocal(item.Name, installed);
                        }
                    }

                    Remove(item);
                    Interlocked.Increment(ref _kept);
                    break;
                case PeerKeep.Replaced:
                    Remove(item);
                    Interlocked.Increment(ref _discarded);
                    LogDiscarded(Logged(held));
                    break;
                case PeerKeep.Declined when !item.Requeued:
                    // A write of a key in the same stripe, or of this key still in flight: read once more.
                    Requeue(item);
                    break;
                case PeerKeep.Declined when WithinRetryWindow(item) && !cache._background.WriteInFlight(item.Name):
                    // The stripe changed under the read; a write still in flight would decline the next read too, so that drops, as before the window.
                    Requeue(item);
                    break;
                case PeerKeep.Declined:
                    End(item, ReasonDeclined);
                    break;
                default:
                    End(item, ReasonFailed);
                    break;
            }
        }

        /// <summary>Under the item's lock.</summary>
        private void Requeue(Item item)
        {
            item.Requeued = true;
            item.Phase = Phase.Queued;
            item.EnqueuedAt = cache._clock.GetTimestamp();
            _order.Enqueue(item);
        }

        /// <summary>Whether a refresh that could not settle reads the key once more: once in any case, and again while the retry window allows. Under the item's lock.</summary>
        private bool MayRetry(Item item) => !item.Requeued || WithinRetryWindow(item);

        /// <summary>Whether the first peer write the held copy misses is younger than the policy's retry window; never with a window of zero. Under the item's lock.</summary>
        private bool WithinRetryWindow(Item item)
        {
            var window = item.State.Refresh!.Value.Policy.RefreshLocalRetryWindow ?? DefaultRefreshLocalRetryWindow;
            return window > TimeSpan.Zero && cache._clock.GetElapsedTime(item.HeldSince) <= window;
        }

        /// <summary>Ends a key a failed drain left unsettled; the key is dropped if it can be, and ends either way.</summary>
        private void Abandon(Item item, Exception failure)
        {
            lock (item)
            {
                if (item.Removed)
                {
                    return;
                }

                try
                {
                    End(item, ReasonFailed, failure);
                }
                catch (Exception ex)
                {
                    // End let the key go before it threw.
                    cache.Telemetry.TryTrackException(ex);
                }
            }
        }

        /// <summary>Drops the held entry and ends the key's refresh. Under the item's lock.</summary>
        private void End(Item item, string reason, Exception? failure = null)
        {
            try
            {
                cache.DropLocal(item.Name, item.State.CacheEntity);
            }
            finally
            {
                Remove(item);
            }

            Dropped(item.State, reason, failure);
        }

        /// <summary>Ends the key's refresh. Under the item's lock.</summary>
        private void Remove(Item item)
        {
            if (item.Removed)
            {
                return;
            }

            item.Removed = true;
            _items.TryRemove(new KeyValuePair<string, Item>(item.Name, item));
            Interlocked.Decrement(ref _pending);
        }

        private void Dropped(RefreshMetadataState held, string reason, Exception? failure = null)
        {
            var index = Array.IndexOf(Reasons, reason);
            Interlocked.Increment(ref _dropped[index]);
            // Only a drop that points at the inner tier is worth an event of its own; the rest are counted.
            if (reason is ReasonTimedOut or ReasonFailed)
            {
                cache.Telemetry.TryTrackEvent(EventDropped, CachedTags().Dropped[index]);
            }

            LogDropped(failure, Logged(held), reason);
        }

        private Tags CachedTags() => _tags ??= new Tags(cache.Name);

        private void FlushIfDue()
        {
            var last = Volatile.Read(ref _flushedAt);
            var now = cache._clock.GetTimestamp();
            if (cache._clock.GetElapsedTime(last, now) >= FlushInterval && Interlocked.CompareExchange(ref _flushedAt, now, last) == last)
            {
                TryFlush();
            }
        }

        // The dispatcher does not wait on a flush under way: the report of the drain's flush counts what it takes.
        private void TryFlush()
        {
            if (_flushGate.TryEnter())
            {
                try
                {
                    Flush();
                }
                finally
                {
                    _flushGate.Exit();
                }
            }
        }

        private void TrackCount(string name, ref long counter, TelemetryTags<string> tags)
        {
            var count = Interlocked.Exchange(ref counter, 0);
            if (count > 0)
            {
                cache.Telemetry.TrackMetric(name, count, tags);
            }
        }

        private void TrackReadMs(double milliseconds)
        {
            try
            {
                cache.Telemetry.TrackMetric(MetricReadMs, milliseconds, [new(TagCache, cache.Name)]);
            }
            catch (Exception ex)
            {
                cache.Telemetry.TryTrackException(ex);
            }
        }

        private void Release()
        {
            _stop.Dispose();
            _signal.Dispose();
        }

        private LoggedKey Logged(RefreshMetadataState held) => LoggedKey.For(cache._masker, held.CallerKey, held.CacheKey.Name, held.EntryType);

        [LoggerMessage(Level = LogLevel.Debug, Message = "Refresh of {CacheKey} discarded: a newer local change won.")]
        private partial void LogDiscarded(LoggedKey cacheKey);

        [LoggerMessage(Level = LogLevel.Debug, Message = "Refresh of {CacheKey} dropped the local copy: {Reason}.")]
        private partial void LogDropped(Exception? failure, LoggedKey cacheKey, string reason);

        /// <summary>A key taken into a read: the entry it read for, and the mark taken before.</summary>
        private readonly record struct Taken(Item Item, RefreshMetadataState Held, long Mark, long StartedAt);

        /// <summary>One key's refresh, from its first queued write until it keeps, discards or drops; transitions lock it.</summary>
        private sealed class Item(string name, RefreshMetadataState state, long enqueuedAt)
        {
            public string Name { get; } = name;

            /// <summary>The held entry the latest write hit.</summary>
            public RefreshMetadataState State { get; set; } = state;

            public long EnqueuedAt { get; set; } = enqueuedAt;

            /// <summary>When the first write the held copy misses was heard; the retry window is measured from it.</summary>
            public long HeldSince { get; } = enqueuedAt;

            public Phase Phase { get; set; }

            /// <summary>A peer wrote the key again since its read began.</summary>
            public bool Dirty { get; set; }

            /// <summary>Read once more already, after a write during its read, a declined keep or a timed-out read: a key is re-queued once for the first two, and again only within the retry window.</summary>
            public bool Requeued { get; set; }

            public bool Removed { get; set; }
        }

        /// <summary>The tags of each metric and event, built once per refresher.</summary>
        private sealed class Tags(string cacheName)
        {
            public TelemetryTags<string> Cache { get; } = [new(TagCache, cacheName)];

            public TelemetryTags<string> Discarded { get; } = [new(TagCache, cacheName), new(TagReason, ReasonNewerLocal)];

            public TelemetryTags<string>[] Dropped { get; } = [.. Reasons.Select(reason => new TelemetryTags<string>([new KeyValuePair<string, string>(TagCache, cacheName), new KeyValuePair<string, string>(TagReason, reason)]))];
        }
    }
}
