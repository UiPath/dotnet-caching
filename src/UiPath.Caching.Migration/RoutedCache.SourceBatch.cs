using System.Runtime.ExceptionServices;

namespace UiPath.Caching.Migration;

internal sealed partial class RoutedCache<T>
{
    private const int SourcePublishSlice = 16;

    private static async ValueTask<SourceSnapshot<T>[]?> ReadSourceBatchAsync(IInPlaceSourceCache<T> source, string[] keys, CancellationToken token)
    {
        try
        {
            var results = await source.GetManyAsync(keys, token).ConfigureAwait(false);
            return results?.Length == keys.Length ? results : null;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && (ex is not OperationCanceledException || !token.IsCancellationRequested))
        {
            return null;
        }
    }

    private static async ValueTask<(WriteResult[] Results, bool Complete, OperationCanceledException? Canceled)> SendSourceBatchAsync(
        IInPlaceSourceCache<T> source, KeyValuePair<string, T?>[] entries, DateTimeOffset? deadline, CancellationToken token)
    {
        var progress = new SourceBatchProgress(entries.Length);
        try
        {
            var results = await source.WriteManyAsync(entries, deadline is { } at ? CacheExpiry.At(at) : CacheExpiry.Default, progress, token).ConfigureAwait(false);
            var complete = results?.Length == entries.Length && Array.TrueForAll(results, result => IsSourceBatchOutcome(result.Outcome));
            return (progress.Seal(complete ? results : null), complete, null);
        }
        catch (OperationCanceledException ex) when (token.IsCancellationRequested)
        {
            return (progress.Seal(), false, ex);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return (progress.Seal(), false, null);
        }
    }

    private static async Task<Exception?> AwaitSourcePublishSliceAsync(List<Task> announcements)
    {
        try
        {
            await Task.WhenAll(announcements).ConfigureAwait(false);
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private static bool IsSourceBatchOutcome(WriteOutcome outcome) =>
        outcome is WriteOutcome.Committed or WriteOutcome.NotSent or WriteOutcome.Unknown;

    private static bool SourceHitExpired(PathRead<T> read, DateTimeOffset now) =>
        read.Expiration is { } deadline && deadline <= now;

    private static bool NeedsSourceFactory(ReadOutcome outcome) =>
        outcome is ReadOutcome.Absent or ReadOutcome.Unreadable or ReadOutcome.Unavailable;

    private static void TrackSourceExpiration(PriorityQueue<int, DateTimeOffset> expirations, int index, PathRead<T> read)
    {
        if (read.Expiration is { } deadline)
        {
            expirations.Enqueue(index, deadline);
        }
    }

    private async ValueTask<KeyValuePair<CacheKey, T?>[]?> TrySourceBatchReadAsync(CacheKey[] cacheKeys, string[] keys, CancellationToken token)
    {
        using var admission = Admit(out var route);
        if (_inPlaceSource is not { } source || !ReferenceEquals(Client(route), _source))
        {
            return null;
        }

        var reads = await ReadInPlaceBatchAsync(source, keys, route, token).ConfigureAwait(false);
        return [.. cacheKeys.Select((key, index) => KeyValuePair.Create(key, FinalSourceBatchValue(reads[index], route)))];
    }

    private async ValueTask<SourceBatchRead[]> ReadInPlaceBatchAsync(IInPlaceSourceCache<T> source, string[] keys, Route route, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var result = new SourceBatchRead[keys.Length];
        var remote = new SourceBatchHit?[keys.Length];
        var pending = new List<int>();
        using var localHits = route.Tier && _registration.LocalCap > TimeSpan.Zero
            ? new SourceBatchLocalHits(_core.Tier, _registration.Name, _epoch, keys, result)
            : null;
        for (var i = 0; i < keys.Length; i++)
        {
            if (localHits is not null && TryLocalValue(new LocalKey(_registration.Name, keys[i]), route, out var value, out var deadline))
            {
                result[i] = new SourceBatchRead(new PathRead<T>(ReadOutcome.Found, value, deadline), IsLocal: true);
                localHits.Track(keys[i], i, deadline);
            }
            else
            {
                pending.Add(i);
            }
        }

        while (pending.Count > 0)
        {
            var fetched = await FetchSourceBatchAsync(source, keys, pending, route, token).ConfigureAwait(false);
            for (var i = 0; i < pending.Count; i++)
            {
                remote[pending[i]] = fetched[i];
            }

            // Only local observations that expired or were invalidated while fetching need another read.
            pending.Clear();
            localHits?.CollectInvalidated(_core.Clock.GetUtcNow(), pending);
        }

        for (var i = 0; i < keys.Length; i++)
        {
            if (remote[i] is { } hit)
            {
                result[i] = new SourceBatchRead(ObserveSourceBatchRead(hit, keys[i], route));
            }
        }

        return result;
    }

    private T? FinalSourceBatchValue(SourceBatchRead hit, Route route)
    {
        if (hit.IsLocal)
        {
            RouterTelemetry.CountLocalHit(_registration.Name, _registration.Group, route);
        }

        return hit.Read.Value;
    }

    private async ValueTask<SourceBatchHit[]> FetchSourceBatchAsync(IInPlaceSourceCache<T> source, string[] keys, List<int> pending, Route route, CancellationToken token)
    {
        var requested = new string[pending.Count];
        var marks = new FillMark[pending.Count];
        for (var i = 0; i < pending.Count; i++)
        {
            var key = requested[i] = keys[pending[i]];
            if (route.Tier && _registration.LocalCap > TimeSpan.Zero)
            {
                marks[i] = _core.Tier.Capture(new LocalKey(_registration.Name, key), _epoch);
            }
        }

        var started = _core.Clock.GetUtcNow();
        var snapshots = await ReadSourceBatchAsync(source, requested, token).ConfigureAwait(false);
        var fetched = new SourceBatchHit[pending.Count];
        for (var i = 0; i < pending.Count; i++)
        {
            var snapshot = snapshots is null ? new SourceSnapshot<T>(SourceRead<T>.Unavailable) : snapshots[i];
            fetched[i] = new SourceBatchHit(snapshot, marks[i], started);
        }

        return fetched;
    }

    private PathRead<T> ObserveSourceBatchRead(SourceBatchHit hit, string key, Route route)
    {
        var read = _source.Interpret(hit.Snapshot);
        if (read.Kind == ReadOutcome.Found)
        {
            Hit(read, new LocalKey(_registration.Name, key), hit.Mark, hit.Started, route.Path, route.Reason, route.Tier && !read.Uncached);
            return read;
        }

        if (read.Kind != ReadOutcome.Absent)
        {
            CountFirstReadFailure(read.Kind, route);
        }

        if (read.Kind == ReadOutcome.Unavailable && route.Path == RoutePath.Library)
        {
            throw LibraryReadUnavailable();
        }

        RouterTelemetry.CountMiss(_registration.Name, _registration.Group, route);
        return read;
    }

    private async ValueTask<KeyValuePair<TState, T?>[]?> TryGetOrAddSourceBatchAsync<TState>(KeyValuePair<string, TState>[] keyed, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        using var admission = Admit(out var route);
        if (_inPlaceSource is not { } source || !ReferenceEquals(Client(route), _source))
        {
            return null;
        }

        var keys = keyed.Select(pair => pair.Key).ToArray();
        var states = new KeyState[keys.Length];
        var guards = new FillGuard[keys.Length];
        var epoch = _epoch.Value;
        for (var i = 0; i < keys.Length; i++)
        {
            var state = states[i] = _keys.Acquire(keys[i]);
            guards[i] = new FillGuard(state.Generation, epoch);
        }

        try
        {
            var reads = await ReadInPlaceBatchAsync(source, keys, route, token).ConfigureAwait(false);
            var missing = new List<int>();
            var expirations = new PriorityQueue<int, DateTimeOffset>();
            for (var i = 0; i < reads.Length; i++)
            {
                reads[i] = reads[i] with { Guard = guards[i] };
                TrackSourceExpiration(expirations, i, reads[i].Read);
                if (NeedsSourceFactory(reads[i].Read.Kind))
                {
                    missing.Add(i);
                }
            }

            await GenerateSourceFillsAsync(keyed, missing, generator, reads, states, expirations, route, expiry, token).ConfigureAwait(false);
            var cutoff = await RetryExpiredSourceHitsAsync(source, keyed, keys, generator, reads, states, expirations, route, expiry, token).ConfigureAwait(false);

            return [.. keyed.Select((pair, index) => KeyValuePair.Create(pair.Value, SourceHitExpired(reads[index].Read, cutoff) ? null : FinalSourceBatchValue(reads[index], route)))];
        }
        finally
        {
            for (var i = 0; i < keys.Length; i++)
            {
                _keys.Release(keys[i], states[i]);
            }
        }
    }

    private async Task<DateTimeOffset> RetryExpiredSourceHitsAsync<TState>(IInPlaceSourceCache<T> source, KeyValuePair<string, TState>[] keyed, string[] keys, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, SourceBatchRead[] reads, KeyState[] states, PriorityQueue<int, DateTimeOffset> expirations, Route route, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        var retried = new HashSet<string>(StringComparer.Ordinal);
        var expired = new List<int>();
        var reread = new List<int>();
        while (true)
        {
            var cutoff = _core.Clock.GetUtcNow();
            CollectExpiredSourceHits(expirations, keys, reads, states, retried, expired, reread, cutoff);
            if (expired.Count == 0 && reread.Count == 0)
            {
                return cutoff;
            }

            if (reread.Count > 0)
            {
                reread.Sort();
                await RereadExpiredSourceHitsAsync(source, keys, reads, expirations, retried, expired, reread, route, token).ConfigureAwait(false);
            }

            expired.Sort();
            foreach (var index in expired)
            {
                retried.Add(keys[index]);
            }

            await GenerateSourceFillsAsync(keyed, expired, generator, reads, states, expirations, route, expiry, token).ConfigureAwait(false);
        }
    }

    private void CollectExpiredSourceHits(PriorityQueue<int, DateTimeOffset> expirations, string[] keys, SourceBatchRead[] reads, KeyState[] states, HashSet<string> retried, List<int> expired, List<int> reread, DateTimeOffset cutoff)
    {
        expired.Clear();
        reread.Clear();
        while (expirations.TryPeek(out var index, out var deadline) && deadline <= cutoff)
        {
            expirations.Dequeue();
            var hit = reads[index];
            // Keep the original write guard even if we reread a newer observation.
            reads[index] = new SourceBatchRead(PathRead<T>.Of(ReadOutcome.Absent), hit.Guard);
            if (hit.IsLocal || FillGuardChanged(states[index], hit.Guard))
            {
                reread.Add(index);
            }
            else if (!retried.Contains(keys[index]))
            {
                expired.Add(index);
            }
        }
    }

    private async Task RereadExpiredSourceHitsAsync(IInPlaceSourceCache<T> source, string[] keys, SourceBatchRead[] reads, PriorityQueue<int, DateTimeOffset> expirations, HashSet<string> retried, List<int> expired, List<int> reread, Route route, CancellationToken token)
    {
        var fetched = await FetchSourceBatchAsync(source, keys, reread, route, token).ConfigureAwait(false);
        for (var i = 0; i < reread.Count; i++)
        {
            var index = reread[i];
            // As on the first read, library-route unavailability throws. Other keys' factories and fills may already have run.
            var read = ObserveSourceBatchRead(fetched[i], keys[index], route);
            reads[index] = new SourceBatchRead(read, reads[index].Guard);
            TrackSourceExpiration(expirations, index, read);
            if (NeedsSourceFactory(read.Kind) && !retried.Contains(keys[index]))
            {
                expired.Add(index);
            }
        }
    }

    private async Task GenerateSourceFillsAsync<TState>(KeyValuePair<string, TState>[] keyed, List<int> missing, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, SourceBatchRead[] reads, KeyState[] states, PriorityQueue<int, DateTimeOffset> expirations, Route route, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        if (missing.Count == 0)
        {
            return;
        }

        foreach (var _ in missing)
        {
            RouterTelemetry.CountFactoryRun(_registration.Name, _registration.Group, route);
        }

        var made = await generator([.. missing.Select(index => keyed[index].Value)], token).ConfigureAwait(false);
        var byState = new Dictionary<TState, T?>();
        foreach (var (state, value) in made)
        {
            byState[state] = value;
        }

        var fills = new Dictionary<string, Task<SourceBatchRead>>(StringComparer.Ordinal);
        var selected = new Task<SourceBatchRead>?[missing.Count];
        for (var i = 0; i < missing.Count; i++)
        {
            var index = missing[i];
            var (key, state) = keyed[index];
            if (!fills.TryGetValue(key, out var fill) && byState.TryGetValue(state, out var value) && value is not null)
            {
                fill = FillSourceBatchKeyAsync(key, value, states[index], reads[index].Guard, route, expiry, token);
                fills.Add(key, fill);
            }

            selected[i] = fill;
        }

        await Task.WhenAll(fills.Values).ConfigureAwait(false);
        for (var i = 0; i < selected.Length; i++)
        {
            if (selected[i] is { } fill)
            {
                var index = missing[i];
                var reading = reads[index] = await fill.ConfigureAwait(false);
                TrackSourceExpiration(expirations, index, reading.Read);
            }
        }
    }

    private async Task<SourceBatchRead> FillSourceBatchKeyAsync(string key, T value, KeyState state, FillGuard guard, Route route, CacheExpiry expiry, CancellationToken token)
    {
        var local = new LocalKey(_registration.Name, key);
        var mark = _core.Tier.Capture(local, _epoch);
        var fill = new FillBox<T>();
        await WriteAsync(key, value, expiry, route, guard, asFill: true, fill, token).ConfigureAwait(false);
        if (fill.GuardRejected)
        {
            return await ReadGuardedSourceFillAsync(key, local, value, state, token, countLocalHit: false).ConfigureAwait(false);
        }

        var read = TryKeepFillWinner(local, mark, route.Tier, fill, out var winner)
            ? new PathRead<T>(ReadOutcome.Found, winner, fill.StoredExpiration)
            : new PathRead<T>(ReadOutcome.Found, value, null);
        return new SourceBatchRead(read, guard);
    }

    private async ValueTask<SourceBatchRead> ReadGuardedSourceFillAsync(string key, LocalKey local, T candidate, KeyState state, CancellationToken token, bool countLocalHit = true)
    {
        using var admission = Admit(out var current);
        var guard = new FillGuard(state.Generation, _epoch.Value);
        if (TryLocalValue(local, current, out var currentValue, out var deadline))
        {
            if (countLocalHit)
            {
                RouterTelemetry.CountLocalHit(_registration.Name, _registration.Group, current);
            }

            return new SourceBatchRead(new PathRead<T>(ReadOutcome.Found, currentValue, deadline), guard, IsLocal: true);
        }

        var mark = _core.Tier.Capture(local, _epoch);
        var started = _core.Clock.GetUtcNow();
        PathRead<T> read;
        try
        {
            read = await ReadPathAsync(Client(current), key, pointRead: true, token).ConfigureAwait(false);
        }
        catch (CacheUnavailableException)
        {
            read = PathRead<T>.Of(ReadOutcome.Unavailable);
        }

        if (read.Kind == ReadOutcome.Found)
        {
            Hit(read, local, mark, started, current.Path, current.Reason, current.Tier && !read.Uncached);
            return new SourceBatchRead(read, guard);
        }

        if (read.Kind != ReadOutcome.Absent)
        {
            CountFirstReadFailure(read.Kind, current);
        }

        // The guarded read is advisory. The candidate can still answer the caller.
        return new SourceBatchRead(new PathRead<T>(ReadOutcome.Found, candidate, null), guard);
    }

    private bool CompleteEmptySourceWrite(CancellationToken token)
    {
        _core.ThrowIfStopped();
        token.ThrowIfCancellationRequested();
        return true;
    }

    private async ValueTask<bool?> TrySourceBatchWriteAsync(KeyValuePair<string, T?>[] entries, DateTimeOffset? deadline, CancellationToken token)
    {
        using var admission = Admit(out var route);
        if (_inPlaceSource is not { } source || !ReferenceEquals(Client(route), _source))
        {
            return null;
        }

        // Let point operations handle repeated keys, which can include both sets and removes.
        var keys = entries.Select(pair => pair.Key).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
        if (keys.Length != entries.Length)
        {
            return null;
        }

        var (results, sent, complete, canceled) = await WriteSourceBatchAsync(source, entries, keys, deadline, route, token).ConfigureAwait(false);
        if (sent is not { } publishedRoute)
        {
            return null;
        }

        await AnnounceSourceBatchAsync(entries, results, deadline, publishedRoute).ConfigureAwait(false);
        if (canceled is not null)
        {
            ExceptionDispatchInfo.Capture(canceled).Throw();
        }

        return complete && results.All(result => result.Outcome == WriteOutcome.Committed);
    }

    private async ValueTask<(WriteResult[] Results, Route? Sent, bool Complete, OperationCanceledException? Canceled)> WriteSourceBatchAsync(
        IInPlaceSourceCache<T> source, KeyValuePair<string, T?>[] entries, string[] keys, DateTimeOffset? deadline, Route route, CancellationToken token)
    {
        var states = new Dictionary<string, KeyState>(keys.Length, StringComparer.Ordinal);
        var held = 0;
        await _fence.EnterWriteAsync(token).ConfigureAwait(false);
        try
        {
            for (; held < keys.Length; held++)
            {
                var key = keys[held];
                var state = _keys.Acquire(key);
                states.Add(key, state);
                await state.Lock.WaitAsync(token).ConfigureAwait(false);
            }

            token.ThrowIfCancellationRequested();
            route = _core.Revalidate(_cutover, route);
            if (!ReferenceEquals(Client(route), _source))
            {
                return ([], null, false, null);
            }

            if (deadline is { } at && at <= _core.Clock.GetUtcNow())
            {
                for (var i = 0; i < entries.Length; i++)
                {
                    entries[i] = KeyValuePair.Create<string, T?>(entries[i].Key, null);
                }

                deadline = null;
            }

            var (results, complete, canceled) = await SendSourceBatchAsync(source, entries, deadline, token).ConfigureAwait(false);
            SettleSourceBatch(entries, states, results, route);
            return (results, route, complete, canceled);
        }
        finally
        {
            for (var i = 0; i < held; i++)
            {
                states[keys[i]].Lock.Release();
            }

            foreach (var (key, state) in states)
            {
                _keys.Release(key, state);
            }

            _fence.ExitWrite();
        }
    }

    private void SettleSourceBatch(KeyValuePair<string, T?>[] entries, Dictionary<string, KeyState> states, WriteResult[] results, Route route)
    {
        var announcement = new Announcement();
        for (var i = 0; i < entries.Length; i++)
        {
            var key = entries[i].Key;
            var result = results[i];
            if (!IsSourceBatchOutcome(result.Outcome))
            {
                result = WriteOutcome.Unknown;
            }

            Settle(key, result, route, states[key], announcement);
        }
    }

    private async Task AnnounceSourceBatchAsync(KeyValuePair<string, T?>[] entries, WriteResult[] results, DateTimeOffset? deadline, Route route)
    {
        var slice = Math.Min(SourcePublishSlice, _core.Bridge?.MaxPending ?? SourcePublishSlice);
        var announcements = new List<Task>(Math.Min(entries.Length, slice));
        Exception? firstFailure = null;
        for (var i = 0; i < entries.Length; i++)
        {
            if (results[i].Outcome == WriteOutcome.NotSent)
            {
                continue;
            }

            var (key, value) = entries[i];
            DateTimeOffset? expiration = value is null ? null : deadline ?? DateTimeOffset.MaxValue;
            announcements.Add(AnnounceSourceMutationAsync(key, expiration, route));
            if (announcements.Count == slice)
            {
                var failure = await AwaitSourcePublishSliceAsync(announcements).ConfigureAwait(false);
                firstFailure ??= failure;
                announcements.Clear();
            }
        }

        var lastFailure = await AwaitSourcePublishSliceAsync(announcements).ConfigureAwait(false);
        if ((firstFailure ?? lastFailure) is { } error)
        {
            ExceptionDispatchInfo.Capture(error).Throw();
        }
    }

    private async Task AnnounceSourceMutationAsync(string key, DateTimeOffset? expiry, Route route) =>
        await Task.WhenAll(PublishBridgeAsync(BridgeMessageKind.Key, key).AsTask(), PublishMutationAsync(key, expiry, route).AsTask()).ConfigureAwait(false);

    private readonly record struct SourceBatchRead(PathRead<T> Read, FillGuard Guard = default, bool IsLocal = false);

    private readonly record struct SourceBatchHit(SourceSnapshot<T> Snapshot, FillMark Mark, DateTimeOffset Started);

    private sealed class SourceBatchLocalHits : IDisposable
    {
        private readonly LocalTier _tier;
        private readonly string _cache;
        private readonly CacheEpoch _epoch;
        private readonly long _startingEpoch;
        private readonly SourceBatchRead[] _reads;
        private readonly int[] _sameKey;
        private readonly Dictionary<string, int> _firstByKey = new(StringComparer.Ordinal);
        private readonly PriorityQueue<int, DateTimeOffset> _deadlines = new();
        private readonly HashSet<string> _requestedKeys;
        private readonly Lock _invalidationGate = new();
        private HashSet<string> _invalidated = new(StringComparer.Ordinal);
        private bool _tierCleared;

        public SourceBatchLocalHits(LocalTier tier, string cache, CacheEpoch epoch, string[] keys, SourceBatchRead[] reads)
        {
            _tier = tier;
            _cache = cache;
            _epoch = epoch;
            _startingEpoch = epoch.Value;
            _reads = reads;
            _sameKey = new int[reads.Length];
            _requestedKeys = new HashSet<string>(keys, StringComparer.Ordinal);
            _tier.Invalidated += MarkInvalidated;
        }

        public void Track(string key, int index, DateTimeOffset deadline)
        {
            _sameKey[index] = _firstByKey.GetValueOrDefault(key, -1);
            _firstByKey[key] = index;
            _deadlines.Enqueue(index, deadline);
        }

        public void CollectInvalidated(DateTimeOffset now, List<int> pending)
        {
            while (_deadlines.TryPeek(out var index, out var deadline) && deadline <= now)
            {
                _deadlines.Dequeue();
                AddPending(index, pending);
            }

            var (tierCleared, invalidated) = TakeInvalidations();
            if (tierCleared || _epoch.Value != _startingEpoch)
            {
                InvalidateAll(pending);
            }

            foreach (var key in invalidated)
            {
                if (_firstByKey.Remove(key, out var first))
                {
                    for (var position = first; position >= 0; position = _sameKey[position])
                    {
                        AddPending(position, pending);
                    }
                }
            }

            pending.Sort();
        }

        public void Dispose() => _tier.Invalidated -= MarkInvalidated;

        private void MarkInvalidated(LocalKey? key)
        {
            if (key is { } local && (local.Cache != _cache || !_requestedKeys.Contains(local.Key)))
            {
                return;
            }

            lock (_invalidationGate)
            {
                if (key is { } invalidated)
                {
                    _invalidated.Add(invalidated.Key);
                }
                else
                {
                    _tierCleared = true;
                }
            }
        }

        private (bool TierCleared, IEnumerable<string> Keys) TakeInvalidations()
        {
            lock (_invalidationGate)
            {
                var tierCleared = _tierCleared;
                _tierCleared = false;
                if (_invalidated.Count == 0)
                {
                    return (tierCleared, []);
                }

                var pending = _invalidated;
                _invalidated = new HashSet<string>(StringComparer.Ordinal);
                return (tierCleared, pending);
            }
        }

        private void InvalidateAll(List<int> pending)
        {
            while (_deadlines.TryDequeue(out var index, out _))
            {
                AddPending(index, pending);
            }

            _firstByKey.Clear();
        }

        private void AddPending(int index, List<int> pending)
        {
            if (_reads[index].IsLocal)
            {
                _reads[index] = default;
                pending.Add(index);
            }
        }
    }
}
