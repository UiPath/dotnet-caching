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
            var reply = results?.Length == entries.Length ? results : null;
            var complete = reply is not null && Array.TrueForAll(reply, result => SourceBatchProgress.IsSourceBatchOutcome(result.Outcome));
            return (progress.Seal(reply), complete, null);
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

    private static async ValueTask DrainFullFillSliceAsync(List<Task<SourceBatchRead>> pending, Task<SourceBatchRead> fill)
    {
        pending.Add(fill);
        if (pending.Count == KeyMoveClient<T>.SourceBatchWidth)
        {
            await Task.WhenAll(pending).ConfigureAwait(false);
            pending.Clear();
        }
    }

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

    private static FillGuard RebaseSourceRetryGuard(FillGuard original, FillGuard current) =>
        original.Epoch == current.Epoch && KeyState.OnlyLocalWritesBetween(original.Generation, current.Generation) ? current : original;

    private static bool CompleteEmptySourceWrite(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        return true;
    }

    private bool UsesSourceBatch(Route route) =>
        ReferenceEquals(Client(route), _source) || (!route.Hold && route.Path == RoutePath.Library &&
            _inPlaceSource is IKeyMoveSource<T> && _library is KeyMoveClient<T>);

    private bool UsesSourceBatchWrite(Route route) =>
        !_moveManaged && _library is not KeyMoveClient<T> && ReferenceEquals(Client(route), _source);

    private async ValueTask<KeyValuePair<CacheKey, T?>[]?> TrySourceBatchReadAsync(CacheKey[] cacheKeys, string[] keys, CancellationToken token)
    {
        using var admission = Admit(out var route);
        if (_inPlaceSource is not { } source || !UsesSourceBatch(route))
        {
            return null;
        }

        var reads = await ReadInPlaceBatchAsync(source, keys, route, token).ConfigureAwait(false);
        var cutoff = _core.Clock.GetUtcNow();
        return [.. cacheKeys.Select((key, index) => KeyValuePair.Create(key, FinalSourcePointBatchValue(reads[index], keys[index], route, cutoff, token)))];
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
        CollectInitialSourceBatchHits(keys, route, result, pending, localHits);

        if (pending.Count == 0 && localHits is not null)
        {
            CollectSourceBatchRereads(localHits, keys, result, pending, route);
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
            if (localHits is not null)
            {
                CollectSourceBatchRereads(localHits, keys, result, pending, route);
            }
        }

        for (var i = 0; i < keys.Length; i++)
        {
            if (remote[i] is { } hit)
            {
                result[i] = new SourceBatchRead(ObserveSourceBatchRead(hit, keys[i], route), Mark: hit.Mark);
            }
        }

        return result;
    }

    private void CollectInitialSourceBatchHits(string[] keys, Route route, SourceBatchRead[] result, List<int> pending, SourceBatchLocalHits? localHits)
    {
        for (var i = 0; i < keys.Length; i++)
        {
            if (localHits is not null && TryLocalValue(new LocalKey(_registration.Name, keys[i]), route, out var value, out var deadline))
            {
                result[i] = new SourceBatchRead(new PathRead<T>(ReadOutcome.Found, value, deadline), IsLocal: true);
                localHits.Track(i, deadline);
            }
            else
            {
                pending.Add(i);
            }
        }
    }

    private void CollectSourceBatchRereads(SourceBatchLocalHits localHits, string[] keys, SourceBatchRead[] result, List<int> pending, Route route)
    {
        localHits.CollectInvalidated(_core.Clock.GetUtcNow(), pending);
        var missed = 0;
        for (var i = 0; i < pending.Count; i++)
        {
            var index = pending[i];
            var key = keys[index];
            if (TryLocalValue(new LocalKey(_registration.Name, key), route, out var value, out var deadline))
            {
                result[index] = new SourceBatchRead(new PathRead<T>(ReadOutcome.Found, value, deadline), IsLocal: true);
                localHits.Track(index, deadline);
            }
            else
            {
                pending[missed++] = index;
            }
        }

        pending.RemoveRange(missed, pending.Count - missed);
    }

    private T? FinalSourcePointBatchValue(SourceBatchRead hit, string key, Route route, DateTimeOffset cutoff, CancellationToken token)
    {
        if (TryServeSourceStale(hit.Read.Stale, new LocalKey(_registration.Name, key), hit.Mark, pointRead: true, token, out var stale))
        {
            RouterTelemetry.CountStale(_registration.Name, _registration.Group, route);
            return stale;
        }

        return SourceHitExpired(hit.Read, cutoff) ? null : FinalSourceBatchValue(hit, route);
    }

    private T? FinalSourceBatchValue(SourceBatchRead hit, Route route)
    {
        if (hit.IsLocal && !hit.SharedLocalHit)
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
            marks[i] = ReadMark(new LocalKey(_registration.Name, key), route);
        }

        var started = _core.Clock.GetUtcNow();
        var move = Client(route) as KeyMoveClient<T>;
        var managed = move is null ? null : await ReadLibrarySourceBatchAsync(move, source, requested, confirm: false, token).ConfigureAwait(false);
        var snapshots = move is not null ? null : await ReadSourceBatchAsync(source, requested, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        var fetched = new SourceBatchHit[pending.Count];
        for (var i = 0; i < pending.Count; i++)
        {
            var snapshot = snapshots is null ? new SourceSnapshot<T>(SourceRead<T>.Unavailable) : snapshots[i];
            fetched[i] = new SourceBatchHit(snapshot, marks[i], started, managed?[i]);
        }

        return fetched;
    }

    private PathRead<T> ObserveSourceBatchRead(SourceBatchHit hit, string key, Route route)
    {
        var read = hit.ManagedRead ?? _source.Interpret(hit.Snapshot);
        if (read.Kind == ReadOutcome.Found)
        {
            Hit(read, new LocalKey(_registration.Name, key), hit.Mark, hit.Started, route.Path, route.Reason, route.Tier && !read.Uncached);
            return read;
        }

        if (read.Kind != ReadOutcome.Absent)
        {
            CountFirstReadFailure(read.Kind, route);
        }

        RouterTelemetry.CountMiss(_registration.Name, _registration.Group, route);
        return read;
    }

    private async ValueTask<KeyValuePair<TState, T?>[]?> TryGetOrAddSourceBatchAsync<TState>(KeyValuePair<string, TState>[] keyed, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        using var admission = Admit(out var route);
        if (_inPlaceSource is not { } source || !UsesSourceBatch(route))
        {
            return null;
        }

        var keys = keyed.Select(pair => pair.Key).ToArray();
        var states = new KeyState[keys.Length];
        var guards = new FillGuard[keys.Length];
        var epoch = _epoch.Value;
        var readIn = _library.QuietRun;
        for (var i = 0; i < keys.Length; i++)
        {
            var state = states[i] = _keys.Acquire(keys[i]);
            guards[i] = new FillGuard(state.Generation, epoch, readIn);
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

            return [.. keyed.Select((pair, index) => KeyValuePair.Create(pair.Value,
                FinalSourceFactoryBatchValue(reads[index], pair.Key, route, cutoff, token))),
            ];
        }
        finally
        {
            for (var i = 0; i < keys.Length; i++)
            {
                _keys.Release(keys[i], states[i]);
            }
        }
    }

    private async Task<PathRead<T>[]?> ReadLibrarySourceBatchAsync(KeyMoveClient<T> move, IInPlaceSourceCache<T> source, string[] keys, bool confirm, CancellationToken token)
    {
        // A single idle fetch preserves the adapter's batch contract. The moving path bounds primary work per slice.
        try
        {
            return await move.ReadLibrarySourceBatchAsync(source, _source.Interpret, keys, confirm, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && (ex is not OperationCanceledException || !token.IsCancellationRequested))
        {
            return null;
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
            var current = new FillGuard(states[index].Generation, _epoch.Value, hit.Guard.ReadIn);
            var guard = RebaseSourceRetryGuard(hit.Guard, current);
            reads[index] = new SourceBatchRead(PathRead<T>.Of(ReadOutcome.Absent), guard);
            if (hit.IsLocal || current != hit.Guard)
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
            var key = keys[index];
            var next = new SourceBatchRead(ObserveSourceBatchRead(fetched[i], key, route), Mark: fetched[i].Mark);
            reads[index] = next with { Guard = reads[index].Guard };
            var read = next.Read;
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

        KeyValuePair<TState, T?>[] made;
        try
        {
            made = await generator([.. missing.Select(index => keyed[index].Value)], token).ConfigureAwait(false);
        }
        catch (Exception ex) when (MayServeSourceStale && CanUseSourceFallback(ex, token))
        {
            if (await UseSourceBatchFallbackAsync(ex, keyed, missing, reads, states, token).ConfigureAwait(false))
            {
                return;
            }

            throw;
        }

        await ApplySourceBatchFillsAsync(keyed, missing, made, reads, states, expirations, route, expiry, token).ConfigureAwait(false);
    }

    private async ValueTask<bool> UseSourceBatchFallbackAsync<TState>(Exception error, KeyValuePair<string, TState>[] keyed, List<int> missing, SourceBatchRead[] reads, KeyState[] states, CancellationToken token)
        where TState : notnull
    {
        if (missing.Exists(index => reads[index].Read.Stale is null))
        {
            return false;
        }

        var failure = ExceptionDispatchInfo.Capture(error);
        foreach (var slice in missing.Chunk(SourcePublishSlice))
        {
            var keys = Array.ConvertAll(slice, index => new LocalKey(_registration.Name, keyed[index].Key));
            var confirmations = await ConfirmSourceBatchSliceAsync(slice, keys, reads, states, token).ConfigureAwait(false);
            for (var i = 0; i < slice.Length; i++)
            {
                if (confirmations[i] is not { } confirmed)
                {
                    return false;
                }

                var index = slice[i];
                reads[index] = reads[index] with { Read = confirmed, StaleFallback = failure };
            }
        }

        return true;
    }

    private async Task<PathRead<T>?[]> ConfirmSourceBatchSliceAsync(int[] slice, LocalKey[] keys, SourceBatchRead[] reads, KeyState[] states, CancellationToken token)
    {
        using var admission = Admit(out var route);
        if (_inPlaceSource is not { } source || !UsesSourceBatch(route))
        {
            return await Task.WhenAll(slice.Select((index, i) =>
                ReadConfirmedSourceFallbackAsync(keys[i], reads[index].Mark, states[index], reads[index].Guard, token).AsTask())).ConfigureAwait(false);
        }

        var confirmations = new PathRead<T>?[slice.Length];
        var requested = Array.ConvertAll(keys, key => key.Key);
        var move = Client(route) as KeyMoveClient<T>;
        var managed = move is null ? null : await ReadLibrarySourceBatchAsync(move, source, requested, confirm: true, token).ConfigureAwait(false);
        var snapshots = move is not null ? null : await ReadSourceBatchAsync(source, requested, token).ConfigureAwait(false);
        if ((managed is null && snapshots is null) || !UsesSourceBatch(_core.Revalidate(_cutover, route)))
        {
            return confirmations;
        }

        for (var i = 0; i < slice.Length; i++)
        {
            var index = slice[i];
            var observed = reads[index];
            var read = managed is not null ? managed[i] : _source.Interpret(snapshots![i]);
            confirmations[i] = ConfirmedSourceRead(read, keys[i], observed.Mark, states[index], observed.Guard, token);
        }

        return confirmations;
    }

    private T? FinalSourceFactoryBatchValue(SourceBatchRead hit, string key, Route route, DateTimeOffset cutoff, CancellationToken token)
    {
        if (hit.StaleFallback is { } failure)
        {
            if (hit.Read.Kind == ReadOutcome.Found && !SourceHitExpired(hit.Read, cutoff))
            {
                return hit.Read.Value;
            }

            if (TryServeSourceStale(hit.Read.Stale, new LocalKey(_registration.Name, key), hit.Mark, pointRead: false, token, out var stale))
            {
                RouterTelemetry.CountStale(_registration.Name, _registration.Group, route);
                return stale;
            }

            failure.Throw();
        }

        return SourceHitExpired(hit.Read, cutoff) ? null : FinalSourceBatchValue(hit, route);
    }

    private async Task ApplySourceBatchFillsAsync<TState>(KeyValuePair<string, TState>[] keyed, List<int> missing, KeyValuePair<TState, T?>[] made, SourceBatchRead[] reads, KeyState[] states, PriorityQueue<int, DateTimeOffset> expirations, Route route, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        var byState = new Dictionary<TState, T?>();
        foreach (var (state, value) in made)
        {
            byState[state] = value;
        }

        var fills = new Dictionary<string, Task<SourceBatchRead>>(StringComparer.Ordinal);
        var pending = _moveManaged || _library is KeyMoveClient<T> ? new List<Task<SourceBatchRead>>(KeyMoveClient<T>.SourceBatchWidth) : null;
        var selected = new Task<SourceBatchRead>?[missing.Count];
        for (var i = 0; i < missing.Count; i++)
        {
            var index = missing[i];
            var (key, state) = keyed[index];
            if (!fills.TryGetValue(key, out var fill) && byState.TryGetValue(state, out var value) && value is not null)
            {
                fill = FillSourceBatchKeyAsync(key, value, states[index], reads[index], route, expiry, token);
                fills.Add(key, fill);
                if (pending is not null)
                {
                    await DrainFullFillSliceAsync(pending, fill).ConfigureAwait(false);
                }
            }

            selected[i] = fill;
        }

        await Task.WhenAll(fills.Values).ConfigureAwait(false);
        for (var i = 0; i < selected.Length; i++)
        {
            if (selected[i] is { } fill)
            {
                var index = missing[i];
                var reading = await fill.ConfigureAwait(false);
                // Only one returned entry owns the metric for this shared guarded lookup.
                if (reading.IsLocal)
                {
                    reading = reading with { SharedLocalHit = !fills.Remove(keyed[index].Key) };
                }

                reads[index] = reading;
                TrackSourceExpiration(expirations, index, reading.Read);
            }
        }
    }

    private async Task<SourceBatchRead> FillSourceBatchKeyAsync(string key, T value, KeyState state, SourceBatchRead observation, Route route, CacheExpiry expiry, CancellationToken token)
    {
        var local = new LocalKey(_registration.Name, key);
        var mark = _core.Tier.Capture(local, _epoch);
        var fill = new FillBox<T> { ObservedStale = observation.Read.Stale, ReadIn = observation.Guard.ReadIn, Evidence = observation.Read.Evidence };
        var guard = observation.Guard;
        if (observation.Read.Kind == ReadOutcome.Unavailable && route.Path == RoutePath.Library)
        {
            // The library gave no answer for the key: the made value is returned and not stored.
            return new SourceBatchRead(new PathRead<T>(ReadOutcome.Found, value, null), guard);
        }

        await FillAsync(key, value, expiry, route, guard, fill, token).ConfigureAwait(false);
        if (fill.GuardRejected)
        {
            return await ReadGuardedSourceFillAsync(key, local, value, state, token, countLocalHit: false).ConfigureAwait(false);
        }

        var read = TryKeepFillWinner(local, mark, route.Tier, fill, token, out var winner)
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
        catch (Exception ex) when (Unserved(ex, current, token))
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

    private async ValueTask<bool?> TrySourceBatchWriteAsync(KeyValuePair<string, T?>[] entries, DateTimeOffset? deadline, CancellationToken token)
    {
        using var admission = Admit(out var route);
        if (_inPlaceSource is not { } source || !UsesSourceBatchWrite(route))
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
            if (!UsesSourceBatchWrite(route))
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

            var marks = MarksOf(entries.Length, i => entries[i].Key);
            var (results, complete, canceled) = await SendSourceBatchAsync(source, entries, deadline, token).ConfigureAwait(false);
            SettleSourceBatch(entries, states, results, marks, route);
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

    private void SettleSourceBatch(KeyValuePair<string, T?>[] entries, Dictionary<string, KeyState> states, WriteResult[] results, long[]? marks, Route route)
    {
        var announcement = new Announcement();
        for (var i = 0; i < entries.Length; i++)
        {
            var key = entries[i].Key;
            var result = results[i];
            if (!SourceBatchProgress.IsSourceBatchOutcome(result.Outcome))
            {
                result = WriteOutcome.Unknown;
            }

            announcement.Effect = entries[i].Value is null ? KeyEffect.Removes : DateTimeOffset.MaxValue;
            announcement.Mark = marks?[i] ?? 0;
            Settle(key, result, route, states[key], announcement);
        }
    }

    private async Task AnnounceSourceBatchAsync(KeyValuePair<string, T?>[] entries, WriteResult[] results, DateTimeOffset? deadline, Route route)
    {
        var slice = Math.Min(SourcePublishSlice, _core.Bridge?.MaxPending ?? SourcePublishSlice);
        var announcements = new List<Task>(Math.Min(entries.Length, slice));
        var started = _core.Clock.GetTimestamp();
        Exception? firstFailure = null;
        for (var i = 0; i < entries.Length; i++)
        {
            if (results[i].Outcome == WriteOutcome.NotSent)
            {
                continue;
            }

            var (key, value) = entries[i];
            DateTimeOffset? expiration = value is null ? null : deadline ?? DateTimeOffset.MaxValue;
            announcements.Add(AnnounceSourceMutationAsync(key, expiration, route, started));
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

    private async Task AnnounceSourceMutationAsync(string key, DateTimeOffset? expiry, Route route, long batchStarted) =>
        await Task.WhenAll(PublishBridgeAsync(BridgeMessageKind.Key, key, batchStarted).AsTask(), PublishMutationAsync(key, expiry, route, expiry is null ? EventCause.None : EventCause.Write).AsTask()).ConfigureAwait(false);

    private readonly record struct SourceBatchRead(PathRead<T> Read, FillGuard Guard = default, bool IsLocal = false, FillMark Mark = default, bool SharedLocalHit = false, ExceptionDispatchInfo? StaleFallback = null);

    private readonly record struct SourceBatchHit(SourceSnapshot<T> Snapshot, FillMark Mark, DateTimeOffset Started, PathRead<T>? ManagedRead = null);

    private sealed class SourceBatchLocalHits : IDisposable
    {
        private readonly LocalTier _tier;
        private readonly string _cache;
        private readonly CacheEpoch _epoch;
        private readonly SourceBatchRead[] _reads;
        private readonly Dictionary<string, List<int>> _indices = [with(StringComparer.Ordinal)];
        private readonly PriorityQueue<int, DateTimeOffset> _deadlines = new();
        private readonly Lock _invalidationGate = new();
        private long _observedEpoch;
        private HashSet<string> _invalidated = [with(StringComparer.Ordinal)];
        private bool _tierCleared;

        public SourceBatchLocalHits(LocalTier tier, string cache, CacheEpoch epoch, string[] keys, SourceBatchRead[] reads)
        {
            _tier = tier;
            _cache = cache;
            _epoch = epoch;
            _observedEpoch = epoch.Value;
            _reads = reads;
            for (var i = 0; i < keys.Length; i++)
            {
                if (!_indices.TryGetValue(keys[i], out var positions))
                {
                    positions = [];
                    _indices.Add(keys[i], positions);
                }

                positions.Add(i);
            }

            _tier.Subscribe(cache, MarkInvalidated);
        }

        public void Track(int index, DateTimeOffset deadline) => _deadlines.Enqueue(index, deadline);

        public void CollectInvalidated(DateTimeOffset now, List<int> pending)
        {
            while (_deadlines.TryPeek(out var index, out var deadline) && deadline <= now)
            {
                _deadlines.Dequeue();
                if (_reads[index].Read.Expiration == deadline)
                {
                    AddPending(index, pending);
                }
            }

            var (tierCleared, invalidated) = TakeInvalidations();
            var epoch = _epoch.Value;
            if (tierCleared || epoch != _observedEpoch)
            {
                _observedEpoch = epoch;
                InvalidateAll(pending);
            }

            foreach (var key in invalidated)
            {
                foreach (var position in _indices[key])
                {
                    AddPending(position, pending);
                }
            }

            pending.Sort();
        }

        public void Dispose() => _tier.Unsubscribe(_cache, MarkInvalidated);

        private void MarkInvalidated(string? key)
        {
            if (key is not null && !_indices.ContainsKey(key))
            {
                return;
            }

            lock (_invalidationGate)
            {
                if (key is { } invalidated)
                {
                    _invalidated.Add(invalidated);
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
                _invalidated = [with(StringComparer.Ordinal)];
                return (tierCleared, pending);
            }
        }

        private void InvalidateAll(List<int> pending)
        {
            while (_deadlines.TryDequeue(out var index, out _))
            {
                AddPending(index, pending);
            }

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
