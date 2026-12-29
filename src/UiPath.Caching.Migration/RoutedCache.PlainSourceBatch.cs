namespace UiPath.Caching.Migration;

internal sealed partial class RoutedCache<T>
{
    // Null when the call does not go to the source: nothing was read or counted yet.
    private async ValueTask<KeyValuePair<CacheKey, T?>[]?> TryPlainSourceBatchAsync(ISourceCache<T> source, CacheKey[] cacheKeys, string[] keys, CancellationToken token)
    {
        KeyValuePair<CacheKey, T?>[] result;
        List<int> missed;
        using (Admit(out var route))
        {
            if (!UsesSourceBatch(route))
            {
                return null;
            }

            result = new KeyValuePair<CacheKey, T?>[keys.Length];
            missed = [];
            for (var i = 0; i < keys.Length; i++)
            {
                if (!TryLocal(new LocalKey(_registration.Name, keys[i]), route, out var hit))
                {
                    missed.Add(i);
                }

                result[i] = new KeyValuePair<CacheKey, T?>(cacheKeys[i], hit);
            }

            if (missed.Count == 0 || await TryReadMissedAsync(source, keys, missed, result, route, token).ConfigureAwait(false))
            {
                return result;
            }
        }

        // The batch gave no full reply. Each single read is admitted by itself, as without a batch.
        var reads = await Task.WhenAll(missed.Select(index => TryGetAsync(keys[index], token).AsTask())).ConfigureAwait(false);
        for (var i = 0; i < reads.Length; i++)
        {
            result[missed[i]] = new KeyValuePair<CacheKey, T?>(cacheKeys[missed[i]], reads[i]);
        }

        return result;
    }

    // False when the source gave no full reply; then nothing was kept or counted.
    private async ValueTask<bool> TryReadMissedAsync(ISourceCache<T> source, string[] keys, List<int> missed, KeyValuePair<CacheKey, T?>[] result, Route route, CancellationToken token)
    {
        var requested = new string[missed.Count];
        var marks = new FillMark[missed.Count];
        for (var i = 0; i < requested.Length; i++)
        {
            requested[i] = keys[missed[i]];
            marks[i] = ReadMark(new LocalKey(_registration.Name, requested[i]), route);
        }

        var started = _core.Clock.GetUtcNow();
        var reads = await ReadPlainSourceBatchAsync(source, requested, token).ConfigureAwait(false);
        if (reads is null)
        {
            return false;
        }

        List<Task>? retried = null;
        for (var i = 0; i < reads.Length; i++)
        {
            var hit = new SourceBatchHit(new SourceSnapshot<T>(reads[i]), marks[i], started);
            if (reads[i].Kind == ReadOutcome.Unreadable)
            {
                (retried ??= []).Add(RetryUnreadableAsync(hit, requested[i], missed[i], result, route, token));
            }
            else
            {
                result[missed[i]] = new KeyValuePair<CacheKey, T?>(result[missed[i]].Key, ObserveSourceBatchRead(hit, requested[i], route).Value);
            }
        }

        if (retried is not null)
        {
            await Task.WhenAll(retried).ConfigureAwait(false);
        }

        return true;
    }

    // Null without a full reply. A null reply is no failure but the answer of a source with no batch, so it is not asked again and the single reads see the caller's token.
    private async ValueTask<SourceRead<T>[]?> ReadPlainSourceBatchAsync(ISourceCache<T> source, string[] keys, CancellationToken token)
    {
        try
        {
            if (await source.ReadManyAsync(keys, token).ConfigureAwait(false) is not { } reads)
            {
                _batchSource = null;
                return null;
            }

            token.ThrowIfCancellationRequested();
            return reads.Length == keys.Length ? reads : null;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && (ex is not OperationCanceledException || !token.IsCancellationRequested))
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
    }

    // A single read of the source asks the library for a value the source cannot read, except in bypass.
    private async Task RetryUnreadableAsync(SourceBatchHit hit, string key, int index, KeyValuePair<CacheKey, T?>[] result, Route route, CancellationToken token)
    {
        CountFirstReadFailure(ReadOutcome.Unreadable, route);
        if (!route.Bypass && !route.NoFallback && MayFallBack(route))
        {
            PathRead<T> second;
            try
            {
                second = await ReadPathAsync(Client(route.Other), key, pointRead: true, token).ConfigureAwait(false);
            }
            catch (Exception ex) when (Faulted(ex, route, token))
            {
                second = PathRead<T>.Of(ReadOutcome.Unavailable);
            }

            var local = new LocalKey(_registration.Name, key);
            if (TryOtherHit(second, local, route, hit.Mark, hit.Started, out var value))
            {
                result[index] = new KeyValuePair<CacheKey, T?>(result[index].Key, value);
                return;
            }

            if (TryServeSourceStale(second.Stale, local, hit.Mark, pointRead: true, token, out var stale))
            {
                RouterTelemetry.CountStale(_registration.Name, _registration.Group, route);
                result[index] = new KeyValuePair<CacheKey, T?>(result[index].Key, stale);
                return;
            }
        }

        RouterTelemetry.CountMiss(_registration.Name, _registration.Group, route);
    }
}
