namespace UiPath.Caching.Migration;

// A batch point read of a client that answers many keys at once: a plain source with a batch, or the library while an instance move leaves the cache on one server.
internal sealed partial class RoutedCache<T>
{
    // Asked before a call is admitted, so a cache with no such client pays nothing for it.
    private bool MayReadPointBatch => _batchSource is not null || _library.ReadsMany;

    // Null also after a fault of the client's own, such as a key its map refuses: each single read then answers for its own key.
    private static async ValueTask<PathRead<T>[]?> ReadLibraryPointBatchAsync(IPathClient<T> library, string[] keys, CancellationToken token)
    {
        try
        {
            return await library.TryReadManyAsync(keys, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ClientFaults.Answers(ex, token))
        {
            return null;
        }
    }

    // Null when the call goes to a client with no batch: nothing was read or counted yet.
    private async ValueTask<KeyValuePair<CacheKey, T?>[]?> TryPointBatchAsync(CacheKey[] cacheKeys, string[] keys, CancellationToken token)
    {
        KeyValuePair<CacheKey, T?>[] result;
        List<int> missed;
        using (Admit(out var route))
        {
            var source = _batchSource is { } plain && UsesSourceBatch(route) ? plain : null;
            if (source is null && !UsesLibraryPointBatch(route))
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

    // False when the client gave no full reply; then nothing was kept or counted.
    private async ValueTask<bool> TryReadMissedAsync(ISourceCache<T>? source, string[] keys, List<int> missed, KeyValuePair<CacheKey, T?>[] result, Route route, CancellationToken token)
    {
        var requested = new string[missed.Count];
        var marks = new FillMark[missed.Count];
        for (var i = 0; i < requested.Length; i++)
        {
            requested[i] = keys[missed[i]];
            marks[i] = ReadMark(new LocalKey(_registration.Name, requested[i]), route);
        }

        var started = _core.Clock.GetUtcNow();
        var reads = source is null
            ? await ReadLibraryPointBatchAsync(Client(route), requested, token).ConfigureAwait(false)
            : await ReadPlainSourceBatchAsync(source, requested, token).ConfigureAwait(false);
        if (reads is null)
        {
            return false;
        }

        List<(int Index, Task<Loaded> Read)>? others = null;
        for (var i = 0; i < reads.Length; i++)
        {
            var local = new LocalKey(_registration.Name, requested[i]);
            if (TryAnswer(reads[i], local, route, marks[i], started, out var loaded))
            {
                result[missed[i]] = new KeyValuePair<CacheKey, T?>(result[missed[i]].Key, PointValue(loaded, local, marks[i], route, allowStale: true, token));
            }
            else
            {
                (others ??= []).Add((i, ReadOtherAsync(reads[i], local, route, marks[i], started, pointRead: true, token).AsTask()));
            }
        }

        if (others is null)
        {
            return true;
        }

        await Task.WhenAll(others.Select(other => other.Read)).ConfigureAwait(false);
        foreach (var (i, read) in others)
        {
            var loaded = await read.ConfigureAwait(false);
            result[missed[i]] = new KeyValuePair<CacheKey, T?>(result[missed[i]].Key, PointValue(loaded, new LocalKey(_registration.Name, requested[i]), marks[i], route, allowStale: true, token));
        }

        return true;
    }

    private bool UsesLibraryPointBatch(Route route) => route.Path == RoutePath.Library && !route.Hold && !route.Bypass && Client(route).ReadsMany;
}
