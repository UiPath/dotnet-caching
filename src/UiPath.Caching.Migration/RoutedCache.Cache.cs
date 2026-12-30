using System.Buffers;
using System.Runtime.ExceptionServices;

namespace UiPath.Caching.Migration;

// The ICache<T> surface of a routed cache: every abstract member but ClearAsync (RoutedCacheOfT.cs) is implemented here, explicitly, and has one rule in the test table CacheMemberRules (Migration tests, Support/SurfaceRules).
// A sealed member of the interface (the span-key forms, the many-key forms) forwards to these, so it needs no rule of its own.
internal sealed partial class RoutedCache<T>
{
    string ICache<T>.Name => _registration.Name;

    ValueTask<T?> ICache<T>.GetAsync(CacheKey cacheKey, CancellationToken token) => TryGetAsync(KeyOf(cacheKey), token);

    ValueTask<KeyValuePair<CacheKey, T?>[]> ICache<T>.GetAsync(CacheKey[] cacheKeys, CancellationToken token) => GetManyAsync(cacheKeys, token);

    ValueTask<bool> ICache<T>.ContainsAsync(CacheKey cacheKey, CancellationToken token) => ContainsAsync(KeyOf(cacheKey), token);

    ValueTask<TimeSpan?> ICache<T>.TimeToLiveAsync(CacheKey cacheKey, CancellationToken token) => TimeToLiveAsync(KeyOf(cacheKey), token);

    ValueTask<DateTimeOffset?> ICache<T>.ExpireTimeAsync(CacheKey cacheKey, CancellationToken token) => ExpireTimeAsync(KeyOf(cacheKey), token);

    ValueTask<FillResult<T>> ICache<T>.TryFillAsync(CacheKey cacheKey, T? value, TimeSpan expiration, CancellationToken token) => FillSurfaceAsync(KeyOf(cacheKey), value, Rel(expiration), token);

    ValueTask<FillResult<T>> ICache<T>.TryFillAsync(CacheKey cacheKey, T? value, DateTimeOffset expiration, CancellationToken token) => FillSurfaceAsync(KeyOf(cacheKey), value, Abs(expiration), token);

    ValueTask<ChangeResult<T>> ICache<T>.SetIfChangedAsync(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, TimeSpan expiration, CancellationToken token) => ChangeAsync(KeyOf(cacheKey), value, comparer, Rel(expiration), token);

    ValueTask<ChangeResult<T>> ICache<T>.SetIfChangedAsync(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset expiration, CancellationToken token) => ChangeAsync(KeyOf(cacheKey), value, comparer, Abs(expiration), token);

    ValueTask<bool> ICache<T>.RemoveAsync(CacheKey cacheKey, CancellationToken token) => RemovedAsync(KeyOf(cacheKey), token);

    ValueTask<bool> ICache<T>.RemoveAsync(CacheKey[] cacheKeys, CancellationToken token) => RemovedManyAsync(cacheKeys, token);

    ValueTask<bool> ICache<T>.SetAsync(CacheKey cacheKey, T? value, CancellationToken token) => StoredAsync(KeyOf(cacheKey), value, default, token);

    ValueTask<bool> ICache<T>.SetAsync(CacheKey cacheKey, T? value, TimeSpan expiration, CancellationToken token) => StoredAsync(KeyOf(cacheKey), value, Rel(expiration), token);

    ValueTask<bool> ICache<T>.SetAsync(CacheKey cacheKey, T? value, DateTimeOffset expiration, CancellationToken token) => StoredAsync(KeyOf(cacheKey), value, Abs(expiration), token);

    ValueTask<bool> ICache<T>.SetAsync(KeyValuePair<CacheKey, T?>[] keyValues, CancellationToken token) => StoreBatchAsync(keyValues, default, token);

    ValueTask<bool> ICache<T>.SetAsync(KeyValuePair<CacheKey, T?>[] keyValues, TimeSpan expiration, CancellationToken token) => StoreBatchAsync(keyValues, Rel(expiration), token);

    ValueTask<bool> ICache<T>.SetAsync(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, CancellationToken token) => StoreBatchAsync(keyValues, Abs(expiration), token);

    ValueTask<bool> ICache<T>.TryAddAsync(CacheKey cacheKey, T? value, CancellationToken token) => TryAddSurfaceAsync(KeyOf(cacheKey), value, default, token);

    ValueTask<bool> ICache<T>.TryAddAsync(CacheKey cacheKey, T? value, TimeSpan expiration, CancellationToken token) => TryAddSurfaceAsync(KeyOf(cacheKey), value, Rel(expiration), token);

    ValueTask<bool> ICache<T>.TryAddAsync(CacheKey cacheKey, T? value, DateTimeOffset expiration, CancellationToken token) => TryAddSurfaceAsync(KeyOf(cacheKey), value, Abs(expiration), token);

    ValueTask<bool> ICache<T>.RefreshAsync(CacheKey cacheKey, CancellationToken token) => RefreshSurfaceAsync(KeyOf(cacheKey), default, token);

    ValueTask<bool> ICache<T>.RefreshAsync(CacheKey cacheKey, TimeSpan expiration, CancellationToken token) => RefreshSurfaceAsync(KeyOf(cacheKey), Rel(expiration), token);

    ValueTask<bool> ICache<T>.RefreshAsync(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token) => RefreshSurfaceAsync(KeyOf(cacheKey), Abs(expiration), token);

    ValueTask<T?> ICache<T>.GetOrAddAsync(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, CancellationToken token) => GetOrAddCoreAsync(KeyOf(cacheKey), generator, InvokeFactory, null, default, token);

    ValueTask<T?> ICache<T>.GetOrAddAsync(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, TimeSpan expiration, CancellationToken token) => GetOrAddCoreAsync(KeyOf(cacheKey), generator, InvokeFactory, null, Rel(expiration), token);

    ValueTask<T?> ICache<T>.GetOrAddAsync(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CancellationToken token) => GetOrAddCoreAsync(KeyOf(cacheKey), generator, InvokeFactory, null, Abs(expiration), token);

    ValueTask<T?> ICache<T>.GetOrAddAsync<TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, CancellationToken token) => GetOrAddCoreAsync(KeyOf(cacheKey), state, generator, null, default, token);

    ValueTask<T?> ICache<T>.GetOrAddAsync<TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan expiration, CancellationToken token) => GetOrAddCoreAsync(KeyOf(cacheKey), state, generator, null, Rel(expiration), token);

    ValueTask<T?> ICache<T>.GetOrAddAsync<TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CancellationToken token) => GetOrAddCoreAsync(KeyOf(cacheKey), state, generator, null, Abs(expiration), token);

    ValueTask<T?> ICache<T>.GetOrAddWithExpirationAsync(CacheKey cacheKey, Func<CancellationToken, Task<GeneratedValue<T>>> generator, CancellationToken token) => GetOrAddCoreAsync(KeyOf(cacheKey), generator, null, InvokeExpiringFactory, default, token);

    ValueTask<T?> ICache<T>.GetOrAddWithExpirationAsync<TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator, CancellationToken token) => GetOrAddCoreAsync(KeyOf(cacheKey), state, null, generator, default, token);

    ValueTask<KeyValuePair<TState, T?>[]> ICache<T>.GetOrAddAsync<TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CancellationToken token) => GetOrAddManyAsync(entries, generator, default, token);

    ValueTask<KeyValuePair<TState, T?>[]> ICache<T>.GetOrAddAsync<TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, TimeSpan expiration, CancellationToken token) => GetOrAddManyAsync(entries, generator, Rel(expiration), token);

    ValueTask<KeyValuePair<TState, T?>[]> ICache<T>.GetOrAddAsync<TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, DateTimeOffset expiration, CancellationToken token) => GetOrAddManyAsync(entries, generator, Abs(expiration), token);

    ValueTask<KeyValuePair<TState, T?>[]> ICache<T>.GetOrAddAsync<TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CancellationToken token) => GetOrAddManyAsync(entries, (states, t) => generator(argument, states, t), default, token);

    ValueTask<KeyValuePair<TState, T?>[]> ICache<T>.GetOrAddAsync<TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, TimeSpan expiration, CancellationToken token) => GetOrAddManyAsync(entries, (states, t) => generator(argument, states, t), Rel(expiration), token);

    ValueTask<KeyValuePair<TState, T?>[]> ICache<T>.GetOrAddAsync<TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, DateTimeOffset expiration, CancellationToken token) => GetOrAddManyAsync(entries, (states, t) => generator(argument, states, t), Abs(expiration), token);

    private static Task<T?> InvokeFactory(Func<CancellationToken, Task<T?>> factory, CancellationToken token) => factory(token);

    private static Task<GeneratedValue<T>> InvokeExpiringFactory(Func<CancellationToken, Task<GeneratedValue<T>>> generator, CancellationToken token) => generator(token);

    private static KeyValuePair<string, TState>[] KeysAndStates<TState>(KeyValuePair<CacheKey, TState>[] entries)
    {
        var keyed = new KeyValuePair<string, TState>[entries.Length];
        for (var i = 0; i < keyed.Length; i++)
        {
            keyed[i] = new KeyValuePair<string, TState>(KeyOf(entries[i].Key), entries[i].Value);
        }
        return keyed;
    }

    private static string KeyOf(CacheKey cacheKey) => cacheKey.IsNull ? throw new ArgumentException("A cache key is required.", nameof(cacheKey)) : cacheKey.Name;

    private static bool AllTrue(bool[] results) => results.All(r => r);

    private static async ValueTask<(bool Stored, Exception? Failure)> SendPlainBatchAsync(ILibraryBatch<T> batch, Func<ILibraryBatch<T>, ValueTask<bool>> call)
    {
        try
        {
            return (await call(batch).ConfigureAwait(false), null);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // The commands may have landed before the failure surfaced.
            return (false, ex);
        }
    }

    // One command when the client has a batch; otherwise every key's delete is sent before any answer is awaited, so the keys pipeline on the connection. A key that threw or did not answer did not commit; the caller's cancellation is thrown after every key ended.
    private static async Task RemoveVersionKeysAsync(IPathClient<T> client, string[] keys, bool[] committed, StandardDeleteSet? standards, CancellationToken token)
    {
        if (client.PlainBatch is { } batch)
        {
            try
            {
                Array.Fill(committed, await batch.RemoveAsync(keys, token).ConfigureAwait(false));
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // The batch may have landed in part; the retry worker sends every key again.
                _ = ex;
            }

            return;
        }

        var removes = new Task<bool>[keys.Length];
        for (var i = 0; i < keys.Length; i++)
        {
            removes[i] = RemoveVersionKeyAsync(client, keys[i], standards, token);
        }

        await ((Task)Task.WhenAll(removes)).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        for (var i = 0; i < keys.Length; i++)
        {
            committed[i] = removes[i].IsCompletedSuccessfully && removes[i].Result;
        }

        token.ThrowIfCancellationRequested();
    }

    private static async Task<bool> RemoveVersionKeyAsync(IPathClient<T> client, string key, StandardDeleteSet? standards, CancellationToken token)
    {
        try
        {
            return (await DeleteOnAsync(client, key, standards, token).ConfigureAwait(false)).Outcome == WriteOutcome.Committed;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            _ = ex;
            return false;
        }
    }

    private static ValueTask<WriteResult> DeleteOnAsync(IPathClient<T> client, string key, StandardDeleteSet? standards, CancellationToken token) =>
        client is KeyMoveClient<T> managed && standards is not null ? managed.RemoveAsync(key, standards, token) : client.RemoveAsync(key, token);

    private static CacheExpiry Rel(TimeSpan expiration) => CacheExpiry.After(CacheExpiration.ThrowIfNotPositive(expiration));

    private CacheExpiry Abs(DateTimeOffset expiration) => CacheExpiry.At(CacheExpiration.ThrowIfNotFuture(expiration, _core.Clock.GetUtcNow()));

    // No expiry given: the registration's default, as a single write applies it.
    private CacheExpiry Resolve(CacheExpiry expiry) => expiry.Relative is null && expiry.Deadline is null && _registration.DefaultExpiry is { } life ? CacheExpiry.After(life) : expiry;

    private async ValueTask<KeyValuePair<CacheKey, T?>[]> GetManyAsync(CacheKey[] cacheKeys, CancellationToken token)
    {
        var keys = new string[cacheKeys.Length];
        for (var i = 0; i < keys.Length; i++)
        {
            keys[i] = KeyOf(cacheKeys[i]);
        }

        if (_inPlaceSource is not null && await TrySourceBatchReadAsync(cacheKeys, keys, token).ConfigureAwait(false) is { } sourceBatch)
        {
            return sourceBatch;
        }

        if (MayReadPointBatch && await TryPointBatchAsync(cacheKeys, keys, token).ConfigureAwait(false) is { } pointBatch)
        {
            return pointBatch;
        }

        if (await TryPlainBatchAsync(keys, static (batch, names, ct) => batch.GetAsync(names, ct), token).ConfigureAwait(false) is { } plain)
        {
            var found = new KeyValuePair<CacheKey, T?>[cacheKeys.Length];
            for (var i = 0; i < found.Length; i++)
            {
                found[i] = new KeyValuePair<CacheKey, T?>(cacheKeys[i], plain[i].Value);
            }

            return found;
        }

        var reads = await Task.WhenAll(keys.Select(k => TryGetAsync(k, token).AsTask())).ConfigureAwait(false);
        return [.. cacheKeys.Select((k, i) => new KeyValuePair<CacheKey, T?>(k, reads[i]))];
    }

    private async ValueTask<bool> ContainsAsync(string key, CancellationToken token)
    {
        if (CacheNullValues)
        {
            // A stored null is a presence the read cannot show, so the library says whether the key is there.
            using var admission = Admit(out var route);
            try
            {
                if (!route.Hold && route.Path == RoutePath.Library && await Client(route).ContainsAsync(key, token).ConfigureAwait(false) is { } present)
                {
                    return present;
                }
            }
            catch (Exception ex) when (Unserved(ex, route, token))
            {
                return false;
            }
        }

        return await TryGetCoreAsync(key, allowStale: false, token).ConfigureAwait(false) is not null;
    }

    // A null removes unless the library stores it and the keys do not move; a failed or unknown write is false, as the library's.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> StoredAsync(string key, T? value, CacheExpiry expiry, CancellationToken token)
    {
        if (value is null && CacheNullValues)
        {
            var deadline = Deadline(expiry);
            var stored = await TryPlainBatchWriteAsync([key], [], deadline, batch => batch.SetAsync([new KeyValuePair<string, T?>(key, null)], deadline, token), token).ConfigureAwait(false);
            if (stored is { } done)
            {
                return done;
            }
        }

        try
        {
            return (value is null ? await RemoveAsync(key, token).ConfigureAwait(false) : await SetAsync(key, value, expiry, token).ConfigureAwait(false)) == WriteOutcome.Committed;
        }
        catch (CacheUnavailableException)
        {
            return false;
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> RemovedAsync(string key, CancellationToken token)
    {
        try
        {
            return await RemoveAsync(key, token).ConfigureAwait(false) == WriteOutcome.Committed;
        }
        catch (CacheUnavailableException)
        {
            return false;
        }
    }

    private async ValueTask<bool> TryAddSurfaceAsync(string key, T? value, CacheExpiry expiry, CancellationToken token)
    {
        if (value is null && (!CacheNullValues || _library.Moving))
        {
            return false;
        }

        try
        {
            return await TryAddAsync(key, value, expiry, token).ConfigureAwait(false);
        }
        catch (CacheUnavailableException)
        {
            return false;
        }
    }

    private async ValueTask<bool> RefreshSurfaceAsync(string key, CacheExpiry expiry, CancellationToken token)
    {
        try
        {
            return await RefreshAsync(key, expiry, token).ConfigureAwait(false);
        }
        catch (CacheUnavailableException)
        {
            return false;
        }
    }

    private async ValueTask<TimeSpan?> TimeToLiveAsync(string key, CancellationToken token)
    {
        using var admission = Admit(out var route);
        try
        {
            var left = await Client(route).TimeToLiveAsync(key, token).ConfigureAwait(false);
            return left is { } span && span < TimeSpan.Zero ? TimeSpan.Zero : left;
        }
        catch (Exception ex) when (Unserved(ex, route, token))
        {
            return null;
        }
    }

    private async ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken token)
    {
        using var admission = Admit(out var route);
        try
        {
            return await Client(route).ExpireTimeAsync(key, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (Unserved(ex, route, token))
        {
            return null;
        }
    }

    // The library's fill: written only when absent, nothing announced, the winner's value and expiration returned when it lost.
    private async ValueTask<FillResult<T>> FillSurfaceAsync(string key, T? value, CacheExpiry expiry, CancellationToken token)
    {
        if (value is null && (!CacheNullValues || _library.Moving))
        {
            return default;
        }

        using var admission = Admit(out var route);
        try
        {
            return await Client(route).TryFillAsync(key, value, Deadline(expiry), token).ConfigureAwait(false);
        }
        catch (Exception ex) when (Unserved(ex, route, token))
        {
            return default;
        }
    }

    // The swap is the library's own atomic one. A key move state sends nothing and a held group cannot answer: both report a failed swap. The source refuses it.
    private async ValueTask<ChangeResult<T>> ChangeAsync(string key, T? value, IEqualityComparer<T> comparer, CacheExpiry expiry, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(comparer);
        using var admission = Admit(out var route);
        var deadline = Deadline(expiry);
        ChangeResult<T> result = default;
        try
        {
            _ = await MutateAsync(
                key,
                route with { NoFallback = true },
                async (client, ct) =>
                {
                    var swap = await client.SetIfChangedAsync(key, value, comparer, deadline, ct).ConfigureAwait(false);
                    result = swap.Change;
                    return swap.Write;
                },
                deadline ?? DateTimeOffset.MaxValue,
                null,
                fill: null,
                token).ConfigureAwait(false);
        }
        catch (CacheUnavailableException)
        {
            return default;
        }

        return result;
    }

    private async ValueTask<bool> StoreBatchAsync(KeyValuePair<CacheKey, T?>[] keyValues, CacheExpiry expiry, CancellationToken token)
    {
        if (_inPlaceSource is not null && keyValues.Length == 0)
        {
            return CompleteEmptySourceWrite(token);
        }

        var deadline = Deadline(expiry);
        if (_inPlaceSource is not null &&
            await TrySourceBatchWriteAsync([.. keyValues.Select(pair => KeyValuePair.Create(KeyOf(pair.Key), pair.Value))], deadline, token).ConfigureAwait(false) is { } sourceBatch)
        {
            return sourceBatch;
        }

        var (sets, removes) = PartitionBatch(keyValues);

        // The plain batch reaches the own version only: with other live versions, the deletes of the batch reach each of them by one batch of its own, and the sets stay on the own version.
        if (removes.Count > 0 && _versions?.Others is { Length: > 0 })
        {
            var stored = sets.Count == 0 || await StoredSetsAsync(sets, deadline, expiry, token).ConfigureAwait(false);
            return await RemovedEverywhereAsync([.. removes], token).ConfigureAwait(false) && stored;
        }

        var written = await TryPlainBatchWriteAsync(
            [.. sets.Select(s => s.Key)],
            [.. removes],
            deadline,
            async batch => (sets.Count == 0 || await batch.SetAsync(sets, deadline, token).ConfigureAwait(false)) && (removes.Count == 0 || await batch.RemoveAsync(removes, token).ConfigureAwait(false)),
            token).ConfigureAwait(false);
        if (written is { } done)
        {
            return done;
        }

        // A deadline that passed while the batch waited for its keys makes every key a delete.
        if (deadline is { } at && at <= _core.Clock.GetUtcNow() && _versions?.Others is { Length: > 0 })
        {
            return await RemovedEverywhereAsync([.. keyValues.Select(kv => KeyOf(kv.Key))], token).ConfigureAwait(false);
        }

        return AllTrue(await Task.WhenAll(keyValues.Select(kv => StoredAsync(KeyOf(kv.Key), kv.Value, expiry, token).AsTask())).ConfigureAwait(false));
    }

    private (List<KeyValuePair<string, T?>> Sets, List<string> Removes) PartitionBatch(KeyValuePair<CacheKey, T?>[] keyValues)
    {
        var sets = new List<KeyValuePair<string, T?>>(keyValues.Length);
        var removes = new List<string>();
        foreach (var (cacheKey, value) in keyValues)
        {
            var key = KeyOf(cacheKey);
            if (value is null && !CacheNullValues)
            {
                removes.Add(key);
            }
            else
            {
                sets.Add(new KeyValuePair<string, T?>(key, value));
            }
        }

        return (sets, removes);
    }

    private async ValueTask<bool> StoredSetsAsync(List<KeyValuePair<string, T?>> sets, DateTimeOffset? deadline, CacheExpiry expiry, CancellationToken token)
    {
        string[] keys = [.. sets.Select(s => s.Key)];
        if (await TryPlainBatchWriteAsync(keys, [], deadline, batch => batch.SetAsync(sets, deadline, token), token).ConfigureAwait(false) is { } done)
        {
            return done;
        }

        // A deadline that passed while the batch waited for its keys makes every key a delete.
        if (deadline is { } at && at <= _core.Clock.GetUtcNow())
        {
            return await RemovedEverywhereAsync(keys, token).ConfigureAwait(false);
        }

        return AllTrue(await Task.WhenAll(sets.Select(s => StoredAsync(s.Key, s.Value, expiry, token).AsTask())).ConfigureAwait(false));
    }

    private async ValueTask<bool> RemovedManyAsync(CacheKey[] cacheKeys, CancellationToken token)
    {
        if (_inPlaceSource is not null && cacheKeys.Length == 0)
        {
            return CompleteEmptySourceWrite(token);
        }

        var keys = new string[cacheKeys.Length];
        for (var i = 0; i < keys.Length; i++)
        {
            keys[i] = KeyOf(cacheKeys[i]);
        }

        if (_inPlaceSource is not null &&
            await TrySourceBatchWriteAsync([.. keys.Select(key => KeyValuePair.Create<string, T?>(key, null))], null, token).ConfigureAwait(false) is { } sourceBatch)
        {
            return sourceBatch;
        }

        if (_versions?.Others is { Length: > 0 })
        {
            return await RemovedEverywhereAsync(keys, token).ConfigureAwait(false);
        }

        var written = await TryPlainBatchWriteAsync([], keys, null, batch => batch.RemoveAsync(keys, token), token).ConfigureAwait(false);
        return written ?? AllTrue(await Task.WhenAll(keys.Select(k => RemovedAsync(k, token).AsTask())).ConfigureAwait(false));
    }

    // A batch delete with other live versions: the own version first, by the plain batch or key by key on its own client, then every other version over the keys the own delete sent, each by one batch command or one pipeline of its keys.
    private async ValueTask<bool> RemovedEverywhereAsync(string[] keys, CancellationToken token)
    {
        var standards = CreateStandardDeleteSet();
        var sent = keys;
        var committed = await TryPlainBatchWriteAsync([], keys, null, batch => batch.RemoveAsync(keys, token), token).ConfigureAwait(false);
        if (committed is null)
        {
            var outcomes = await Task.WhenAll(keys.Select(k => OwnRemoveAsync(k, standards, token))).ConfigureAwait(false);
            committed = outcomes.All(o => o == WriteOutcome.Committed);
            sent = [.. keys.Where((_, i) => outcomes[i] != WriteOutcome.NotSent)];
        }

        using var admission = Admit(out var admitted);
        var route = _core.Revalidate(_cutover, admitted);
        if (sent.Length == 0 || route.Bypass)
        {
            return committed.Value;
        }

        var sourceOnly = LibraryStampPending;
        var versions = await Task.WhenAll(_versions!.Others.Select(v => RemoveFromVersionAsync(v, sent, route, standards, sourceOnly, token))).ConfigureAwait(false);
        return committed.Value && AllTrue(versions);
    }

    private StandardDeleteSet? CreateStandardDeleteSet() =>
        _versions?.SharesStandardKeys == true && _library is KeyMoveClient<T>
            ? new StandardDeleteSet()
            : null;

    private async Task<WriteOutcome> OwnRemoveAsync(string key, StandardDeleteSet? standards, CancellationToken token)
    {
        try
        {
            using var admission = Admit(out var route);
            return await MutateAsync(key, route, (client, ct) => DeleteOnAsync(client, key, standards, ct), KeyEffect.Removes, null, fill: null, token).ConfigureAwait(false);
        }
        catch (CacheUnavailableException)
        {
            return WriteOutcome.NotSent;
        }
    }

    // One version's share of a batch delete: one batch command when its client has one, its keys pipelined otherwise. A key that did not commit, the caller's cancellation included, stays pending and goes to the version's retry worker before the call ends.
    private async Task<bool> RemoveFromVersionAsync(string version, string[] keys, Route route, StandardDeleteSet? standards, bool sourceOnly, CancellationToken token)
    {
        var committed = new bool[keys.Length];
        OperationCanceledException? cancelled = null;
        try
        {
            if (sourceOnly)
            {
                await Task.WhenAll(keys.Select((key, index) => RemoveSourceVersionKeyAsync(version, key, committed, index, token))).ConfigureAwait(false);
            }
            else if (_versionClients is { } clients)
            {
                await RemoveVersionKeysAsync(clients.For(version), keys, committed, standards, token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException ex) when (token.IsCancellationRequested)
        {
            cancelled = ex;
        }

        var all = true;
        for (var i = 0; i < keys.Length; i++)
        {
            if (!committed[i])
            {
                all = false;
                VersionDeleteFailed(version, keys[i], route);
                _pending.Begin(keys[i], _registration.PendingWindow, cause: EventCause.None);
                RouterTelemetry.CountPending(_registration.Name, _registration.Group, route);
            }
        }

        await Task.WhenAll(keys.Select(key => PublishVersionRemovalAsync(version, key, route))).ConfigureAwait(false);
        if (cancelled is not null)
        {
            ExceptionDispatchInfo.Capture(cancelled).Throw();
        }

        return all;
    }

    private async Task RemoveSourceVersionKeyAsync(string version, string key, bool[] committed, int index, CancellationToken token)
    {
        try
        {
            committed[index] = (await _core.DeleteSourceVersionAsync(_cutover, _versionedKeys, version, key, null, token).ConfigureAwait(false)).Outcome == WriteOutcome.Committed;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && (ex is not OperationCanceledException || !token.IsCancellationRequested))
        {
            // The caller records the per-key failure and queues it for retry.
        }
    }

    // One generator call for the keys that missed.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<KeyValuePair<TState, T?>[]> GetOrAddManyAsync<TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        ArgumentNullException.ThrowIfNull(generator);
        var keyed = KeysAndStates(entries);
        if (_inPlaceSource is not null &&
            await TryGetOrAddSourceBatchAsync(keyed, generator, expiry, token).ConfigureAwait(false) is { } inPlace)
        {
            return inPlace;
        }

        var request = (Entries: keyed, Generator: generator, Owner: this, Expiry: expiry);
        if ((_cutover is null || _core.WriteFormats is null) &&
            await TryPlainBatchAsync(
                request,
                static (batch, args, ct) => args.Owner.LoadPlainBatchAsync(batch, args.Entries, args.Generator, args.Expiry, ct),
                token).ConfigureAwait(false) is { } plain)
        {
            return plain;
        }

        return await LoadRoutedBatchAsync(keyed, generator, expiry, token).ConfigureAwait(false);
    }

    // One call from before the first read to after the last store. Each key is held from before its own read, so a change of it while the generator runs refuses its store, as for a key alone.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<KeyValuePair<TState, T?>[]> LoadRoutedBatchAsync<TState>(KeyValuePair<string, TState>[] keyed, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        foreach (var (key, _) in keyed)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(key);
        }

        using var admission = Admit(out var route);
        var result = new KeyValuePair<TState, T?>[keyed.Length];
        var reads = ArrayPool<RoutedRead>.Shared.Rent(keyed.Length);
        try
        {
            StartRoutedReads(keyed, reads, result, route, token);
            if (await CollectRoutedReadsAsync(keyed, reads, result, route).ConfigureAwait(false) is not { } missing)
            {
                return result;
            }

            foreach (var _ in missing)
            {
                RouterTelemetry.CountFactoryRun(_registration.Name, _registration.Group, route);
            }

            KeyValuePair<TState, T?>[] made;
            using (await OriginAdmission.EnterAsync(Client(route), _core, _registration.Name, _registration.Group, token).ConfigureAwait(false))
            {
                made = await generator([.. missing.Select(miss => keyed[miss.Index].Value)], token).ConfigureAwait(false);
            }

            await StoreRoutedBatchAsync(keyed, reads, missing, made, result, expiry, token).ConfigureAwait(false);
            return result;
        }
        finally
        {
            for (var i = 0; i < keyed.Length; i++)
            {
                if (reads[i].Key is { State: { } state, Key: var key })
                {
                    _keys.Release(key, state);
                }
            }

            Array.Clear(reads, 0, keyed.Length);
            ArrayPool<RoutedRead>.Shared.Return(reads);
        }
    }

    private void StartRoutedReads<TState>(KeyValuePair<string, TState>[] keyed, RoutedRead[] reads, KeyValuePair<TState, T?>[] result, Route route, CancellationToken token)
    {
        for (var i = 0; i < keyed.Length; i++)
        {
            var key = keyed[i].Key;
            var local = new LocalKey(_registration.Name, key);
            if (TryLocal(local, route, out var hit))
            {
                result[i] = new KeyValuePair<TState, T?>(keyed[i].Value, hit);
                continue;
            }

            var state = _keys.Acquire(key);
            var generation = state.Generation;
            var mark = _core.Tier.Capture(local, _epoch);
            var loaded = new LoadedKey(key, local, state, mark, new FillGuard(generation, mark.Epoch, _library.QuietRun));

            reads[i] = new RoutedRead(loaded, default);
        }

        SendRoutedReads(keyed.Length, reads, route, token);
    }

    // Every key is held and marked by now, so one batch read of the library may answer them all.
    private void SendRoutedReads(int count, RoutedRead[] reads, Route route, CancellationToken token)
    {
        var started = _core.Clock.GetUtcNow();
        var batch = UsesLibraryPointBatch(route) ? StartLibraryBatch(count, reads, route, token) : null;
        var sent = 0;
        for (var i = 0; i < count; i++)
        {
            if (reads[i].Key is not { State: not null } loaded)
            {
                continue;
            }

            // The point form reads a hit of a tierless cache with one command. It changes nothing else about the read.
#pragma warning disable CA2012 // Every read starts here and is awaited exactly once by CollectRoutedReadsAsync.
            reads[i] = new RoutedRead(loaded, batch is null
                ? ReadAsync(loaded.Key, loaded.Local, route, loaded.Mark, pointRead: true, token)
                : ReadOfBatchAsync(batch, sent++, loaded, route, started, token));
#pragma warning restore CA2012
        }
    }

    // Null when the local tier answered every key.
    private Task<PathRead<T>[]?>? StartLibraryBatch(int count, RoutedRead[] reads, Route route, CancellationToken token)
    {
        var requested = new List<string>(count);
        for (var i = 0; i < count; i++)
        {
            if (reads[i].Key is { State: not null, Key: var key })
            {
                requested.Add(key);
            }
        }

        return requested.Count == 0 ? null : ReadLibraryPointBatchAsync(Client(route), [.. requested], token).AsTask();
    }

    // A batch that gave no full reply leaves each key to its own read.
    private async ValueTask<Loaded> ReadOfBatchAsync(Task<PathRead<T>[]?> batch, int at, LoadedKey key, Route route, DateTimeOffset started, CancellationToken token)
    {
        if (await batch.ConfigureAwait(false) is not { } answers)
        {
            return await ReadAsync(key.Key, key.Local, route, key.Mark, pointRead: true, token).ConfigureAwait(false);
        }

        return TryAnswer(answers[at], key.Local, route, key.Mark, started, out var loaded)
            ? loaded
            : await ReadOtherAsync(answers[at], key.Local, route, key.Mark, started, pointRead: true, token).ConfigureAwait(false);
    }

    // All reads start before the first await. As with WhenAll, finish all reads and give faults precedence over cancellation.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<List<(int Index, Loaded Existing)>?> CollectRoutedReadsAsync<TState>(KeyValuePair<string, TState>[] keyed, RoutedRead[] reads, KeyValuePair<TState, T?>[] result, Route route)
    {
        List<(int Index, Loaded Existing)>? missing = null;
        ExceptionDispatchInfo? canceled = null;
        ExceptionDispatchInfo? failure = null;
        for (var i = 0; i < keyed.Length; i++)
        {
            if (reads[i].Key.State is null)
            {
                continue;
            }

            try
            {
                var existing = await reads[i].Pending.ConfigureAwait(false);
                if (existing.Found)
                {
                    result[i] = new KeyValuePair<TState, T?>(keyed[i].Value, existing.Value);
                }
                else
                {
                    RouterTelemetry.CountMiss(_registration.Name, _registration.Group, route);
                    (missing ??= []).Add((i, existing));
                }
            }
            catch (OperationCanceledException ex)
            {
                canceled ??= ExceptionDispatchInfo.Capture(ex);
            }
            catch (Exception ex)
            {
                failure ??= ExceptionDispatchInfo.Capture(ex);
            }
        }

        (failure ?? canceled)?.Throw();
        return missing;
    }

    // One store after another. A key that is there twice is stored once, with the first value made for it, and both places answer with the end of that store.
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask StoreRoutedBatchAsync<TState>(KeyValuePair<string, TState>[] keyed, RoutedRead[] reads, List<(int Index, Loaded Existing)> missing, KeyValuePair<TState, T?>[] made, KeyValuePair<TState, T?>[] result, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        var byState = new Dictionary<TState, T?>();
        foreach (var pair in made)
        {
            byState[pair.Key] = pair.Value;
        }

        var stored = new Dictionary<string, T?>(StringComparer.Ordinal);
        foreach (var (i, existing) in missing)
        {
            var (key, state) = keyed[i];
            if (!stored.TryGetValue(key, out var value) && byState.TryGetValue(state, out value) && value is not null)
            {
                value = await StoreLoadedAsync(reads[i].Key, value, expiry, existing, token).ConfigureAwait(false);
                stored.Add(key, value);
            }

            result[i] = new KeyValuePair<TState, T?>(state, value);
        }
    }

    // A read-only batch call on the plain library path goes to the library's batch.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<TResult?> TryPlainBatchAsync<TInput, TResult>(TInput input, Func<ILibraryBatch<T>, TInput, CancellationToken, ValueTask<TResult>> call, CancellationToken token)
        where TResult : class
    {
        var admission = Admit(out var route);
        try
        {
            if (PlainBatchOf(route) is not { } batch)
            {
                return null;
            }

            token.ThrowIfCancellationRequested();
            return await call(batch, input, token).ConfigureAwait(false);
        }
        finally
        {
            admission.Dispose();
        }
    }

    // Lock keys in sorted order and keep each key pending if its batch result is uncertain.
    private async ValueTask<bool?> TryPlainBatchWriteAsync(string[] setKeys, string[] removeKeys, DateTimeOffset? deadline, Func<ILibraryBatch<T>, ValueTask<bool>> call, CancellationToken token)
    {
        var admission = Admit(out var route);
        try
        {
            if (PlainBatchOf(route) is not { } batch)
            {
                return null;
            }

            var keys = setKeys.Concat(removeKeys).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
            var setNames = setKeys.ToHashSet(StringComparer.Ordinal);
            var (stored, failure) = await WritePlainBatchAsync(keys, setNames, batch, call, deadline, route, token).ConfigureAwait(false);
            if (stored is not { } sent)
            {
                return null;
            }

            await Task.WhenAll(keys.Select(k => PublishKeyAsync(k, setNames.Contains(k) ? deadline ?? DateTimeOffset.MaxValue : null, route, setNames.Contains(k) ? EventCause.Write : EventCause.None).AsTask())).ConfigureAwait(false);
            if (failure is OperationCanceledException)
            {
                ExceptionDispatchInfo.Capture(failure).Throw();
            }

            return sent;
        }
        finally
        {
            admission.Dispose();
        }
    }

    // Null when nothing was sent: a deadline that passed while the batch waited for its keys is a delete, which the plain batch cannot send to the other versions.
    private async ValueTask<(bool? Stored, Exception? Failure)> WritePlainBatchAsync(string[] keys, HashSet<string> setNames, ILibraryBatch<T> batch, Func<ILibraryBatch<T>, ValueTask<bool>> call, DateTimeOffset? deadline, Route route, CancellationToken token)
    {
        await _fence.EnterWriteAsync(token).ConfigureAwait(false);
        var states = new KeyState[keys.Length];
        var held = 0;
        try
        {
            for (; held < keys.Length; held++)
            {
                states[held] = _keys.Acquire(keys[held]);
                await states[held].Lock.WaitAsync(token).ConfigureAwait(false);
            }

            token.ThrowIfCancellationRequested();
            if (deadline is { } at && _versions?.Others is { Length: > 0 } && at <= _core.Clock.GetUtcNow())
            {
                return (null, null);
            }

            foreach (var state in states)
            {
                state.Advance();
            }

            var marks = MarksOf(keys.Length, i => keys[i]);
            var (stored, failure) = await SendPlainBatchAsync(batch, call).ConfigureAwait(false);
            for (var i = 0; i < keys.Length; i++)
            {
                RetireBatchKey(keys[i], states[i], (marks?[i] ?? 0, setNames.Contains(keys[i]) ? EventCause.Write : EventCause.None), !stored, route);
            }

            return (stored, failure);
        }
        finally
        {
            for (var i = 0; i < held; i++)
            {
                states[i].Lock.Release();
            }

            for (var i = 0; i < keys.Length && states[i] is not null; i++)
            {
                _keys.Release(keys[i], states[i]);
            }

            _fence.ExitWrite();
        }
    }

    private void RetireBatchKey(string key, KeyState state, (long Mark, EventCause Cause) change, bool uncertain, Route route)
    {
        if (uncertain)
        {
            var settle = Client(route).SettleWithin;
            var window = settle is { } bound && bound > _registration.PendingWindow ? bound : _registration.PendingWindow;
            var settlement = Client(route).SettledAsync(key);
            _pending.Begin(key, window, ReferenceEquals(settlement, PathClientTasks.NoPendingRetry) ? null : settlement, cause: change.Cause);
            RouterTelemetry.CountPending(_registration.Name, _registration.Group, route);
        }

        _core.Tier.Evict(new LocalKey(_registration.Name, key));
        _library.KeyChanged(key);
        state.Advance();
        _flights.TryRemove(key, out _);
        NoteOwnChange(key, !uncertain, keepsValue: false, state, change.Mark);
    }

    private ILibraryBatch<T>? PlainBatchOf(Route route) => route.Path == RoutePath.Library && !route.Hold && !route.Bypass ? Client(route).PlainBatch : null;
}
