using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveClient<T>
{
    internal const int SourceBatchWidth = 16;

    private int _slotScriptRefused;
    private long _slotScriptRefusedAt;

    /// <summary>Probes N with <c>MGET</c> per slot. Reverse read-through probes the master directly. Other reads check replica misses on the master. Each promotion captures its own fence before reading the source value.</summary>
    public async ValueTask<IReadOnlyDictionary<string, PathRead<T>>> ReadManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken)
    {
        var result = new Dictionary<string, PathRead<T>>(keys.Count, StringComparer.Ordinal);
        var plan = PlanFor(write: false);
        if (_p.SourceLayout is not null || plan.Mode is KeyMoveMode.Plain or KeyMoveMode.Preparing or KeyMoveMode.Switching || Data is not { } data)
        {
            var each = await Task.WhenAll(keys.Select(k => ReadAsync(k, cancellationToken).AsTask())).ConfigureAwait(false);
            for (var i = 0; i < keys.Count; i++)
            {
                result[keys[i]] = each[i];
            }

            return result;
        }

        var reverse = KeyMovePlanning.PromotesReverse(plan);
        var missing = keys.Distinct(StringComparer.Ordinal).ToList();
        missing = await ProbeBatchAsync(data, missing, result, masterOnly: reverse, cancellationToken).ConfigureAwait(false);

        if (reverse)
        {
            await Task.WhenAll(result.Where(entry => entry.Value.Kind == ReadOutcome.Found)
                .Select(entry => PromoteReverseAsync(entry.Key, plan, cancellationToken).AsTask())).ConfigureAwait(false);
        }

        if (missing.Count == 0 || plan.Mode == KeyMoveMode.Done)
        {
            foreach (var key in missing)
            {
                result[key] = PathRead<T>.Of(ReadOutcome.Absent);
            }

            return result;
        }

        if (plan.Mode == KeyMoveMode.Copying)
        {
            await ReadMissingWithPromotionAsync(missing, plan, result, cancellationToken).ConfigureAwait(false);
            return result;
        }

        var tails = await Task.WhenAll(missing.Select(k => ReadManagedAsync(k, plan, cancellationToken).AsTask())).ConfigureAwait(false);
        for (var i = 0; i < missing.Count; i++)
        {
            result[missing[i]] = tails[i];
        }

        return result;
    }

    /// <summary>Keys run concurrently, with each key's write steps running in order.</summary>
    public async ValueTask<WriteResult[]> SetManyAsync(IReadOnlyList<(string Key, T Value, DateTimeOffset? Deadline)> entries, CancellationToken cancellationToken) =>
        await Task.WhenAll(entries.Select(e => Reported(SetAsync(e.Key, e.Value, e.Deadline, cancellationToken)))).ConfigureAwait(false);

    public async ValueTask<WriteResult[]> RemoveManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken) =>
        await Task.WhenAll(keys.Select(k => Reported(RemoveAsync(k, cancellationToken)))).ConfigureAwait(false);

    internal ValueTask<PathRead<T>[]?> ReadLibrarySourceBatchAsync(IInPlaceSourceCache<T> source, Func<SourceSnapshot<T>, PathRead<T>> interpret, string[] keys, bool confirm, CancellationToken token) =>
        ReadAdmittedSourceAsync(
            (Source: source, Interpret: interpret, Keys: keys, Confirm: confirm),
            static (self, request, plan, ct) => self.ReadLibrarySourceBatchForPlanAsync(request.Source, request.Interpret, request.Keys, request.Confirm, plan, ct),
            unavailable: null,
            token);

    private static async Task<WriteResult> Reported(ValueTask<WriteResult> write)
    {
        try
        {
            return await write.ConfigureAwait(false);
        }
        catch (CacheUnavailableException)
        {
            // A key the form closes is reported failed, as NotSent.
            return WriteOutcome.NotSent;
        }
    }

    private async ValueTask<PathRead<T>[]?> ReadLibrarySourceBatchForPlanAsync(IInPlaceSourceCache<T> source, Func<SourceSnapshot<T>, PathRead<T>> interpret, string[] keys, bool confirm, KeyMovePlan plan, CancellationToken token)
    {
        if (plan.Mode == KeyMoveMode.Plain)
        {
            var snapshots = await source.GetManyAsync(keys, token).ConfigureAwait(false);
            return snapshots?.Length == keys.Length ? Array.ConvertAll(snapshots, snapshot => interpret(snapshot)) : null;
        }

        var reads = new PathRead<T>[keys.Length];
        var offset = 0;
        foreach (var slice in keys.Chunk(SourceBatchWidth))
        {
            var results = await ReadLibrarySourceSliceForPlanAsync(slice, confirm, plan, token).ConfigureAwait(false);
            if (results is null)
            {
                return null;
            }

            results.CopyTo(reads, offset);
            offset += results.Length;
        }

        return reads;
    }

    private async ValueTask<PathRead<T>[]?> ReadLibrarySourceSliceForPlanAsync(string[] keys, bool confirm, KeyMovePlan plan, CancellationToken token)
    {
        if (plan.Mode is KeyMoveMode.Preparing or KeyMoveMode.Switching)
        {
            return await Task.WhenAll(keys.Select(key => ReadInPlaceForBatchAsync(key, plan, confirm, token))).ConfigureAwait(false);
        }

        if (Data is not { } data || !data.IsConnected())
        {
            return null;
        }

        var result = new Dictionary<string, PathRead<T>>(keys.Length, StringComparer.Ordinal);
        var missing = await ProbePrimaryStandardAsync(data, keys.Distinct(StringComparer.Ordinal).ToList(), result, token).ConfigureAwait(false);
        await CompleteMovedSourceSliceAsync(data, missing, result, plan, confirm, token).ConfigureAwait(false);
        return confirm ? Array.ConvertAll(keys, key => result[key])
            : await Task.WhenAll(keys.Select(key => ObserveStaleForFillAsync(key, result[key], plan, token).AsTask())).ConfigureAwait(false);
    }

    private async Task<PathRead<T>> ReadInPlaceForBatchAsync(string key, KeyMovePlan plan, bool confirm, CancellationToken token)
    {
        if (confirm)
        {
            return Interpret(await SourceSnapAsync(key, SchedulePointStep.ReadSource, token).ConfigureAwait(false), Source.Codec);
        }

        var step = await ReadInPlaceOnlyAsync(key, plan, token).ConfigureAwait(false);
        var read = step.Rerun ? await ReadManagedAsync(key, PlanFor(write: false), token).ConfigureAwait(false) : step.Read;
        return await ObserveStaleForFillAsync(key, read, plan, token).ConfigureAwait(false);
    }

    private async Task CompleteMovedSourceSliceAsync(KeyMoveData data, List<string> missing, Dictionary<string, PathRead<T>> result, KeyMovePlan plan, bool confirm, CancellationToken token)
    {
        if (!confirm && KeyMovePlanning.PromotesReverse(plan))
        {
            var reverse = await Task.WhenAll(result.Select(async entry =>
                (entry.Key, (await ReadReverseFromStandardAsync(entry.Key, plan, entry.Value, token).ConfigureAwait(false)).Read))).ConfigureAwait(false);
            foreach (var (key, read) in reverse)
            {
                result[key] = read;
            }
        }
        else if (!confirm && plan.Mode == KeyMoveMode.Copying)
        {
            await ReadMissingWithPromotionAsync(missing, plan, result, token, batchFinal: data).ConfigureAwait(false);
        }
        else if (plan.Mode != KeyMoveMode.Done && missing.Count > 0)
        {
            await ReadUnionSourceSliceAsync(data, missing, result, token).ConfigureAwait(false);
        }
    }

    private async Task ReadUnionSourceSliceAsync(KeyMoveData data, List<string> missing, Dictionary<string, PathRead<T>> result, CancellationToken token)
    {
        var inPlace = await Task.WhenAll(missing.Select(async key =>
            Interpret(await SourceSnapAsync(key, SchedulePointStep.ReadSource, token).ConfigureAwait(false), Source.Codec))).ConfigureAwait(false);
        var recheck = new List<string>();
        for (var i = 0; i < missing.Count; i++)
        {
            var key = missing[i];
            result[key] = inPlace[i];
            if (inPlace[i].Kind == ReadOutcome.Absent)
            {
                recheck.Add(key);
            }
        }

        var latest = new Dictionary<string, PathRead<T>>(recheck.Count, StringComparer.Ordinal);
        await ProbePrimaryStandardAsync(data, recheck, latest, token).ConfigureAwait(false);
        foreach (var (key, read) in latest)
        {
            if (!read.FallsThrough || read.Stale is not null || result[key].Stale is null)
            {
                result[key] = read;
            }
        }
    }

    private async Task<List<string>> ProbePrimaryStandardAsync(KeyMoveData data, List<string> keys, Dictionary<string, PathRead<T>> result, CancellationToken token)
    {
        if (keys.Count == 0)
        {
            return [];
        }

        await At(SchedulePointStep.ReadDestinationOnMaster).ConfigureAwait(false);
        var groups = keys.GroupBy(key => data.Names.SlotOf(Standard(key)));
        var slices = await Task.WhenAll(groups.Select(group => ReadPrimarySlotAsync(data, group.ToArray(), token))).ConfigureAwait(false);
        var missing = new List<string>();
        foreach (var (group, snapshots) in slices)
        {
            for (var i = 0; i < group.Length; i++)
            {
                var read = snapshots is null ? PathRead<T>.Of(ReadOutcome.Unavailable) : Interpret(snapshots[i], _p.Standard, authoritativeNull: true);
                result[group[i]] = read;
                if (read.FallsThrough)
                {
                    missing.Add(group[i]);
                }
            }
        }

        return missing;
    }

    private async Task<(string[] Keys, KeyMoveSnap[]? Snapshots)> ReadPrimarySlotAsync(KeyMoveData data, string[] keys, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        try
        {
            return (keys, await ReadSlotSnapshotsAsync(data, Array.ConvertAll(keys, key => Key(Standard(key)))).ConfigureAwait(false));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !token.IsCancellationRequested)
        {
            return (keys, null);
        }
    }

    // A server that refused the script is asked with a transaction instead, and the script is tried again after a while.
    private async Task<KeyMoveSnap[]> ReadSlotSnapshotsAsync(KeyMoveData data, RedisKey[] slotKeys)
    {
        if (!SlotScriptRefused(data))
        {
            try
            {
                var snapshots = await KeyMoveFrameRead.AtomicSlotAsync(data.Db, slotKeys, _p.Clock).ConfigureAwait(false);
                if (Volatile.Read(ref _slotScriptRefused) != 0)
                {
                    Volatile.Write(ref _slotScriptRefused, 0);
                }

                return snapshots;
            }
            catch (Exception ex) when (RedisUtils.ScriptNeverRan(ex))
            {
                Volatile.Write(ref _slotScriptRefusedAt, _p.Clock.GetTimestamp());
                Volatile.Write(ref _slotScriptRefused, 1);
            }
        }

        return await KeyMoveFrameRead.AtomicSlotTransactionAsync(data.Db, slotKeys, _p.Clock).ConfigureAwait(false);
    }

    private bool SlotScriptRefused(KeyMoveData data) =>
        !data.Scripts.UsesScripts || (Volatile.Read(ref _slotScriptRefused) != 0 && _p.Clock.GetElapsedTime(Volatile.Read(ref _slotScriptRefusedAt)) < TimeSpan.FromMinutes(KeyMoveFrameRead.SlotScriptRetryMinutes));

    private async Task<List<string>> ProbeBatchAsync(KeyMoveData data, List<string> missing, Dictionary<string, PathRead<T>> result, bool masterOnly, CancellationToken cancellationToken)
    {
        bool[] passes = masterOnly ? [false] : [true, false];
        foreach (var replica in passes)
        {
            if (missing.Count == 0)
            {
                break;
            }

            await At(replica ? SchedulePointStep.ReadDestination : SchedulePointStep.ReadDestinationOnMaster).ConfigureAwait(false);
            var (values, failed) = await MultiGetAsync(data, missing, replica, cancellationToken).ConfigureAwait(false);

            // A slot whose read failed makes only its own keys unavailable; the others go on.
            if (failed.Count > 0)
            {
                foreach (var i in failed)
                {
                    result[missing[i]] = PathRead<T>.Of(ReadOutcome.Unavailable);
                }

                values = [.. values.Where((_, i) => !failed.Contains(i))];
                missing = [.. missing.Where((_, i) => !failed.Contains(i))];
            }

            // A windowed frame takes no PTTL of the batch: it is read again, value and TTL together.
            var hits = Enumerable.Range(0, missing.Count).Where(i => !values[i].IsNull).ToArray();
            var framed = hits.Where(i => KeyMoveFrameRead.Needed((byte[]?)values[i])).ToArray();
            var plain = hits.Except(framed).ToArray();
            var lives = await ReadBatchLifetimesAsync(data, missing, plain, replica, cancellationToken).ConfigureAwait(false);
            var again = await ReadFramesAgainAsync(data, missing, framed, cancellationToken).ConfigureAwait(false);
            var still = RecordBatchHits(missing, values, plain.Zip(lives).ToDictionary(p => p.First, p => p.Second), again, result);
            missing = still;
        }

        return missing;
    }

    // A key that expires between MGET and PTTL is a miss.
    // The remaining life of each hit; null for a hit whose life could not be read, which is never taken as no expiry.
    private async Task<long?[]> ReadBatchLifetimesAsync(KeyMoveData data, List<string> missing, int[] hits, bool replica, CancellationToken cancellationToken)
    {
        await At(SchedulePointStep.ReadLife).ConfigureAwait(false);
        var flags = replica ? CommandFlags.PreferReplica : Master;
        return await Task.WhenAll(hits.Select(async i =>
        {
            try
            {
                return (long?)(long)await data.Db.ExecuteAsync("PTTL", [Key(Standard(missing[i]))], flags).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                return null;
            }
        })).ConfigureAwait(false);
    }

    // One transaction per key, all sent together after their own schedule point; a read that fails makes its key unavailable.
    private async Task<Dictionary<int, KeyMoveSnap>> ReadFramesAgainAsync(KeyMoveData data, List<string> missing, int[] framed, CancellationToken cancellationToken)
    {
        if (framed.Length == 0)
        {
            return [];
        }

        await At(SchedulePointStep.ReadFrameAgain).ConfigureAwait(false);
        var snaps = await Task.WhenAll(framed.Select(async i =>
        {
            try
            {
                return await KeyMoveFrameRead.AtomicSnapAsync(data.Db, Key(Standard(missing[i])), _p.Clock).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                return KeyMoveSnap.Of(ReadOutcome.Unavailable);
            }
        })).ConfigureAwait(false);
        return framed.Zip(snaps).ToDictionary(p => p.First, p => p.Second);
    }

    private List<string> RecordBatchHits(List<string> missing, RedisValue[] values, Dictionary<int, long?> life, Dictionary<int, KeyMoveSnap> again, Dictionary<string, PathRead<T>> result)
    {
        var still = new List<string>();
        for (var i = 0; i < missing.Count; i++)
        {
            PathRead<T> read;
            if (again.TryGetValue(i, out var snap))
            {
                read = Interpret(snap, _p.Standard, authoritativeNull: true);
            }
            else
            {
                var remaining = values[i].IsNull ? -2 : life[i];
                read = BatchHit(values[i], remaining);
            }

            if (read.FallsThrough)
            {
                still.Add(missing[i]);
            }
            else
            {
                result[missing[i]] = read;
            }
        }

        return still;
    }

    // One MGET per slot, so a cluster never sees a command that spans slots.
    // A hit read with its life: a life that could not be read makes it unavailable, and a key gone since the MGET makes it absent.
    private PathRead<T> BatchHit(RedisValue value, long? life) => life switch
    {
        null => PathRead<T>.Of(ReadOutcome.Unavailable),
        -2 => PathRead<T>.Of(ReadOutcome.Absent),
        _ => Interpret(new KeyMoveSnap(ReadOutcome.Found, (byte[]?)value ?? [], Math.Max(-1, life.Value), _p.Clock.GetUtcNow()), _p.Standard, authoritativeNull: true),
    };

    // One MGET per slot; the indexes of the keys whose slot could not be read come back apart.
    private async Task<(RedisValue[] Values, HashSet<int> Failed)> MultiGetAsync(KeyMoveData data, List<string> keys, bool replica, CancellationToken cancellationToken)
    {
        var flags = replica ? CommandFlags.PreferReplica : Master;
        var values = new RedisValue[keys.Count];
        var failed = new HashSet<int>();
        var groups = keys.Select((key, index) => (key, index)).GroupBy(p => data.Names.SlotOf(Standard(p.key))).ToList();
        var reads = groups.Select(async group =>
        {
            var members = group.ToArray();
            try
            {
                var got = await data.Db.StringGetAsync([.. members.Select(m => Key(Standard(m.key)))], flags).ConfigureAwait(false);
                for (var i = 0; i < members.Length; i++)
                {
                    values[members[i].index] = got[i];
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                lock (failed)
                {
                    failed.UnionWith(members.Select(m => m.index));
                }
            }
        });
        await Task.WhenAll(reads).ConfigureAwait(false);
        return (values, failed);
    }

    private async Task ReadMissingWithPromotionAsync(List<string> missing, KeyMovePlan plan, Dictionary<string, PathRead<T>> result, CancellationToken cancellationToken, KeyMoveData? batchFinal = null)
    {
        // Only the source existence probe is batched, using one pipeline of EXISTS on the masters.
        var identity = plan.Identity;
        var candidates = missing.Where(k => !_hints.Has(k, identity, MoveSide.InPlace)).ToList();
        foreach (var hinted in missing.Except(candidates))
        {
            result.TryAdd(hinted, PathRead<T>.Of(ReadOutcome.Absent));
        }

        await At(SchedulePointStep.ProbeSource).ConfigureAwait(false);
        var probes = await Task.WhenAll(candidates.Select(async k =>
        {
            try
            {
                return await Source.ExistsAsync(k, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                return null;
            }
        })).ConfigureAwait(false);

        var final = batchFinal is null ? null : new List<string>();
        var work = ResolveSourceProbes(candidates, probes, plan, identity, result, final, cancellationToken);
        foreach (var (key, step) in await Task.WhenAll(work).ConfigureAwait(false))
        {
            if (step.ConfirmStandard)
            {
                final!.Add(key);
            }
            else
            {
                result[key] = step.Read;
            }
        }

        if (batchFinal is not null && final is { Count: > 0 })
        {
            var absent = await ProbePrimaryStandardAsync(batchFinal, final, result, cancellationToken).ConfigureAwait(false);
            foreach (var key in absent)
            {
                RememberSourceMiss(key, identity, result[key]);
            }
        }
    }

    private List<Task<(string Key, ReadStep<T> Step)>> ResolveSourceProbes(List<string> candidates, bool?[] probes, KeyMovePlan plan, string identity, Dictionary<string, PathRead<T>> result, List<string>? final, CancellationToken cancellationToken)
    {
        var work = new List<Task<(string Key, ReadStep<T> Step)>>();
        for (var i = 0; i < candidates.Count; i++)
        {
            var key = candidates[i];
            if (probes[i] is null)
            {
                result[key] = PathRead<T>.Of(ReadOutcome.Unavailable);
            }
            else if (probes[i] == false)
            {
                if (final is null)
                {
                    work.Add(MissOfAsync(key, identity, cancellationToken));
                }
                else
                {
                    final.Add(key);
                }
            }
            else
            {
                work.Add(PromoteKeyAsync(key, plan, deferFinalCheck: final is not null, cancellationToken));
            }
        }

        return work;
    }

    private async Task<(string Key, ReadStep<T> Step)> MissOfAsync(string key, string identity, CancellationToken cancellationToken) =>
        (key, ReadStep<T>.Of(await MissAsync(key, Standard(key), identity, cancellationToken).ConfigureAwait(false)));

    // Capture each key before taking its source snapshot.
    private async Task<(string Key, ReadStep<T> Step)> PromoteKeyAsync(string key, KeyMovePlan plan, bool deferFinalCheck, CancellationToken cancellationToken)
    {
        var step = await PromoteAsync(key, plan, cancellationToken, probed: true, deferFinalCheck).ConfigureAwait(false);
        return (key, step.Rerun ? ReadStep<T>.Of(await ReadManagedAsync(key, PlanFor(write: false), cancellationToken).ConfigureAwait(false)) : step);
    }
}
