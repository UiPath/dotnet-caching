using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

// A member is on one side only by the add rule, so a read asks both sides, the other side first.
internal sealed partial class KeyMoveSetClient
{
    public ValueTask<T?> PopAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = ReadPlan(token);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.PopAsync<T>(cacheKey, policy, token) : PopOnDrainAsync<T>(SidesOrClosed(plan, cacheKey), token);
    }

    public ValueTask<IReadOnlyCollection<T?>> PopAsync<T>(CacheKey cacheKey, long count, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        if (count <= 0)
        {
            return ValueTask.FromResult<IReadOnlyCollection<T?>>([]);
        }

        var plan = ReadPlan(token);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.PopAsync<T>(cacheKey, count, policy, token) : PopOnDrainAsync<T>(SidesOrClosed(plan, cacheKey), count, token);
    }

    public ValueTask<IReadOnlyCollection<T?>> MembersAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = ReadPlan(token);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.MembersAsync<T>(cacheKey, policy, token) : MembersOnDrainAsync<T>(SidesOrClosed(plan, cacheKey), token);
    }

    public ValueTask<bool> ContainsItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = ReadPlan(token);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.ContainsItemAsync(cacheKey, item, token) : ContainsItemOnDrainAsync(SidesOrClosed(plan, cacheKey), item, token);
    }

    public ValueTask<long> CountAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = ReadPlan(token);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.CountAsync<T>(cacheKey, token) : CountOnDrainAsync<T>(SidesOrClosed(plan, cacheKey), token);
    }

    public ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = ReadPlan(token);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.ContainsAsync<T>(cacheKey, token) : ContainsOnDrainAsync<T>(SidesOrClosed(plan, cacheKey), token);
    }

    public ValueTask<bool> RemoveItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.RemoveItemAsync(cacheKey, item, token) : RemoveOnDrainAsync(plan, cacheKey, item, token);
    }

    public ValueTask<long> RemoveItemsAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.RemoveItemsAsync(cacheKey, items, token) : RemoveOnDrainAsync(plan, cacheKey, items, token);
    }

    // Deleting either side only shrinks it, so the key goes on both sides with no check.
    public ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.RemoveAsync<T>(cacheKey, token) : DeleteOnDrainAsync<T>(plan, cacheKey, token);
    }

    private ValueTask<T?> PopOnDrainAsync<T>(Sides sides, CancellationToken token) =>
        ObserveAsync<T, T?>(
            nameof(PopAsync),
            async () =>
            {
                var (answered, drained) = await TryPopOtherAsync(sides, () => sides.OtherData.Db.SetPopAsync(sides.Other, Master), token).ConfigureAwait(false);
                if (!drained.IsNull)
                {
                    return Deserialize<T>(drained);
                }

                // An empty pop proves the other side absent: a set vanishes with its last member, and nothing adds to it under this identity.
                if (answered)
                {
                    NoteAbsent(sides);
                }

                var popped = await RunOnAsync(sides.TargetSide, _r.Pop, () => sides.TargetData.Db.SetPopAsync(sides.Target, Master), token).ConfigureAwait(false);
                return popped.IsNull ? default : Deserialize<T>(popped);
            },
            default,
            static popped => popped is not null,
            token);

    // The members the other side gave stay in the answer when the target fails or the call is cancelled after them, so none is lost.
    private ValueTask<IReadOnlyCollection<T?>> PopOnDrainAsync<T>(Sides sides, long count, CancellationToken token)
    {
        var popped = new List<T?>();
        return ObserveAsync<T, IReadOnlyCollection<T?>>(
            nameof(PopAsync),
            async () =>
            {
                var (answered, given) = await TryPopOtherAsync(sides, () => sides.OtherData.Db.SetPopAsync(sides.Other, count, Master), token).ConfigureAwait(false);
                AddAll(popped, given ?? []);
                if (answered && popped.Count == 0)
                {
                    NoteAbsent(sides);
                }

                if (popped.Count < count)
                {
                    var rest = count - popped.Count;
                    try
                    {
                        AddAll(popped, await RunOnAsync(sides.TargetSide, _r.Pop, () => sides.TargetData.Db.SetPopAsync(sides.Target, rest, Master), token).ConfigureAwait(false));
                    }
                    catch (Exception ex) when (popped.Count > 0 && (ex is CacheUnavailableException || (ex is OperationCanceledException && token.IsCancellationRequested)))
                    {
                        // The target is refused or the call was cancelled after the other side gave members.
                    }
                }

                return popped;
            },
            [],
            static popped => popped.Count > 0,
            token,
            () => popped);
    }

    private ValueTask<IReadOnlyCollection<T?>> MembersOnDrainAsync<T>(Sides sides, CancellationToken token) =>
        ObserveAsync<T, IReadOnlyCollection<T?>>(
            nameof(MembersAsync),
            async () =>
            {
                var (other, target) = await ReadBothAsync(sides, (data, key) => data.Db.SetMembersAsync(key, Master), token).ConfigureAwait(false);
                var members = new List<T?>();
                AddAll(members, other);
                AddAll(members, target);
                return members;
            },
            [],
            static members => members.Count > 0,
            token);

    private ValueTask<bool> ContainsItemOnDrainAsync<T>(Sides sides, T item, CancellationToken token)
    {
        var member = Serialize(item);
        return ObserveAsync<T, bool>(
            nameof(ContainsItemAsync),
            async () =>
            {
                var (other, target) = await ReadBothAsync(sides, (data, key) => data.Db.SetContainsAsync(key, member, Master), token).ConfigureAwait(false);
                return other || target;
            },
            false,
            static hit => hit,
            token);
    }

    private ValueTask<long> CountOnDrainAsync<T>(Sides sides, CancellationToken token) =>
        ObserveAsync<T, long>(
            nameof(CountAsync),
            async () =>
            {
                var (other, target) = await ReadBothAsync(sides, (data, key) => data.Db.SetLengthAsync(key, Master), token).ConfigureAwait(false);
                return other + target;
            },
            0,
            static count => count > 0,
            token);

    private ValueTask<bool> ContainsOnDrainAsync<T>(Sides sides, CancellationToken token) =>
        ObserveAsync<T, bool>(
            nameof(ContainsAsync),
            async () =>
            {
                var (other, target) = await ReadBothAsync(sides, (data, key) => data.Db.KeyExistsAsync(key, Master), token).ConfigureAwait(false);
                if (!other)
                {
                    NoteAbsent(sides);
                }

                return other || target;
            },
            false,
            static hit => hit,
            token);

    private async ValueTask<bool> RemoveOnDrainAsync<T>(KeyMovePlan plan, CacheKey cacheKey, T item, CancellationToken token) =>
        await RemoveOnDrainAsync<T>(plan, cacheKey, [Serialize(item)], async () => await _p.Plain.RemoveItemAsync(cacheKey, item, token).ConfigureAwait(false) ? 1 : 0, token).ConfigureAwait(false) > 0;

    private ValueTask<long> RemoveOnDrainAsync<T>(KeyMovePlan plan, CacheKey cacheKey, IEnumerable<T> items, CancellationToken token) =>
        RemoveOnDrainAsync<T>(plan, cacheKey, Serialize(items), () => _p.Plain.RemoveItemsAsync(cacheKey, items, token), token);

    // SREMC on both sides, the other side first, in calls of at most MaxDrainMembers; a replan keeps what was removed and repeats only the chunk it stopped in.
    private async ValueTask<long> RemoveOnDrainAsync<T>(KeyMovePlan plan, CacheKey cacheKey, RedisValue[] values, Func<ValueTask<long>> plain, CancellationToken token)
    {
        var key = Text(cacheKey);
        plan = await AdmitWriteAsync(plan, token).ConfigureAwait(false);
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return await plain().ConfigureAwait(false);
        }

        if (values.Length == 0)
        {
            return 0;
        }

        var remove = new SetRemove([.. values.Chunk(MoveScripts.MaxDrainMembers)]);
        return await ObserveAsync<T, long>(nameof(RemoveItemsAsync), () => SweepAsync(plan, key, remove, plain, token), 0, static removed => removed > 0, token, () => remove.Removed).ConfigureAwait(false);
    }

    private async ValueTask<long> SweepAsync(KeyMovePlan plan, string key, SetRemove remove, Func<ValueTask<long>> plain, CancellationToken token)
    {
        for (var attempt = 0; attempt < MaxReplans; attempt++)
        {
            if (SidesOf(plan, key) is { } sides && await RemoveOnceAsync(sides, remove, token).ConfigureAwait(false))
            {
                return remove.Removed;
            }

            plan = await WritePlanAsync(token).ConfigureAwait(false);
            if (plan.Mode == KeyMoveMode.Plain)
            {
                return remove.Removed + await plain().ConfigureAwait(false);
            }
        }

        throw Unavailable();
    }

    // False when a script refused under an identity that changed; a repeat of the chunk removes nothing twice.
    private async Task<bool> RemoveOnceAsync(Sides sides, SetRemove remove, CancellationToken token)
    {
        if (sides.Native)
        {
            await NativeRemoveAsync(sides, remove, token).ConfigureAwait(false);
            return true;
        }

        var ends = new[] { (sides.OtherData, sides.Other, sides.OtherControl, sides.OtherSide), (sides.TargetData, sides.Target, sides.TargetControl, sides.TargetSide) };
        for (; remove.Next < remove.Chunks.Length; remove.Next++)
        {
            var chunk = remove.Chunks[remove.Next];
            foreach (var (data, set, control, side) in ends)
            {
                var code = await RunOnAsync(side, _r.Remove, () => data.Scripts.SetRemoveAsync(set, control, sides.Id, side, chunk), token).ConfigureAwait(false);
                if (Replans(code))
                {
                    return false;
                }

                remove.Removed += Checked(code);
            }
        }

        return true;
    }

    // In done after the sweep no script is needed to remove from either side, so the call does not need the control records that RemoveGroup deletes.
    private async Task NativeRemoveAsync(Sides sides, SetRemove remove, CancellationToken token)
    {
        var otherAbsent = OtherAbsent(sides);
        for (; remove.Next < remove.Chunks.Length; remove.Next++)
        {
            var chunk = remove.Chunks[remove.Next];
            if (!otherAbsent)
            {
                remove.Removed += await RunOnAsync(sides.OtherSide, _r.Remove, () => sides.OtherData.Db.SetRemoveAsync(sides.Other, chunk, Master), token).ConfigureAwait(false);
            }

            remove.Removed += await RunOnAsync(sides.TargetSide, _r.Remove, () => sides.TargetData.Db.SetRemoveAsync(sides.Target, chunk, Master), token).ConfigureAwait(false);
        }
    }

    private async ValueTask<bool> DeleteOnDrainAsync<T>(KeyMovePlan plan, CacheKey cacheKey, CancellationToken token)
    {
        plan = await AdmitWriteAsync(plan, token).ConfigureAwait(false);
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return await _p.Plain.RemoveAsync<T>(cacheKey, token).ConfigureAwait(false);
        }

        var sides = SidesOrClosed(plan, cacheKey);
        return await ObserveAsync<T, bool>(
            nameof(RemoveAsync),
            async () =>
            {
                await Task.WhenAll(
                    RunOnAsync(sides.OtherSide, _r.Remove, () => sides.OtherData.Db.KeyDeleteAsync(sides.Other, Master), token),
                    RunOnAsync(sides.TargetSide, _r.Remove, () => sides.TargetData.Db.KeyDeleteAsync(sides.Target, Master), token)).ConfigureAwait(false);

                // Both sides answered: a set that was on neither is gone as well.
                return true;
            },
            false,
            static deleted => deleted,
            token).ConfigureAwait(false);
    }

    // Both sides are asked together, the other side's command first. In an instance move a failure of either instance fails the call, as an unanswered read does the string client:
    // no answer can be given for a set that one instance may still hold.
    private async Task<(TResult Other, TResult Target)> ReadBothAsync<TResult>(Sides sides, Func<KeyMoveData, RedisKey, Task<TResult>> read, CancellationToken token)
    {
        var other = ReadEndAsync(sides.OtherSide, () => read(sides.OtherData, sides.Other), token);
        var target = ReadEndAsync(sides.TargetSide, () => read(sides.TargetData, sides.Target), token);
        await Task.WhenAll(other, target).ConfigureAwait(false);
        return (await other.ConfigureAwait(false), await target.ConfigureAwait(false));
    }

    private async Task<TResult> ReadEndAsync<TResult>(string side, Func<Task<TResult>> read, CancellationToken token)
    {
        try
        {
            return await RunOnAsync(side, _r.Read, read, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (_p.Ends is not null && Absorbed(ex, token))
        {
            throw Unavailable(ex);
        }
    }

    // The other side's pop; a side that was not read gives nothing, so the target's pop answers.
    private async Task<(bool Read, TResult Value)> TryPopOtherAsync<TResult>(Sides sides, Func<Task<TResult>> pop, CancellationToken token)
    {
        try
        {
            return (true, await RunOnAsync(sides.OtherSide, _r.Pop, pop, token).ConfigureAwait(false));
        }
        catch (Exception ex) when (OtherUnread(ex, token))
        {
            return (false, default!);
        }
    }

    private T? Deserialize<T>(RedisValue value) => _r.Serializer.Deserialize<T>((byte[]?)value);

    private void AddAll<T>(List<T?> into, RedisValue[] values)
    {
        foreach (var value in values)
        {
            if (!value.IsNull)
            {
                into.Add(Deserialize<T>(value));
            }
        }
    }

    private sealed class SetRemove(RedisValue[][] chunks)
    {
        public RedisValue[][] Chunks { get; } = chunks;

        /// <summary>The chunk to remove next; a replan repeats it on both sides.</summary>
        public int Next { get; set; }

        public long Removed { get; set; }
    }
}
