using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

// Reads take the other side first and always read it: from S1 on a member may be on either side, and by the add rule it is on one side only.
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
                var drained = await RunAsync(_r.Pop, () => sides.Data.Db.SetPopAsync(sides.Other, Master), token).ConfigureAwait(false);
                if (!drained.IsNull)
                {
                    return Deserialize<T>(drained);
                }

                // An empty pop proves the other side absent: a set vanishes with its last member, and nothing adds to it under this identity.
                NoteAbsent(sides);
                var popped = await RunAsync(_r.Pop, () => sides.Data.Db.SetPopAsync(sides.Target, Master), token).ConfigureAwait(false);
                return popped.IsNull ? default : Deserialize<T>(popped);
            },
            default,
            static popped => popped is not null,
            token);

    private ValueTask<IReadOnlyCollection<T?>> PopOnDrainAsync<T>(Sides sides, long count, CancellationToken token) =>
        ObserveAsync<T, IReadOnlyCollection<T?>>(
            nameof(PopAsync),
            async () =>
            {
                var popped = new List<T?>();
                AddAll(popped, await RunAsync(_r.Pop, () => sides.Data.Db.SetPopAsync(sides.Other, count, Master), token).ConfigureAwait(false));
                if (popped.Count == 0)
                {
                    NoteAbsent(sides);
                }

                if (popped.Count < count)
                {
                    var rest = count - popped.Count;
                    AddAll(popped, await RunAsync(_r.Pop, () => sides.Data.Db.SetPopAsync(sides.Target, rest, Master), token).ConfigureAwait(false));
                }

                return popped;
            },
            [],
            static popped => popped.Count > 0,
            token);

    private ValueTask<IReadOnlyCollection<T?>> MembersOnDrainAsync<T>(Sides sides, CancellationToken token) =>
        ObserveAsync<T, IReadOnlyCollection<T?>>(
            nameof(MembersAsync),
            async () =>
            {
                var members = new List<T?>();
                AddAll(members, await RunAsync(_r.Read, () => sides.Data.Db.SetMembersAsync(sides.Other, Master), token).ConfigureAwait(false));
                AddAll(members, await RunAsync(_r.Read, () => sides.Data.Db.SetMembersAsync(sides.Target, Master), token).ConfigureAwait(false));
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
            async () => await RunAsync(_r.Read, () => sides.Data.Db.SetContainsAsync(sides.Other, member, Master), token).ConfigureAwait(false)
                || await RunAsync(_r.Read, () => sides.Data.Db.SetContainsAsync(sides.Target, member, Master), token).ConfigureAwait(false),
            false,
            static hit => hit,
            token);
    }

    // The other side first: a member popped there and added to the target in between is counted once, never missed, which target-first could do.
    private ValueTask<long> CountOnDrainAsync<T>(Sides sides, CancellationToken token) =>
        ObserveAsync<T, long>(
            nameof(CountAsync),
            async () => await RunAsync(_r.Read, () => sides.Data.Db.SetLengthAsync(sides.Other, Master), token).ConfigureAwait(false)
                + await RunAsync(_r.Read, () => sides.Data.Db.SetLengthAsync(sides.Target, Master), token).ConfigureAwait(false),
            0,
            static count => count > 0,
            token);

    private ValueTask<bool> ContainsOnDrainAsync<T>(Sides sides, CancellationToken token) =>
        ObserveAsync<T, bool>(
            nameof(ContainsAsync),
            async () =>
            {
                if (await RunAsync(_r.Read, () => sides.Data.Db.KeyExistsAsync(sides.Other, Master), token).ConfigureAwait(false))
                {
                    return true;
                }

                NoteAbsent(sides);
                return await RunAsync(_r.Read, () => sides.Data.Db.KeyExistsAsync(sides.Target, Master), token).ConfigureAwait(false);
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

        for (; remove.Next < remove.Chunks.Length; remove.Next++)
        {
            var chunk = remove.Chunks[remove.Next];
            foreach (var (set, control, side) in new[] { (sides.Other, sides.OtherControl, sides.OtherSide), (sides.Target, sides.TargetControl, sides.TargetSide) })
            {
                var code = await RunAsync(_r.Write, () => sides.Data.Scripts.SetRemoveAsync(set, control, sides.Id, side, chunk), token).ConfigureAwait(false);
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
                remove.Removed += await RunAsync(_r.Write, () => sides.Data.Db.SetRemoveAsync(sides.Other, chunk, Master), token).ConfigureAwait(false);
            }

            remove.Removed += await RunAsync(_r.Write, () => sides.Data.Db.SetRemoveAsync(sides.Target, chunk, Master), token).ConfigureAwait(false);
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
                var deleted = await Task.WhenAll(
                    RunAsync(_r.Write, () => sides.Data.Db.KeyDeleteAsync(sides.Other, Master), token),
                    RunAsync(_r.Write, () => sides.Data.Db.KeyDeleteAsync(sides.Target, Master), token)).ConfigureAwait(false);
                return deleted[0] || deleted[1];
            },
            false,
            static deleted => deleted,
            token).ConfigureAwait(false);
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
