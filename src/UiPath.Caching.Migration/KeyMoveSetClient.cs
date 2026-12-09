using System.Globalization;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Migration;

/// <summary>The library path of a set cache while its group is in key move: the drain switch, which never copies a member. Adds go to the target side
/// after a check of the other side, reads take the other side first, and off or an unmanaged cache uses the plain path at the plain path's cost.</summary>
internal sealed partial class KeyMoveSetClient : ISetCache
{
    private const CommandFlags Master = CommandFlags.DemandMaster;
    private const int MaxReplans = 3;
    private const string BadArgument = "A drain script refused an argument of the set client.";
    private const string GaveUp = "The resilience pipeline gave up a drain call of the set client.";
    private const string ClosedMessage = "Set cache '{0}' is closed while its group moves.";
    private const string UnreachableMessage = "Set cache '{0}' cannot reach both sides while its group moves.";
    private const string SourceDownMessage = "Set cache '{0}' cannot reach its source instance while its group moves.";

    private readonly KeyMoveSetClientParts _p;
    private readonly SetCacheRuntime _r;
    private readonly NegativeHints _hints;

    public KeyMoveSetClient(KeyMoveSetClientParts parts)
    {
        _p = parts ?? throw new ArgumentNullException(nameof(parts));
        _r = parts.Runtime;
        _hints = new NegativeHints(parts.Clock, parts.Options.HintTtl, parts.Options.MaxHints);
    }

    public string Name => _p.Plain.Name;

    internal NegativeHints Hints => _hints;

    public void Dispose()
    {
        // The plain path belongs to the caller.
    }

    public ValueTask<bool> AddAsync<T>(CacheKey cacheKey, T item, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.AddAsync(cacheKey, item, policy, token) : AddOnDrainAsync(plan, cacheKey, item, policy, token);
    }

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.AddAsync(cacheKey, items, policy, token) : AddOnDrainAsync(plan, cacheKey, items, policy, token);
    }

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.AddAsync(cacheKey, items, expiration, policy, token) : AddOnDrainAsync(plan, cacheKey, items, expiration, policy, token);
    }

    public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.AddAsync(cacheKey, items, expiration, policy, token) : AddOnDrainAsync(plan, cacheKey, items, expiration, policy, token);
    }

    internal KeyMovePlan PlanFor(bool write)
    {
        var plan = KeyMovePlanning.PlanFor(_p.Plane, _p.Group, _p.CacheId, write);
        return _p.KeysOnNewSide && plan.Mode is not (KeyMoveMode.Plain or KeyMoveMode.Wait or KeyMoveMode.Unavailable) ? OnNewKeys(plan) : plan;
    }

    private static string Text(CacheKey cacheKey) => cacheKey.IsNull ? throw new ArgumentNullException(nameof(cacheKey)) : cacheKey.Name;

    private static long Milliseconds(TimeSpan life) => Math.Max(1, (long)Math.Ceiling(life.TotalMilliseconds));

    // A refusal under the identity or side the client planned with, or a side fenced for an exit: the state moved on, so the call is planned again.
    private static bool Replans(long code) => code is MoveScripts.IdentityMismatch or MoveScripts.DrainSideMismatch or MoveScripts.DrainNotDurable or MoveScripts.ExitFenced;

    private static long Checked(long code) => code == MoveScripts.DrainBadArgument ? throw new InvalidOperationException(BadArgument) : code;

    // A cache that keys the new side has no old side to drain once the group is done; before that it would skip the drain switch, so it is closed.
    private static KeyMovePlan OnNewKeys(KeyMovePlan plan) => plan with { Mode = plan.Mode == KeyMoveMode.Done ? KeyMoveMode.Plain : KeyMoveMode.Unavailable };

    private static MoveSide SideOf(string side) => side == DrainSides.New ? MoveSide.Standard : MoveSide.InPlace;

    // A failure of Redis answers as the plain cache does; a refusal of the move, a cancelled call and a bad argument reach the caller.
    private static bool Absorbed(Exception ex, CancellationToken token) =>
        ex is not (CacheUnavailableException or InvalidOperationException or OutOfMemoryException) && !(ex is OperationCanceledException && token.IsCancellationRequested);

    private static async Task<long> NativeAddCoreAsync(Sides sides, RedisValue[] values, long? px)
    {
        var transaction = sides.TargetData.Db.CreateTransaction();
        var added = transaction.SetAddAsync(sides.Target, values, Master);
        _ = px is { } life ? transaction.KeyExpireAsync(sides.Target, TimeSpan.FromMilliseconds(life), Master) : transaction.KeyPersistAsync(sides.Target, Master);
        return await transaction.ExecuteAsync(Master).ConfigureAwait(false) ? await added.ConfigureAwait(false) : 0;
    }

    // One Redis call through a pipeline of the set cache; a pipeline that gives up fails the call as a Redis error would.
    private static async Task<TResult> RunAsync<TResult>(IResiliencePipeline pipeline, Func<Task<TResult>> call, CancellationToken token)
    {
        var (ran, value) = await pipeline.ExecuteAsync<(bool, TResult), Func<Task<TResult>>>(
            static async (call, ct) =>
            {
                ct.ThrowIfCancellationRequested();
                return (true, await call().ConfigureAwait(false));
            },
            call,
            (false, default!),
            token).ConfigureAwait(false);
        return ran ? value : throw new RedisException(GaveUp);
    }

    private RedisValue[] Serialize<T>(IEnumerable<T> items)
    {
        ArgumentNullException.ThrowIfNull(items);
        return [.. items.Select(Serialize)];
    }

    private RedisValue Serialize<T>(T item) => _r.Serializer.Serialize(item);

    private CacheUnavailableException Unavailable(Exception? inner = null) =>
        inner is null ? new(Describe(ClosedMessage)) : new(Describe(UnreachableMessage), inner);

    private CacheUnavailableException SourceDown() => new(Describe(SourceDownMessage));

    private string Describe(string format) => string.Format(CultureInfo.InvariantCulture, format, _p.CacheId);

    // One command to a side; a command to the old side's instance asks the source breaker first and tells it when the source did not answer.
    private async Task<TResult> RunOnAsync<TResult>(string side, IResiliencePipeline pipeline, Func<Task<TResult>> call, CancellationToken token, bool count = true)
    {
        if (side != DrainSides.Old || _p.SourceBreaker is not { } breaker)
        {
            return await RunAsync(pipeline, call, token).ConfigureAwait(false);
        }

        if (!breaker.Admits())
        {
            throw SourceDown();
        }

        try
        {
            return await RunAsync(pipeline, call, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (count && Absorbed(ex, token))
        {
            breaker.Failed();
            throw;
        }
    }

    // The members of a batch run uncounted, so a failed batch is one failure of the source.
    private async Task<TResult[]> CountOnceAsync<TResult>(string side, Task<TResult[]> batch, CancellationToken token)
    {
        try
        {
            return await batch.ConfigureAwait(false);
        }
        catch (Exception ex) when (side == DrainSides.Old && _p.SourceBreaker is { } breaker && Absorbed(ex, token))
        {
            breaker.Failed();
            throw;
        }
    }

    private async ValueTask<bool> AddOnDrainAsync<T>(KeyMovePlan plan, CacheKey cacheKey, T item, CachePolicy? policy, CancellationToken token) =>
        await AddOnDrainAsync<T>(plan, cacheKey, [Serialize(item)], _r.PolicyLife(policy), async () => await _p.Plain.AddAsync(cacheKey, item, policy, token).ConfigureAwait(false) ? 1 : 0, token).ConfigureAwait(false) > 0;

    private ValueTask<long> AddOnDrainAsync<T>(KeyMovePlan plan, CacheKey cacheKey, IEnumerable<T> items, CachePolicy? policy, CancellationToken token) =>
        AddOnDrainAsync<T>(plan, cacheKey, Serialize(items), _r.PolicyLife(policy), () => _p.Plain.AddAsync(cacheKey, items, policy, token), token);

    private ValueTask<long> AddOnDrainAsync<T>(KeyMovePlan plan, CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CachePolicy? policy, CancellationToken token)
    {
        CacheExpiration.ThrowIfNotPositive(expiration);
        return AddOnDrainAsync<T>(plan, cacheKey, Serialize(items), expiration, () => _p.Plain.AddAsync(cacheKey, items, expiration, policy, token), token);
    }

    private ValueTask<long> AddOnDrainAsync<T>(KeyMovePlan plan, CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
    {
        var life = CacheExpiration.ToDuration(expiration, _p.Clock.GetUtcNow());
        return AddOnDrainAsync<T>(plan, cacheKey, Serialize(items), life, () => _p.Plain.AddAsync(cacheKey, items, expiration, policy, token), token);
    }

    private async ValueTask<long> AddOnDrainAsync<T>(KeyMovePlan plan, CacheKey cacheKey, RedisValue[] values, TimeSpan life, Func<ValueTask<long>> plain, CancellationToken token)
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

        var add = new SetAdd(values, life == TimeSpan.MaxValue ? null : Milliseconds(life));
        return await ObserveAsync<T, long>(nameof(AddAsync), () => PlaceAsync(plan, key, add, plain, token), 0, static added => added > 0, token, () => add.Added).ConfigureAwait(false);
    }

    private async ValueTask<long> PlaceAsync(KeyMovePlan plan, string key, SetAdd add, Func<ValueTask<long>> plain, CancellationToken token)
    {
        for (var attempt = 0; attempt < MaxReplans; attempt++)
        {
            using (var unit = _p.Plane.Enter(_p.Group, promotion: false))
            {
                if (unit is not null && unit.Id == plan.Act?.Id && SidesOf(plan, key) is { } sides && await AddOnceAsync(sides, add, token).ConfigureAwait(false))
                {
                    return add.Added;
                }
            }

            plan = await WritePlanAsync(token).ConfigureAwait(false);
            if (plan.Mode == KeyMoveMode.Plain)
            {
                return add.Added + await plain().ConfigureAwait(false);
            }
        }

        throw Unavailable();
    }

    // True when every member is placed; false when a script refused under an identity or side that changed, and the members left are planned again.
    private async Task<bool> AddOnceAsync(Sides sides, SetAdd add, CancellationToken token)
    {
        if (sides.Native)
        {
            RedisValue[] values = [.. add.Pending.Select(i => add.Values[i])];
            add.Added += await OtherGoneAsync(sides, token).ConfigureAwait(false)
                ? await RunOnAsync(sides.TargetSide, _r.Write, () => NativeAddCoreAsync(sides, values, add.Px), token).ConfigureAwait(false)
                : await NativeRemnantAddAsync(sides, values, add.Px, token).ConfigureAwait(false);
            add.Pending = [];
            return true;
        }

        var left = new List<int>();
        foreach (var chunk in add.Pending.Chunk(MoveScripts.MaxDrainMembers))
        {
            if (left.Count > 0)
            {
                left.AddRange(chunk);
                continue;
            }

            var codes = await PlaceChunkAsync(sides, add, chunk, token).ConfigureAwait(false);
            for (var i = 0; i < chunk.Length; i++)
            {
                if (Replans(codes[i]))
                {
                    left.Add(chunk[i]);
                }
                else
                {
                    add.Added += Checked(codes[i]);
                }
            }
        }

        add.Pending = [.. left];
        return left.Count == 0;
    }

    // Two pipelined rounds: the other side's check of every member, then every target write, so a batch costs two round trips and not two per member.
    private async Task<long[]> PlaceChunkAsync(Sides sides, SetAdd add, int[] chunk, CancellationToken token)
    {
        var presences = new DrainPresence?[chunk.Length];
        if (!OtherAbsent(sides))
        {
            var checks = new Task<DrainPresence>[chunk.Length];
            for (var i = 0; i < chunk.Length; i++)
            {
                checks[i] = CheckOtherAsync(sides, add.Values[chunk[i]], add.Px, token);
            }

            var found = await CountOnceAsync(sides.OtherSide, Task.WhenAll(checks), token).ConfigureAwait(false);
            for (var i = 0; i < chunk.Length; i++)
            {
                presences[i] = found[i];
            }
        }

        var writes = new Task<long>[chunk.Length];
        for (var i = 0; i < chunk.Length; i++)
        {
            writes[i] = PlaceMemberAsync(sides, add.Values[chunk[i]], add.Px, presences[i], token);
        }

        return await CountOnceAsync(sides.TargetSide, Task.WhenAll(writes), token).ConfigureAwait(false);
    }

    private Task<DrainPresence> CheckOtherAsync(Sides sides, RedisValue member, long? px, CancellationToken token) =>
        RunOnAsync(sides.OtherSide, _r.Write, () => sides.OtherData.Scripts.SetPresentAsync(sides.Other, sides.OtherControl, sides.Id, sides.OtherSide, member, px ?? MoveScripts.KeepExpiry), token, count: false);

    // After the other side's check: SEXPC or SADDC on the target. An add with no expiration gives a new target the other side's remaining life,
    // and none only when that side has none, so a move never makes a set that outlives the one it drains. No check means the other side is absent.
    private Task<long> PlaceMemberAsync(Sides sides, RedisValue member, long? px, DrainPresence? presence, CancellationToken token)
    {
        if (presence is not { } found)
        {
            return AddToTargetAsync(sides, member, px ?? MoveScripts.NoExpiry, otherMayExist: false, token);
        }

        if (found.Code < 0)
        {
            return Task.FromResult(found.Code);
        }

        var life = px ?? (found.RemainingMs >= 0 ? Math.Max(1, found.RemainingMs) : MoveScripts.NoExpiry);
        switch (found.Code)
        {
            case 1:
                return RefreshTargetAsync(sides, life, token);
            case 2:
                NoteAbsent(sides);
                return AddToTargetAsync(sides, member, px ?? MoveScripts.NoExpiry, otherMayExist: false, token);
            default:
                return AddToTargetAsync(sides, member, life, otherMayExist: true, token);
        }
    }

    private Task<long> AddToTargetAsync(Sides sides, RedisValue member, long px, bool otherMayExist, CancellationToken token) =>
        RunOnAsync(sides.TargetSide, _r.Write, () => sides.TargetData.Scripts.SetAddAsync(sides.Target, sides.TargetControl, sides.Id, sides.TargetSide, member, px, otherMayExist), token, count: false);

    private async Task<long> RefreshTargetAsync(Sides sides, long life, CancellationToken token)
    {
        var refreshed = await RunOnAsync(sides.TargetSide, _r.Write, () => sides.TargetData.Scripts.SetExpireAsync(sides.Target, sides.TargetControl, sides.Id, sides.TargetSide, life, otherMayExist: true), token, count: false).ConfigureAwait(false);
        return refreshed < 0 ? refreshed : 0;
    }

    // An old set left in done after the sweep can only shrink, so a member found there stays there and the rest go to the receiving side.
    // No script runs, so the call does not need the control records that RemoveGroup deletes.
    private async Task<long> NativeRemnantAddAsync(Sides sides, RedisValue[] values, long? px, CancellationToken token)
    {
        var present = await CountOnceAsync(sides.OtherSide, Task.WhenAll(values.Select(v => RunOnAsync(sides.OtherSide, _r.Read, () => sides.OtherData.Db.SetContainsAsync(sides.Other, v, Master), token, count: false))), token).ConfigureAwait(false);
        RedisValue[] absent = [.. values.Where((_, i) => !present[i])];
        return absent.Length == 0 ? 0 : await RunOnAsync(sides.TargetSide, _r.Write, () => NativeAddCoreAsync(sides, absent, px), token).ConfigureAwait(false);
    }

    // In done after the sweep nothing adds to the old side, so once it is gone the native add of the receiving side is safe; until then the check stays.
    private async Task<bool> OtherGoneAsync(Sides sides, CancellationToken token)
    {
        if (OtherAbsent(sides))
        {
            return true;
        }

        if (await RunOnAsync(sides.OtherSide, _r.Read, () => sides.OtherData.Db.KeyExistsAsync(sides.Other, Master), token).ConfigureAwait(false))
        {
            return false;
        }

        NoteAbsent(sides);
        return true;
    }

    private ValueTask<KeyMovePlan> WritePlanAsync(CancellationToken token) => AdmitWriteAsync(PlanFor(write: true), token);

    private async ValueTask<KeyMovePlan> AdmitWriteAsync(KeyMovePlan plan, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var until = _p.Clock.GetTimestamp() + (long)((plan.Rules.WriteWait ?? TimeSpan.Zero).TotalSeconds * _p.Clock.TimestampFrequency);
        while (plan.Mode == KeyMoveMode.Wait && _p.Clock.GetTimestamp() < until)
        {
            await Task.Delay(_p.Options.AdmissionPoll, _p.Clock, token).ConfigureAwait(false);
            plan = PlanFor(write: true);
        }

        return plan.Mode is KeyMoveMode.Wait or KeyMoveMode.Unavailable || (plan.Mode != KeyMoveMode.Plain && plan.Act is null) ? throw Unavailable() : plan;
    }

    private KeyMovePlan ReadPlan(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var plan = PlanFor(write: false);
        return plan.Mode == KeyMoveMode.Unavailable || (plan.Mode != KeyMoveMode.Plain && plan.Act is null) ? throw Unavailable() : plan;
    }

    // The two sides of the key under the plan's state, as the drain scripts derive them from the control record; null without a connection.
    private Sides? SidesOf(KeyMovePlan plan, string key)
    {
        if (plan.Act is not { } act || EndsOf() is not { } ends)
        {
            return null;
        }

        var target = DrainSides.Target(act.NPop, act.Direction, act.State);
        var (targetKey, otherKey) = target == DrainSides.New ? (_p.StandardKey(key), _p.InPlaceKey(key)) : (_p.InPlaceKey(key), _p.StandardKey(key));
        var other = target == DrainSides.New ? DrainSides.Old : DrainSides.New;
        var native = act.State == KeyMoveStates.Done && act.Swept;
        var instance = _p.Ends is not null;
        var (targetData, otherData) = target == DrainSides.New ? (ends.New, ends.Old) : (ends.Old, ends.New);
        return new Sides(targetData, otherData, key, plan.Identity, act.Id, targetKey, target, targetData.Names.ControlFor(_p.Group, targetKey), otherKey, other, otherData.Names.ControlFor(_p.Group, otherKey), native)
        {
            NoHint = instance && act.NPop == 0 && _p.ControlsAgree?.Invoke(act.Id) != true,
        };
    }

    // A format move keeps both sides on the plane's one connection; an instance move gives each its own.
    private SetEnds? EndsOf()
    {
        if (_p.Ends is { } ends)
        {
            return ends();
        }

        return _p.Plane.Data is { } data ? new SetEnds(data, data) : null;
    }

    private Sides SidesOrClosed(KeyMovePlan plan, CacheKey cacheKey) => SidesOf(plan, Text(cacheKey)) ?? throw Unavailable();

    // The hint carries the plan's identity, and only an add reads it: its scripts refuse a call under an identity the state left.
    // In an instance move no hint stands in for the other instance's control record before the first pop, until the records are sampled to agree.
    private bool OtherAbsent(Sides sides) => !sides.NoHint && _hints.Has(sides.Key, sides.Identity, SideOf(sides.OtherSide));

    // The other side's instance did not answer, or its source is refused: that side stays unread and the target decides the call.
    private bool OtherUnread(Exception ex, CancellationToken token) => _p.Ends is not null && (ex is CacheUnavailableException || Absorbed(ex, token));

    private void NoteAbsent(Sides sides) => _hints.Set(sides.Key, sides.Identity, SideOf(sides.OtherSide));

    // Times the call and reports it as the set cache does; a failure of Redis is logged and answers <paramref name="failed"/>, or what <paramref name="done"/> counts was already written.
    private async ValueTask<TResult> ObserveAsync<T, TResult>(string method, Func<ValueTask<TResult>> call, TResult failed, Func<TResult, bool> hit, CancellationToken token, Func<TResult>? done = null)
    {
        var operation = new TelemetryScope(_r.Telemetry, _p.Clock, Name, method, typeof(T));
        var result = failed;
        try
        {
            result = await call().ConfigureAwait(false);
            operation.Stop();
        }
        catch (Exception ex) when (Absorbed(ex, token))
        {
            operation.Stop();
            _r.LogFailure(ex);
            result = done is null ? failed : done();
        }
        finally
        {
            operation.Track(hit(result));
        }

        return result;
    }

    private sealed record Sides(KeyMoveData TargetData, KeyMoveData OtherData, string Key, string Identity, string Id, RedisKey Target, string TargetSide, RedisKey TargetControl, RedisKey Other, string OtherSide, RedisKey OtherControl, bool Native)
    {
        /// <summary>An instance move before its first pop, with no sample that the control records agree: the other instance's record is checked on every add.</summary>
        public bool NoHint { get; init; }
    }

    private sealed class SetAdd(RedisValue[] values, long? px)
    {
        public RedisValue[] Values { get; } = values;

        /// <summary>The life in ms, or null for an add with no expiration.</summary>
        public long? Px { get; } = px;

        /// <summary>The indexes of the members not yet placed.</summary>
        public int[] Pending { get; set; } = [.. Enumerable.Range(0, values.Length)];

        public long Added { get; set; }
    }
}
