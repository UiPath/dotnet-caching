using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    public const long Repeated = 2;
    public const long StateCreated = 1;
    public const long StateRefreshed = 2;
    public const long StateNotInitial = -1;
    public const long LeaseNotHeld = -7;
    public const long GroupStarted = -8;
    public const long DurableGenerationUnverified = -12;

    internal const long DurableOwnerChanged = -10;
    internal const long DurableExpired = -11;

    private const string TransitLease = """
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        """ + "\n";

    private const string TransitMutation = """
        local ep = redis.call('HGET', KEYS[1], 'ep')
        local id = redis.call('HGET', KEYS[1], 'id')
        if ep and tonumber(ep) == tonumber(ARGV[9]) and id == ARGV[10] then
          redis.call('HSET', KEYS[1], 'id', ARGV[10])
          return 2
        end
        if ARGV[2] == 'c' then
          if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
        elseif ep ~= ARGV[3] or id ~= ARGV[4] or redis.call('HGET', KEYS[1], 'dur') ~= ARGV[5] then
          return 0
        else
          local flags = tonumber(ARGV[13])
          if flags % 2 == 1 and redis.call('HGET', KEYS[1], 'cmt') == id then return 0 end
          if flags >= 2 then
            local holds = redis.call('HMGET', KEYS[1], 'hold:op', 'hold:auto')
            if (holds[1] and holds[1] ~= '') or (holds[2] and holds[2] ~= '') then return 0 end
          end
        end
        redis.call('HSET', KEYS[1], 'st', ARGV[6], 'dir', ARGV[7], 'nPop', ARGV[8], 'ep', ARGV[9], 'id', ARGV[10], 'dur', '0', 'prev', ARGV[11], 'upd', ARGV[12])
        local n = tonumber(ARGV[14])
        for i = 15, 14 + n do redis.call('HDEL', KEYS[1], ARGV[i]) end
        for i = 15 + n, #ARGV, 2 do redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1]) end
        return 1
        """;

    private const string BoundPredecessor = """
        local state = redis.call('HMGET', KEYS[1], 'st', 'dir', 'nPop', 'ep', 'id', 'dur', 'prev')
        if state[4] == ARGV[9] and state[5] == ARGV[10] then
          if state[6] == '0' and state[7] ~= ARGV[11] then return 0 end
        elseif not state[1] or not state[2] or not state[3] or not state[4] or not state[5] or
               state[1] .. ':' .. state[2] .. ':' .. state[3] .. ':' .. state[4] .. ':' .. state[5] ~= ARGV[11] then
          return 0
        end
        """ + "\n";

    private const string TransitScript = TransitLease + TransitMutation;

    private const string BoundTransitScript = TransitLease + BoundPredecessor + ExitPublicationCheck + TransitMutation;

    private const string ReadGeneration = """
        local function generation()
          local run = string.match(redis.call('INFO', 'server'), 'run_id:([^\r\n]+)')
          local repl = string.match(redis.call('INFO', 'replication'), 'master_replid:([^\r\n]+)')
          return run, repl
        end
        """ + "\n";

    private const string GuardedActivationProbe = ReadGeneration + """
        local run, repl = generation()
        if run and repl then return 1 end
        return 0
        """;

    private const string DurableLease = """
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[3] then return -7 end
        """ + "\n";

    private const string DurableScript = DurableChecks + DurableLease + DurableMutation;

    private const string DurableChecks = DurableOwner + DurableDeadline;

    private const string DurableOwner = """
        if ARGV[5] and ARGV[5] ~= '' then
          local info = redis.call('INFO')
          if string.match(info, '\nrun_id:([^\r\n]+)') ~= ARGV[5] or
             string.match(info, '\nmaster_replid:([^\r\n]+)') ~= ARGV[6] or
             string.match(info, '\nrole:([^\r\n]+)') ~= 'master' then return -10 end
        end
        """ + "\n";

    private const string DurableDeadline = """
        if ARGV[7] and ARGV[7] ~= '0' then
          local t = redis.call('TIME')
          if t[1] * 1000 + math.floor(t[2] / 1000) >= tonumber(ARGV[7]) then return -11 end
        end
        """ + "\n";

    private const string DurableMutation = ExitCommitProof + """
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return 0 end
        if redis.call('HGET', KEYS[1], 'wr:quarantine') == ARGV[1] then return 0 end
        if redis.call('HGET', KEYS[1], 'xs') == ARGV[1] then return 0 end
        if ARGV[4] == '1' then
          redis.call('HSET', KEYS[1], 'cmt', ARGV[1])
          return 1
        end
        local v = redis.call('HMGET', KEYS[1], 'st', 'dir', 'nPop', 'ep')
        if (not v[1]) or (not v[2]) or (not v[3]) or (not v[4]) then return 0 end
        redis.call('HSET', KEYS[1], 'dur', '1', 'prev', v[1] .. ':' .. v[2] .. ':' .. v[3] .. ':' .. v[4] .. ':' .. ARGV[1])
        local fg = redis.call('HGET', KEYS[1], 'fg')
        if fg then redis.call('HSET', KEYS[1], 'pfg', fg) else redis.call('HDEL', KEYS[1], 'pfg') end
        local rg = redis.call('HGET', KEYS[1], 'rg')
        if rg then redis.call('HSET', KEYS[1], 'prg', rg) else redis.call('HDEL', KEYS[1], 'prg') end
        if ARGV[2] ~= '' then redis.call('HSET', KEYS[1], 'rel', ARGV[2]) end
        redis.call('HDEL', KEYS[1], 'wr:admitted', 'wr:admitted-id', 'wr:admitted-src', 'wr:admitted-dst')
        return 1
        """;

    private const string CommitBeginExpectation = """
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[2] then return -7 end
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return 0 end
        if redis.call('HGET', KEYS[1], 'xs') == ARGV[1] then return 0 end
        """ + "\n" + ExitCommitProof;

    private const string CommitBeginScript = CommitBeginExpectation + CommitBeginMutation;

    private const string CommitBeginMutation = ReadGeneration + """
        if ARGV[3] == '1' then
          local run, repl = generation()
          if not run or not repl then return -12 end
        end
        """ + "\n" + CommitBeginApply;

    private const string CommitBeginApply = """
        redis.call('HSET', KEYS[1], 'cmt', ARGV[1])
        return 1
        """;

    private const string AllAckScript = """
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[2] then return -7 end
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return 0 end
        if ARGV[3] ~= '' and redis.call('HGET', KEYS[1], 'allAck') ~= ARGV[1] then redis.call('HSET', KEYS[1], 's3AckAt', ARGV[3]) end
        redis.call('HSET', KEYS[1], 'allAck', ARGV[1])
        return 1
        """;

    private const string InitScript = $$"""
        if redis.call('EXISTS', KEYS[1]) == 0 then
          redis.call('HSET', KEYS[1], 'st', '{{KeyMoveStates.Off}}', 'dir', 'none', 'ep', ARGV[1], 'id', ARGV[2], 'dur', '1', 'nPop', '0',
            'prev', '{{KeyMoveStates.Off}}:none:0:' .. ARGV[1] .. ':' .. ARGV[2], 'caches', ARGV[3], 'cs', ARGV[4], 'upd', ARGV[5])
          return 1
        end
        if redis.call('HGET', KEYS[1], 'st') == '{{KeyMoveStates.Off}}' then
          redis.call('HSET', KEYS[1], 'caches', ARGV[3], 'cs', ARGV[4], 'upd', ARGV[5])
          return 2
        end
        return -1
        """;

    /// <summary>TRANSIT: a compare-and-set that replaces the stored identity with the target one at <c>dur=0</c>, or creates the hash when the expectation is absence.</summary>
    public async Task<long> TransitAsync(RedisKey state, StateExpectation expected, StateTarget target, LeaseFence? fence = null) =>
        await TransitWrite(state, expected, target, fence).RunAsync().ConfigureAwait(false);

    /// <summary>TRANSIT as a write that runs alone or inside the transaction of a barrier; see <see cref="TransitAsync"/> for its codes.</summary>
    public Write TransitWrite(RedisKey state, StateExpectation expected, StateTarget target, LeaseFence? fence = null)
    {
        var (args, optional, clear) = TransitArguments(expected, target, fence);
        return new Write(this, new ScriptCall(TransitScript, KeysOf(state, fence), args), () => PlanTransitAsync(state, expected, target, fence, clear, optional));
    }

    /// <summary>DURABLE: marks the stored identity committed and copies it into <c>prev</c>; a repeat writes both again, so a following WAIT has an offset to confirm.</summary>
    public async Task<long> DurableAsync(RedisKey state, string id, string release = "") =>
        await DurableWrite(state, id, release).RunAsync().ConfigureAwait(false);

    /// <summary>DURABLE as a write that runs alone or inside the transaction of a barrier; see <see cref="DurableAsync"/> for its codes.</summary>
    public Write DurableWrite(RedisKey state, string id, string release = "", LeaseFence? fence = null, ConnectionProof? generation = null, MarkGuard? guard = null)
    {
        return new Write(this, DurableCall(state, id, release, fence, generation: generation), PlanAsync, guard);

        async Task<FallbackPlan> PlanAsync()
        {
            // WATCH protects Redis keys, so it cannot make INFO and the activation atomic.
            if (generation is not null)
            {
                return new FallbackPlan(DurableGenerationUnverified, null);
            }

            var held = await _db.HashGetAsync(
                state, [StateFields.Id, StateFields.State, StateFields.Direction, StateFields.NPop, StateFields.Ep, InstanceWitness.QuarantineIdentity, StateFields.ExitSettle, StateFields.Prev, StateFields.ExitSettleConfirmed, StateFields.ExitSettleKept], Master).ConfigureAwait(false);
            if (held[0] != id || held[5] == id || held[6] == id || held.Skip(1).Take(4).Any(v => v.IsNull) || IsUnprovenExit(held[1]!, held[2]!, held[7].ToString(), held[8].ToString(), held[9].ToString(), id))
            {
                return new FallbackPlan(ExpectationFailed, null);
            }

            var generations = await _db.HashGetAsync(state, [StateFields.Fg, StateFields.Rg], Master).ConfigureAwait(false);

            return new FallbackPlan(Written, (transaction, queued) => QueueDurable(transaction, queued, state, id, release, fence, held, generations));
        }
    }

    /// <summary>CMTBEGIN: marks on the state that the commit of this identity begins, before the first CTLCOMMIT. An abandon is refused from then on, and a begin is refused once the id is replaced, so the two are arbitrated by the one key both write. A repeat writes the marker again.</summary>
    public async Task<long> CommitBeginAsync(RedisKey state, string id, LeaseFence? fence = null) =>
        await CommitBeginWrite(state, id, fence).RunAsync().ConfigureAwait(false);

    /// <summary>CMTBEGIN as a write that runs alone or inside the transaction of a barrier; see <see cref="CommitBeginAsync"/> for its codes.</summary>
    public Write CommitBeginWrite(RedisKey state, string id, LeaseFence? fence = null, bool guarded = false, MarkGuard? guard = null)
    {
        var call = new ScriptCall(CommitBeginScript, KeysOf(state, fence), [id, fence?.Token ?? string.Empty, guarded ? "1" : "0"], MarkedCommitBegin);
        return new Write(this, call, PlanAsync, guard);

        async Task<FallbackPlan> PlanAsync()
        {
            if (guarded)
            {
                return new FallbackPlan(DurableGenerationUnverified, null);
            }

            if (fence is not null && !await HoldsFenceAsync(fence).ConfigureAwait(false))
            {
                return new FallbackPlan(LeaseNotHeld, null);
            }

            var held = await _db.HashGetAsync(state, [StateFields.Id, StateFields.ExitSettle, StateFields.State, StateFields.Direction, StateFields.Prev, StateFields.ExitSettleConfirmed, StateFields.ExitSettleKept], Master).ConfigureAwait(false);
            if (held[0] != id || held[1] == id || IsUnprovenExit(held[2].ToString(), held[3].ToString(), held[4].ToString(), held[5].ToString(), held[6].ToString(), id))
            {
                return new FallbackPlan(ExpectationFailed, null);
            }

            return new FallbackPlan(Written, (transaction, queued) =>
            {
                AddFence(transaction, fence);
                transaction.AddCondition(Condition.HashEqual(state, StateFields.Id, id));
                transaction.AddCondition(Condition.HashNotEqual(state, StateFields.ExitSettle, id));
                transaction.AddCondition(held[5].IsNull ? Condition.HashNotExists(state, StateFields.ExitSettleConfirmed) : Condition.HashEqual(state, StateFields.ExitSettleConfirmed, held[5]));
                queued.Add(transaction.HashSetAsync(state, StateFields.CommitBegun, id, When.Always, Master));
            });
        }
    }

    /// <summary>ALLACK: records that every fresh node acknowledged the identity, only while it is the stored one; a repeat writes the same value again.</summary>
    public async Task<long> AllAckAsync(RedisKey state, string id, LeaseFence? fence = null, long? t3At = null)
    {
        var stamp = t3At?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty;
        var reply = await EvaluateAsync(AllAckScript, KeysOf(state, fence), [id, fence?.Token ?? string.Empty, stamp]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(async () =>
        {
            if (fence is not null && !await HoldsFenceAsync(fence).ConfigureAwait(false))
            {
                return LeaseNotHeld;
            }

            var held = await _db.HashGetAsync(state, [StateFields.Id, StateFields.AllAck], Master).ConfigureAwait(false);
            if (held[0] != id)
            {
                return ExpectationFailed;
            }

            var transaction = _db.CreateTransaction();
            var queued = new List<Task>();
            AddFence(transaction, fence);
            transaction.AddCondition(Condition.HashEqual(state, StateFields.Id, id));
            transaction.AddCondition(held[1].IsNull ? Condition.HashNotExists(state, StateFields.AllAck) : Condition.HashEqual(state, StateFields.AllAck, held[1]));
            if (stamp.Length > 0 && held[1] != id)
            {
                queued.Add(transaction.HashSetAsync(state, StateFields.T3At, stamp, When.Always, Master));
            }

            queued.Add(transaction.HashSetAsync(state, StateFields.AllAck, id, When.Always, Master));
            return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? Written : null;
        }).ConfigureAwait(false);
    }

    /// <summary>Creates the off state above the server clock and <paramref name="highestRecordEp"/>, or refreshes the set of an off state; any later stage is refused.</summary>
    public async Task<InitResult> InitAsync(RedisKey state, string caches, string cacheSet, long highestRecordEp, long updatedAt)
    {
        var micros = await ServerMicrosecondsAsync(state).ConfigureAwait(false);
        var ep = Math.Max(micros, highestRecordEp + 1);
        var id = NewNonce();
        var reply = await EvaluateAsync(InitScript, [state], [ep, id, caches, cacheSet, updatedAt]).ConfigureAwait(false);
        if (reply is not null)
        {
            return new InitResult((long)reply, ep, id);
        }

        var code = await WatchedAsync(async () =>
        {
            var exists = await _db.KeyExistsAsync(state, Master).ConfigureAwait(false);
            var stage = exists ? await _db.HashGetAsync(state, StateFields.State, Master).ConfigureAwait(false) : default;
            var transaction = _db.CreateTransaction();
            var queued = new List<Task>();
            if (!exists)
            {
                transaction.AddCondition(Condition.KeyNotExists(state));
                QueueInitialState(transaction, state, caches, cacheSet, updatedAt, ep, id, queued);
                return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? StateCreated : null;
            }

            if (stage != KeyMoveStates.Off)
            {
                return StateNotInitial;
            }

            transaction.AddCondition(Condition.HashEqual(state, StateFields.State, KeyMoveStates.Off));
            queued.Add(transaction.HashSetAsync(state, [new(StateFields.Caches, caches), new(StateFields.CacheSet, cacheSet), new(StateFields.Updated, updatedAt)], Master));
            return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? StateRefreshed : null;
        }).ConfigureAwait(false);
        return new InitResult(code, ep, id);
    }

    /// <summary>Whether a script on the server of <paramref name="state"/> can bind an activation to its generation: by INFO, or by the mark of the guard.</summary>
    internal static async Task<bool> CanGuardActivationAsync(IDatabase database, RedisKey state, CancellationToken cancellationToken, MarkGuard? guard = null)
    {
        try
        {
            if (guard is not null)
            {
                await guard.TakeAsync(cancellationToken).ConfigureAwait(false);
            }

            var (probe, keys) = guard is null ? (GuardedActivationProbe, new[] { state }) : (MarkedActivationProbe, [state, guard.Key]);
            var result = await database.ScriptEvaluateAsync(probe, keys, flags: Master | CommandFlags.NoRedirect | CommandFlags.NoScriptCache)
                .WaitAsync(cancellationToken).ConfigureAwait(false);
            return (long)result == Written;
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            return false;
        }
    }

    /// <summary>Whether INFO in a script names the run id and the replication id; a refusal and a failed call throw.</summary>
    internal static async Task<bool> ReadsGenerationAsync(IDatabase database, RedisKey key, CancellationToken cancellationToken) =>
        (long)await database.ScriptEvaluateAsync(GuardedActivationProbe, [key], flags: Master | CommandFlags.NoRedirect | CommandFlags.NoScriptCache)
            .WaitAsync(cancellationToken).ConfigureAwait(false) == Written;

    internal async Task<long> ServerMicrosecondsAsync(RedisKey key)
    {
        var endpoint = await _db.IdentifyEndpointAsync(key, Master).ConfigureAwait(false)
            ?? throw new RedisException($"No server holds the slot of '{key}'.");
        var time = await _db.Multiplexer.GetServer(endpoint).TimeAsync(Master).ConfigureAwait(false);
        return (DateTime.SpecifyKind(time, DateTimeKind.Utc) - DateTime.UnixEpoch).Ticks / 10;
    }

    private static List<(string Field, RedisValue Value)> TransitFields(StateTarget target)
    {
        var optional = new List<(string Field, RedisValue Value)>();
        if (target.MoveId is { } moveId)
        {
            optional.Add((StateFields.MoveId, moveId));
        }

        if (target.Claim is { } claim)
        {
            optional.Add((StateFields.Claim, claim));
        }

        if (target.Caches is { } caches)
        {
            optional.Add((StateFields.Caches, caches.Caches));
            optional.Add((StateFields.CacheSet, caches.CacheSet));
        }

        if (target.Move is { } move)
        {
            optional.Add((StateFields.Move, move));
        }

        if (target.Release is { } release)
        {
            optional.Add((StateFields.Release, release));
        }

        if (target.HoldOp is { } hold)
        {
            optional.Add((StateFields.HoldOp, hold));
        }

        foreach (var (field, value) in target.Set ?? [])
        {
            optional.Add((field, value));
        }

        return optional;
    }

    private static (RedisValue[] Args, List<(string Field, RedisValue Value)> Optional, IReadOnlyList<string> Clear) TransitArguments(
        StateExpectation expected, StateTarget target, LeaseFence? fence)
    {
        if (expected.Ep is { } expectedEp && target.Ep <= expectedEp)
        {
            throw new ArgumentException($"A transition raises the epoch: {target.Ep} does not exceed {expectedEp}.", nameof(target));
        }

        var optional = TransitFields(target);
        IReadOnlyList<string> clear = [.. target.Clear ?? [], StateFields.RecoveryAdmission, StateFields.RecoveryAdmissionId, StateFields.RecoverySourceAdmission, StateFields.RecoveryDestinationAdmission];
        var args = new List<RedisValue>
        {
            fence?.Token ?? string.Empty, expected.IsAbsent ? "c" : "u", expected.Ep ?? 0, expected.Id ?? string.Empty, expected.Durable,
            target.State, target.Direction, target.NPop, target.Ep, target.Id, target.Prev, target.UpdatedAt, (expected.Abandon ? 1 : 0) + (expected.Unheld ? 2 : 0), clear.Count,
        };
        args.AddRange(clear.Select(f => (RedisValue)f));
        foreach (var (field, value) in optional)
        {
            args.Add(field);
            args.Add(value);
        }

        return ([.. args], optional, clear);
    }

    private static bool IsRepeatedTransit(RedisValue[] held, StateTarget target) =>
        !held[0].IsNull && long.TryParse((string?)held[0], NumberStyles.None, CultureInfo.InvariantCulture, out var stored) && stored == target.Ep && held[1] == target.Id;

    private static bool MatchesTransitExpectation(StateExpectation expected, RedisValue[] held) =>
        held[0] == expected.Ep && held[1] == expected.Id && held[2] == expected.Durable && !(expected.Abandon && held[3] == expected.Id);

    private static void QueueTransitConditions(ITransaction transaction, RedisKey state, LeaseFence? fence, bool absent, RedisValue[] held)
    {
        AddFence(transaction, fence);
        if (absent)
        {
            transaction.AddCondition(Condition.KeyNotExists(state));
            return;
        }

        AddIdentityConditions(transaction, state, held[0], held[1]);
        transaction.AddCondition(Condition.HashEqual(state, StateFields.Durable, held[2]));

        // Watch the commit marker so a concurrent commit begin prevents abandonment.
        transaction.AddCondition(held[3].IsNull ? Condition.HashNotExists(state, StateFields.CommitBegun) : Condition.HashEqual(state, StateFields.CommitBegun, held[3]));
    }

    private static RedisKey[] KeysOf(RedisKey state, LeaseFence? fence) => fence is null ? [state] : [state, fence.Key];

    // The DURABLE write of the fallback, under the conditions that the stored identity and generations are still the ones read.
    private static void QueueDurable(ITransaction transaction, List<Task> queued, RedisKey state, string id, string release, LeaseFence? fence, RedisValue[] held, RedisValue[] generations)
    {
        AddFence(transaction, fence);
        transaction.AddCondition(Condition.HashNotEqual(state, InstanceWitness.QuarantineIdentity, id));
        transaction.AddCondition(Condition.HashNotEqual(state, StateFields.ExitSettle, id));
        transaction.AddCondition(held[8].IsNull ? Condition.HashNotExists(state, StateFields.ExitSettleConfirmed) : Condition.HashEqual(state, StateFields.ExitSettleConfirmed, held[8]));
        foreach (var (field, value) in new[] { StateFields.Id, StateFields.State, StateFields.Direction, StateFields.NPop, StateFields.Ep }.Zip(held))
        {
            transaction.AddCondition(Condition.HashEqual(state, field, value));
        }

        var entries = new List<HashEntry> { new(StateFields.Durable, "1"), new(StateFields.Prev, $"{held[1]}:{held[2]}:{held[3]}:{held[4]}:{id}") };

        // The generations of the identity that is now committed are what an abandon of the next transition restores.
        foreach (var (field, previous, value) in new[] { (StateFields.Fg, StateFields.PrevFg, generations[0]), (StateFields.Rg, StateFields.PrevRg, generations[1]) })
        {
            transaction.AddCondition(value.IsNull ? Condition.HashNotExists(state, field) : Condition.HashEqual(state, field, value));
            if (value.IsNull)
            {
                queued.Add(transaction.HashDeleteAsync(state, previous, Master));
            }
            else
            {
                entries.Add(new HashEntry(previous, value));
            }
        }

        if (release.Length > 0)
        {
            entries.Add(new HashEntry(StateFields.Release, release));
        }

        queued.Add(transaction.HashDeleteAsync(state, [StateFields.RecoveryAdmission, StateFields.RecoveryAdmissionId, StateFields.RecoverySourceAdmission, StateFields.RecoveryDestinationAdmission], Master));
        queued.Add(transaction.HashSetAsync(state, [.. entries], Master));
    }

    private static void AddFence(ITransaction transaction, LeaseFence? fence)
    {
        if (fence is not null)
        {
            transaction.AddCondition(Condition.StringEqual(fence.Key, fence.Token));
        }
    }

    private static void QueueInitialState(ITransaction transaction, RedisKey state, string caches, string cacheSet, long updatedAt, long ep, string id, List<Task> queued)
    {
        queued.Add(transaction.HashSetAsync(
            state,
            [
                new(StateFields.State, KeyMoveStates.Off), new(StateFields.Direction, "none"), new(StateFields.Ep, ep), new(StateFields.Id, id), new(StateFields.Durable, "1"),
                new(StateFields.NPop, "0"), new(StateFields.Prev, StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, ep, id)), new(StateFields.Caches, caches),
                new(StateFields.CacheSet, cacheSet), new(StateFields.Updated, updatedAt),
            ],
            Master));
    }

    private static void QueueTransitFields(
        ITransaction transaction,
        RedisKey state,
        StateTarget target,
        IReadOnlyList<string> clear,
        List<(string Field, RedisValue Value)> optional,
        List<Task> queued)
    {
        var entries = new List<HashEntry>
        {
            new(StateFields.State, target.State), new(StateFields.Direction, target.Direction), new(StateFields.NPop, target.NPop),
            new(StateFields.Ep, target.Ep), new(StateFields.Id, target.Id), new(StateFields.Durable, "0"), new(StateFields.Prev, target.Prev),
            new(StateFields.Updated, target.UpdatedAt),
        };
        entries.AddRange(optional.Select(o => new HashEntry(o.Field, o.Value)));
        if (clear.Count > 0)
        {
            queued.Add(transaction.HashDeleteAsync(state, [.. clear.Where(f => optional.All(o => o.Field != f)).Select(f => (RedisValue)f)], Master));
        }

        queued.Add(transaction.HashSetAsync(state, [.. entries], Master));
    }

    private async Task<FallbackPlan> PlanTransitAsync(
        RedisKey state,
        StateExpectation expected,
        StateTarget target,
        LeaseFence? fence,
        IReadOnlyList<string> clear,
        List<(string Field, RedisValue Value)> optional)
    {
        if (fence is not null && !await HoldsFenceAsync(fence).ConfigureAwait(false))
        {
            return new FallbackPlan(LeaseNotHeld, null);
        }

        var held = await _db.HashGetAsync(state, [StateFields.Ep, StateFields.Id, StateFields.Durable, StateFields.CommitBegun, StateFields.HoldOp, StateFields.HoldAuto], Master).ConfigureAwait(false);
        if (IsRepeatedTransit(held, target))
        {
            return new FallbackPlan(Repeated, (transaction, queued) =>
            {
                AddFence(transaction, fence);
                AddIdentityConditions(transaction, state, held[0], held[1]);
                queued.Add(transaction.HashSetAsync(state, StateFields.Id, target.Id, When.Always, Master));
            });
        }

        var absent = expected.IsAbsent;
        if (absent)
        {
            if (await _db.KeyExistsAsync(state, Master).ConfigureAwait(false))
            {
                return new FallbackPlan(ExpectationFailed, null);
            }
        }
        else if (!MatchesTransitExpectation(expected, held) || (expected.Unheld && (IsHold(held[4]) || IsHold(held[5]))))
        {
            return new FallbackPlan(ExpectationFailed, null);
        }

        return new FallbackPlan(Written, (transaction, queued) =>
        {
            QueueTransitConditions(transaction, state, fence, absent, held);
            if (expected.Unheld && !absent)
            {
                // A hold written after the read must fail the transaction, as the script would refuse it.
                transaction.AddCondition(HoldCondition(state, StateFields.HoldOp, held[4]));
                transaction.AddCondition(HoldCondition(state, StateFields.HoldAuto, held[5]));
            }

            QueueTransitFields(transaction, state, target, clear, optional, queued);
        });
    }

    private async Task<bool> HoldsFenceAsync(LeaseFence fence) => await _db.StringGetAsync(fence.Key, Master).ConfigureAwait(false) == fence.Token;
}
