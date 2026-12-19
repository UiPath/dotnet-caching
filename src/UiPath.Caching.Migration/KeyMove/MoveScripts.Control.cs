using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    public const long Written = 1;
    public const long AlreadyWrittenOrOlder = 0;
    public const long ExpectationFailed = 0;
    public const long ControlGenerationChanged = -6;
    internal const int ControlGenerationArgument = 26;

    // ARGV 1 ep, 2 id, 3 state, 4 direction, 5 np, 6 to 10 the previous state, 11 cl (the sorted cache ids joined by '+', which no cache id holds), 12 lim (empty leaves the record's own),
    // 13 require a fresh slot, 14 bf, 15 fg, 16 rg, 17 wr:off-prior, 18 wr:id (set as given, removed when empty),
    // 19 admission mode, 20 to 25 exact admitted fields, 26 control receipt, 27 admitted generation, 28 and 29 the stored allowed keys of the two sides (set as given, removed when empty), then pairs of cache id and nonce.
    // The gates of the previous transition are the ids in cl, so the cost does not grow with the markers of the record; a record that has no cl is scanned.
    private const string CtlSyncScript = """
        if ARGV[27] ~= '' then
          local info = redis.call('INFO')
          local run_id = string.match(info, '[\r\n]run_id:([^\r\n]+)')
          local repl_id = string.match(info, '[\r\n]master_replid:([^\r\n]+)')
          local role = string.match(info, '[\r\n]role:([^\r\n]+)')
          if role ~= 'master' or not run_id or not repl_id or
            not string.find(ARGV[27], '|' .. run_id .. ':' .. repl_id .. '|', 1, true) then return -6 end
        end
        local cur = redis.call('HGET', KEYS[1], 'ep')
        local id = redis.call('HGET', KEYS[1], 'id')
        if cur ~= ARGV[1] or id ~= ARGV[2] then
          if (ARGV[13] == '1' or ARGV[19] == 'absent') and redis.call('EXISTS', KEYS[1]) == 1 then return -5 end
          if ARGV[19] == 'held' then
            local guard = redis.call('HMGET', KEYS[1], 'ep', 'id', 'dur', 'wr:id', 'wr:quarantine', 'wr:quarantine-release')
            for i, held in ipairs(guard) do
              local encoded = held and '+' .. held or '-'
              if encoded ~= ARGV[19 + i] then return -5 end
            end
          end
        end
        if cur then
          local c = tonumber(cur)
          local e = tonumber(ARGV[1])
          if e < c then return 0 end
          if e == c then
            if id == ARGV[2] then
              -- A record an earlier version synced has no allowed keys: they are filled in here, never over a set that differs, and the gates stay as they are.
              for k, f in ipairs({'ak:src', 'ak:dst'}) do
                local want = ARGV[27 + k]
                if want ~= '' then
                  local held = redis.call('HGET', KEYS[1], f)
                  if held and held ~= want then return -5 end
                end
              end
              for k, f in ipairs({'ak:src', 'ak:dst'}) do
                if ARGV[27 + k] ~= '' then redis.call('HSETNX', KEYS[1], f, ARGV[27 + k]) end
              end
              redis.call('HSET', KEYS[1], 'id', ARGV[2])
              return 0
            end
            return -5
          end
        end
        local cl = redis.call('HGET', KEYS[1], 'cl')
        local old = {}
        if cl then
          for f in string.gmatch(cl, '[^+]+') do old[#old + 1] = 'c:' .. f end
        else
          for _, f in ipairs(redis.call('HKEYS', KEYS[1])) do
            if string.sub(f, 1, 2) == 'c:' then old[#old + 1] = f end
          end
        end
        redis.call('HSET', KEYS[1], 'ep', ARGV[1], 'id', ARGV[2], 'st', ARGV[3], 'dir', ARGV[4], 'np', ARGV[5], 'dur', '0',
          'pst', ARGV[6], 'pdir', ARGV[7], 'pnp', ARGV[8], 'pep', ARGV[9], 'pid', ARGV[10], 'cl', ARGV[11])
        for _, f in ipairs(old) do redis.call('HDEL', KEYS[1], f) end
        redis.call('HDEL', KEYS[1], 'xf', 'xg')
        if ARGV[12] ~= '' then redis.call('HSET', KEYS[1], 'lim', ARGV[12]) end
        for k, f in ipairs({'bf', 'fg', 'rg', 'wr:off-prior', 'wr:id'}) do
          if ARGV[13 + k] ~= '' then redis.call('HSET', KEYS[1], f, ARGV[13 + k]) else redis.call('HDEL', KEYS[1], f) end
        end
        if ARGV[26] ~= '' then redis.call('HSET', KEYS[1], 'wr:admitted-control', ARGV[26])
        else redis.call('HDEL', KEYS[1], 'wr:admitted-control') end
        for k, f in ipairs({'ak:src', 'ak:dst'}) do
          if ARGV[27 + k] ~= '' then redis.call('HSET', KEYS[1], f, ARGV[27 + k]) else redis.call('HDEL', KEYS[1], f) end
        end
        for i = 30, #ARGV, 2 do redis.call('HSET', KEYS[1], 'c:' .. ARGV[i], 'OPEN:' .. ARGV[i + 1]) end
        return 1
        """;

    private const string CtlCommitScript = """
        local cur = redis.call('HGET', KEYS[1], 'ep')
        if cur and tonumber(cur) == tonumber(ARGV[1]) then
          if redis.call('HGET', KEYS[1], 'id') ~= ARGV[2] then return -5 end
          redis.call('HSET', KEYS[1], 'dur', '1')
          redis.call('HDEL', KEYS[1], 'wr:admitted-control')
          return 1
        end
        return 0
        """;

    private const string GateScript = """
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return -1 end
        local c = redis.call('HGET', KEYS[1], 'c:' .. ARGV[2])
        if c == ARGV[3] then redis.call('HSET', KEYS[1], 'c:' .. ARGV[2], ARGV[3]) return 1 end
        if ARGV[4] ~= '' and c ~= ARGV[4] then return 0 end
        redis.call('HSET', KEYS[1], 'c:' .. ARGV[2], ARGV[3])
        return 1
        """;

    private static readonly RedisValue[] RecoveryControlFields =
        [StateFields.Ep, StateFields.Id, StateFields.Durable, InstanceWitness.RepairIdentity, StateFields.WitnessQuarantine, StateFields.WitnessQuarantineRelease];

    /// <summary>CTLSYNC: the monotone write of a transition into one control record, creating it when absent; the gates are replaced as a set.</summary>
    public async Task<long> ControlSyncAsync(RedisKey control, ControlRecord record) =>
        await ControlSyncWrite(control, record).RunAsync().ConfigureAwait(false);

    /// <summary>CTLSYNC as a write that runs alone or inside the transaction of a barrier; see <see cref="ControlSyncAsync"/> for its codes.</summary>
    public Write ControlSyncWrite(RedisKey control, ControlRecord record) =>
        new(this, CtlSyncScript, [control], ControlSyncArguments(record), () => PlanControlSyncAsync(control, record));

    /// <summary>CTLCOMMIT: marks the record of this transition committed; a repeat writes the flag again, so a following WAIT has an offset to confirm.</summary>
    public async Task<long> ControlCommitAsync(RedisKey control, long ep, string id) =>
        await ControlCommitWrite(control, ep, id).RunAsync().ConfigureAwait(false);

    /// <summary>CTLCOMMIT as a write that runs alone or inside the transaction of a barrier; see <see cref="ControlCommitAsync"/> for its codes.</summary>
    public Write ControlCommitWrite(RedisKey control, long ep, string id) =>
        new(this, CtlCommitScript, [control], [ep, id], async () =>
        {
            var held = await _db.HashGetAsync(control, ["ep", "id"], Master).ConfigureAwait(false);
            if (held[0].IsNull || long.Parse(((string?)held[0])!, CultureInfo.InvariantCulture) != ep)
            {
                return new FallbackPlan(AlreadyWrittenOrOlder, null);
            }

            if (held[1] != id)
            {
                return new FallbackPlan(IdentityConflict, null);
            }

            return new FallbackPlan(Written, (transaction, queued) =>
            {
                AddIdentityConditions(transaction, control, held[0], held[1]);
                queued.Add(transaction.HashSetAsync(control, "dur", "1", When.Always, Master));
                queued.Add(transaction.HashDeleteAsync(control, StateFields.RecoveryControlReceipt, Master));
            });
        });

    /// <summary>GATE: sets the gate of a cache under the identity, for Clear; with <paramref name="expect"/> only while the gate still holds it.</summary>
    public async Task<long> GateAsync(RedisKey control, string id, string cid, string value, string expect = "")
    {
        MoveKeyNames.ValidateName(cid, nameof(cid));
        var reply = await EvaluateAsync(GateScript, [control], [id, cid, value, expect]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        var field = "c:" + cid;
        return await WatchedAsync(async () =>
        {
            var held = await _db.HashGetAsync(control, ["id", field], Master).ConfigureAwait(false);
            if (held[0] != id)
            {
                return IdentityMismatch;
            }

            if (held[1] != value && expect.Length > 0 && held[1] != expect)
            {
                return ExpectationFailed;
            }

            var transaction = _db.CreateTransaction();

            var queued = new List<Task>();
            transaction.AddCondition(Condition.HashEqual(control, "id", id));
            transaction.AddCondition(held[1].IsNull ? Condition.HashNotExists(control, field) : Condition.HashEqual(control, field, held[1]));
            queued.Add(transaction.HashSetAsync(control, field, value, When.Always, Master));
            return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? Written : null;
        }).ConfigureAwait(false);
    }

    internal static (long Code, HashEntry[] Set, RedisValue[] Clear) AdmittedControlChanges(RedisKey control, ControlRecord record, HashEntry[] held)
    {
        var plan = PlanControlSync(control, held, record);
        if (plan.Code == AlreadyWrittenOrOlder && plan.Writes is not null)
        {
            return (AlreadyWrittenOrOlder, [new HashEntry(StateFields.Id, record.Id)], []);
        }

        if (plan.Code != Written)
        {
            return (IdentityConflict, [], []);
        }

        var fields = held.ToDictionary(static entry => entry.Name.ToString(), static entry => entry.Value);
        var previous = new HeldControl(fields.GetValueOrDefault("ep"), fields.GetValueOrDefault("id"), fields.GetValueOrDefault("cl"), held.Length, fields);
        var (set, clear) = ControlChanges(record, previous);
        return (Written, set, clear);
    }

    private static RedisValue[] ControlSyncArguments(ControlRecord record)
    {
        foreach (var (cid, _) in record.Gates)
        {
            MoveKeyNames.ValidateName(cid, nameof(record));
        }

        var admission = record.RecoveryExpectation;
        var args = new List<RedisValue>(29 + (record.Gates.Count * 2))
        {
            record.Ep, record.Id, record.State, record.Direction, record.NPop,
            record.PreviousState, record.PreviousDirection, record.PreviousNPop, record.PreviousEp, record.PreviousId, GateList(record),
            record.Limit?.ToString(CultureInfo.InvariantCulture) ?? string.Empty, record.RequireFreshSlot ? "1" : "0",
            record.BindingField, record.ForwardGeneration, record.RetiringGeneration,
            record.OffPredecessorProof, record.WitnessRepairId,
            AdmissionMode(admission),
        };
        args.AddRange((admission ?? RecoveryControlIdentity.Absent).Fields().Select(static field => (RedisValue)(field is null ? "-" : "+" + field)));
        args.Add(record.RecoveryReceipt);
        args.Add(record.RecoveryGeneration?.ControlProof() ?? string.Empty);
        args.Add(record.AllowedKeysSource);
        args.Add(record.AllowedKeysDestination);
        foreach (var (cid, nonce) in record.Gates)
        {
            args.Add(cid);
            args.Add(nonce);
        }

        return [.. args];
    }

    private static string AdmissionMode(RecoveryControlIdentity? admission) => admission switch
    {
        null => string.Empty,
        { Present: false } => "absent",
        _ => "held",
    };

    private static string GateList(ControlRecord record) => string.Join('+', record.Gates.Select(g => g.Cid).Order(StringComparer.Ordinal));

    private static void AddIdentityConditions(ITransaction transaction, RedisKey control, RedisValue ep, RedisValue id)
    {
        transaction.AddCondition(ep.IsNull ? Condition.HashNotExists(control, "ep") : Condition.HashEqual(control, "ep", ep));
        transaction.AddCondition(id.IsNull ? Condition.HashNotExists(control, "id") : Condition.HashEqual(control, "id", id));
    }

    private static void QueueControlSync(ITransaction transaction, RedisKey control, ControlRecord record, HeldControl held, List<Task> queued)
    {
        if (record.RequireFreshSlot || record.RecoveryExpectation == RecoveryControlIdentity.Absent)
        {
            transaction.AddCondition(Condition.KeyNotExists(control));
        }

        else if (record.RecoveryExpectation is { } admission)
        {
            foreach (var (field, value) in RecoveryControlFields.Zip(admission.Fields()))
            {
                transaction.AddCondition(value is null ? Condition.HashNotExists(control, field) : Condition.HashEqual(control, field, value));
            }
        }

        AddIdentityConditions(transaction, control, held.Ep, held.Id);

        // The gates to drop are the listed ones; a gate added since the read changes the list, or the length of a record with none, so the delete below never misses one.
        // Markers come and go in a record that has a list, so its length is not a condition there.
        if (held.GateIds.IsNull)
        {
            transaction.AddCondition(Condition.HashNotExists(control, "cl"));
            transaction.AddCondition(Condition.HashLengthEqual(control, held.Length));
        }
        else
        {
            transaction.AddCondition(Condition.HashEqual(control, "cl", held.GateIds));
        }

        var (set, clear) = ControlChanges(record, held);
        queued.Add(transaction.HashSetAsync(control, set, Master));
        if (clear.Length > 0)
        {
            queued.Add(transaction.HashDeleteAsync(control, clear, Master));
        }
    }

    private static (HashEntry[] Set, RedisValue[] Clear) ControlChanges(ControlRecord record, HeldControl held)
    {
        List<HashEntry> set =
        [
            new("ep", record.Ep), new("id", record.Id), new("st", record.State), new("dir", record.Direction), new("np", record.NPop), new("dur", "0"),
            new("pst", record.PreviousState), new("pdir", record.PreviousDirection), new("pnp", record.PreviousNPop), new("pep", record.PreviousEp), new("pid", record.PreviousId), new("cl", GateList(record)),
        ];
        if (record.Limit is { } limit)
        {
            set.Add(new HashEntry("lim", limit));
        }

        var gates = held.GateIds.IsNull
            ? held.Fields.Keys.Where(static f => f.StartsWith("c:", StringComparison.Ordinal))
            : held.GateIds.ToString().Split('+', StringSplitOptions.RemoveEmptyEntries).Select(static id => "c:" + id);
        var cleared = gates.ToHashSet(StringComparer.Ordinal);
        cleared.UnionWith([ExitFenceEpochField, ExitFenceGenerationField]);
        foreach (var (cache, nonce) in record.Gates)
        {
            var field = "c:" + cache;
            set.Add(new HashEntry(field, "OPEN:" + nonce));
            cleared.Remove(field);
        }

        foreach (var (field, value) in new[]
        {
            (MarkerBinding.BindingFieldName, record.BindingField), ("fg", record.ForwardGeneration),
            (MarkerBinding.RetiringField, record.RetiringGeneration), (StateFields.OffPredecessorProof, record.OffPredecessorProof),
            (StateFields.RecoveryControlReceipt, record.RecoveryReceipt),
            (InstanceWitness.RepairIdentity, record.WitnessRepairId),
            (StateFields.AllowedKeysSource, record.AllowedKeysSource), (StateFields.AllowedKeysDestination, record.AllowedKeysDestination),
        })
        {
            if (value.Length > 0)
            {
                set.Add(new HashEntry(field, value));
            }
            else
            {
                cleared.Add(field);
            }
        }

        return ([.. set], [.. cleared.Select(static field => (RedisValue)field)]);
    }

    private async Task<FallbackPlan> PlanControlSyncAsync(RedisKey control, ControlRecord record)
    {
        if (record.RecoveryGeneration is not null)
        {
            // Admitted WATCH installs must run through the primary-pinned record writer.
            return new FallbackPlan(ControlGenerationChanged, null);
        }

        // The three fields are read directly; a record with no list is the only one that is enumerated, so the cost does not grow with the markers of a record that has one.
        var head = await _db.HashGetAsync(control, ["ep", "id", "cl"], Master).ConfigureAwait(false);
        var (ep, heldId, gateList) = (head[0], head[1], head[2]);
        var all = gateList.IsNull ? await _db.HashGetAllAsync(control, Master).ConfigureAwait(false) : [];
        var held = new HeldControl(ep, heldId, gateList, all.Length, all.ToDictionary(e => e.Name.ToString(), e => e.Value));
        if ((ep != record.Ep || heldId != record.Id) && !await MatchesControlAdmissionAsync(control, record, held).ConfigureAwait(false))
        {
            return new FallbackPlan(IdentityConflict, null);
        }

        if (!ep.IsNull)
        {
            var current = long.Parse(ep.ToString(), CultureInfo.InvariantCulture);
            if (record.Ep < current)
            {
                return new FallbackPlan(AlreadyWrittenOrOlder, null);
            }

            if (record.Ep == current)
            {
                if (heldId != record.Id)
                {
                    return new FallbackPlan(IdentityConflict, null);
                }

                var names = new RedisValue[] { StateFields.AllowedKeysSource, StateFields.AllowedKeysDestination };
                var wanted = new[] { record.AllowedKeysSource, record.AllowedKeysDestination };
                var allowed = await _db.HashGetAsync(control, names, Master).ConfigureAwait(false);
                if (Enumerable.Range(0, 2).Any(i => wanted[i].Length > 0 && !allowed[i].IsNull && allowed[i] != wanted[i]))
                {
                    return new FallbackPlan(IdentityConflict, null);
                }

                return new FallbackPlan(AlreadyWrittenOrOlder, (transaction, queued) =>
                {
                    AddIdentityConditions(transaction, control, ep, heldId);
                    queued.Add(transaction.HashSetAsync(control, "id", record.Id, When.Always, Master));
                    for (var i = 0; i < 2; i++)
                    {
                        if (wanted[i].Length == 0)
                        {
                            continue;
                        }

                        // A held field must not change before the commit, and a missing one is only filled while it is still missing.
                        transaction.AddCondition(allowed[i].IsNull ? Condition.HashNotExists(control, names[i]) : Condition.HashEqual(control, names[i], allowed[i]));
                        if (allowed[i].IsNull)
                        {
                            queued.Add(transaction.HashSetAsync(control, names[i], wanted[i], When.Always, Master));
                        }
                    }
                });
            }
        }

        return new FallbackPlan(Written, (transaction, queued) => QueueControlSync(transaction, control, record, held, queued));
    }

    private async Task<bool> MatchesControlAdmissionAsync(RedisKey control, ControlRecord record, HeldControl held)
    {
        var admission = record.RecoveryExpectation;
        if (record.RequireFreshSlot || admission == RecoveryControlIdentity.Absent)
        {
            return held.Ep.IsNull && held.GateIds.IsNull && held.Length == 0;
        }

        if (admission is null)
        {
            return true;
        }

        var fields = await _db.HashGetAsync(control, RecoveryControlFields, Master).ConfigureAwait(false);
        return fields.Select(static field => (string?)field).SequenceEqual(admission.Fields());
    }

    /// <summary>What the fallback read from a control record: its identity, its gate list, and its fields when it has no list.</summary>
    private sealed record HeldControl(RedisValue Ep, RedisValue Id, RedisValue GateIds, int Length, Dictionary<string, RedisValue> Fields);
}
