using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    public const long LeaseRenewed = 1;
    public const long LeaseAcquired = 2;
    public const long LeaseHeldByAnother = 0;
    private const long PendingRecoveryHold = -16;

    private const string ProtectPendingRecovery = """
        local function pendingRecovery(key)
          local state = redis.call('HMGET', key, 'dur', 'id', 'wr:recovery', 'wr:id')
          return state[1] ~= '1' and state[2] and (state[2] == state[3] or state[2] == state[4])
        end
        """;

    private const string HoldSetScript = ProtectPendingRecovery + "\n" + """
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[3] then return -7 end
        if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
        local field = ARGV[1]
        if field == 'hold:op' and pendingRecovery(KEYS[1]) then return -16 end
        if ARGV[4] ~= '' then
          local current = redis.call('HGET', KEYS[1], ARGV[1])
          if current and string.sub(current, 1, #ARGV[4]) == ARGV[4] then return 0 end
        end
        redis.call('HSET', KEYS[1], field, ARGV[2])
        return 1
        """;

    private const string HoldClearScript = ProtectPendingRecovery + "\n" + """
        if #KEYS > 1 and redis.call('GET', KEYS[2]) ~= ARGV[1] then return -7 end
        if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
        if ARGV[4] == '1' and pendingRecovery(KEYS[1]) then return -16 end
        if ARGV[2] ~= '' then
          local current = redis.call('HGET', KEYS[1], ARGV[5])
          if current and string.sub(current, 1, #ARGV[2]) == ARGV[2] then return 0 end
        end
        if ARGV[3] ~= '' then
          local pending = {}
          local fields = redis.call('HGETALL', KEYS[1])
          for i = 1, #fields, 2 do
            if string.sub(fields[i], 1, #ARGV[3]) == ARGV[3] then pending[#pending + 1] = fields[i + 1] end
          end
          if #pending > 0 then return pending end
        end
        for i = 5, #ARGV do redis.call('HDEL', KEYS[1], ARGV[i]) end
        return 1
        """;

    private const string HoldBrokenContractScript = """
        if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
        if ARGV[6] ~= '0' and (redis.call('HGET', KEYS[1], ARGV[5]) or '') ~= ARGV[6] then return -1 end
        if ARGV[3] == '' then
          redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
        else
          redis.call('HSET', KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4])
        end
        return 1
        """;

    private const string LeaseScript = """
        local v = redis.call('GET', KEYS[1])
        if v == ARGV[1] then redis.call('PEXPIRE', KEYS[1], ARGV[2]) return 1 end
        if not v then redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2]) return 2 end
        return 0
        """;

    private const string LeaseRenewScript = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then redis.call('PEXPIRE', KEYS[1], ARGV[2]) return 1 end
        return 0
        """;

    private const string LeaseReleaseScript = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
        return 0
        """;

    public async Task<ScriptSupport> ScriptSupportAsync()
    {
        try
        {
            return await EvaluateAsync("return 1", [], []).ConfigureAwait(false) is not null ? ScriptSupport.Scripts : ScriptSupport.Fallback;
        }
        catch (NotSupportedException)
        {
            return ScriptSupport.Unsupported;
        }
    }

    /// <summary>Sets a hold field on an existing state hash and never creates the hash.</summary>
    /// <returns>1 written (also a repeat); 0 when there is no hash; <see cref="LeaseNotHeld"/> when a fence is given and its lease is not the caller's.</returns>
    public async Task<long> HoldSetAsync(RedisKey state, string field, string reason, LeaseFence? fence = null)
    {
        var protect = field == StateFields.HoldAuto;
        var reply = await EvaluateAsync(HoldSetScript, KeysOf(state, fence), [field, reason, fence?.Token ?? string.Empty, protect ? StateFields.ContractHoldPrefix : string.Empty]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(() => TrySetHoldAsync(state, field, reason, fence, protect)).ConfigureAwait(false);
    }

    /// <summary>Deletes hold fields from an existing state hash; with a fence, only for the holder of the lease.</summary>
    /// <returns>1 when the hash exists; 0 when there is none; <see cref="LeaseNotHeld"/> when the lease is not the caller's.</returns>
    public async Task<long> HoldClearAsync(RedisKey state, LeaseFence? fence, params string[] fields) =>
        (await HoldClearAsync(state, fence, protect: false, fields).ConfigureAwait(false)).Code;

    public async Task<long> HoldClearAutomaticAsync(RedisKey state, LeaseFence? fence) =>
        (await HoldClearAsync(state, fence, protect: true, [StateFields.HoldAuto]).ConfigureAwait(false)).Code;

    /// <returns><see cref="LeaseAcquired"/>, <see cref="LeaseRenewed"/> or <see cref="LeaseHeldByAnother"/>.</returns>
    public async Task<long> LeaseAsync(RedisKey lease, string token, long ttlMilliseconds)
    {
        var reply = await EvaluateAsync(LeaseScript, [lease], [token, ttlMilliseconds]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(async () =>
        {
            var held = await _db.StringGetAsync(lease, Master).ConfigureAwait(false);
            if (!held.IsNull && held != token)
            {
                return LeaseHeldByAnother;
            }

            var transaction = _db.CreateTransaction();
            var queued = new List<Task>();
            transaction.AddCondition(held.IsNull ? Condition.KeyNotExists(lease) : Condition.StringEqual(lease, token));
            queued.Add(transaction.StringSetAsync(lease, token, TimeSpan.FromMilliseconds(ttlMilliseconds), When.Always, Master));
            if (!await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
            {
                return null;
            }

            return held.IsNull ? LeaseAcquired : LeaseRenewed;
        }).ConfigureAwait(false);
    }

    /// <summary>Extends the lease only while <paramref name="token"/> still holds it; a lease that expired is never taken again.</summary>
    public async Task<bool> LeaseRenewAsync(RedisKey lease, string token, long ttlMilliseconds)
    {
        var reply = await EvaluateAsync(LeaseRenewScript, [lease], [token, ttlMilliseconds]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == 1;
        }

        return await WatchedAsync(async () =>
        {
            if (await _db.StringGetAsync(lease, Master).ConfigureAwait(false) != token)
            {
                return ExpectationFailed;
            }

            var transaction = _db.CreateTransaction();
            var queued = new List<Task>();
            transaction.AddCondition(Condition.StringEqual(lease, token));
            queued.Add(transaction.KeyExpireAsync(lease, TimeSpan.FromMilliseconds(ttlMilliseconds), Master));
            return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? Written : null;
        }).ConfigureAwait(false) == Written;
    }

    public async Task<bool> LeaseReleaseAsync(RedisKey lease, string token)
    {
        var reply = await EvaluateAsync(LeaseReleaseScript, [lease], [token]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == 1;
        }

        return await WatchedAsync(async () =>
        {
            if (await _db.StringGetAsync(lease, Master).ConfigureAwait(false) != token)
            {
                return ExpectationFailed;
            }

            var transaction = _db.CreateTransaction();
            var queued = new List<Task>();
            transaction.AddCondition(Condition.StringEqual(lease, token));
            queued.Add(transaction.KeyDeleteAsync(lease, Master));
            return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? Written : null;
        }).ConfigureAwait(false) == Written;
    }

    internal async Task<ContractResumeResult> ResumeHoldAsync(RedisKey state, string[] fields)
    {
        var (code, pending) = await HoldClearAsync(state, null, protect: false, fields).ConfigureAwait(false);
        if (code == Written)
        {
            return new ContractResumeResult(true, pending);
        }

        if (code == PendingRecoveryHold)
        {
            return new ContractResumeResult(false, [], "The operator hold must stay until recovery is published.");
        }

        return new ContractResumeResult(false, pending, pending.Length > 0 ? ContractResumeResult.PendingDetail : "The move group has no state.");
    }

    internal async Task<long> HoldBrokenContractAsync(RedisKey state, string reason, string pending, RedisValue key, string? revision = null)
    {
        var reply = await EvaluateAsync(HoldBrokenContractScript, [state], [StateFields.HoldAuto, reason, pending, key, StateFields.ContractRevision, revision ?? "0"]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(async () =>
        {
            if (!await _db.KeyExistsAsync(state, Master).ConfigureAwait(false))
            {
                return ExpectationFailed;
            }

            var transaction = _db.CreateTransaction();
            transaction.AddCondition(Condition.KeyExists(state));
            if (revision is not null)
            {
                var existing = await _db.HashGetAsync(state, StateFields.ContractRevision, Master).ConfigureAwait(false);
                if ((existing.ToString() ?? string.Empty) != revision)
                {
                    return IdentityMismatch;
                }

                transaction.AddCondition(Condition.HashEqual(state, StateFields.ContractRevision, existing));
            }

            HashEntry[] fields = pending.Length == 0
                ? [new(StateFields.HoldAuto, reason)]
                : [new(StateFields.HoldAuto, reason), new(pending, key)];
            var write = transaction.HashSetAsync(state, fields, Master);
            return await ExecuteAllAsync(transaction, [write]).ConfigureAwait(false) ? Written : null;
        }).ConfigureAwait(false);
    }

    private async Task<long?> TrySetHoldAsync(RedisKey state, string field, string reason, LeaseFence? fence, bool protect)
    {
        if (fence is not null && !await HoldsFenceAsync(fence).ConfigureAwait(false))
        {
            return LeaseNotHeld;
        }

        if (!await _db.KeyExistsAsync(state, Master).ConfigureAwait(false))
        {
            return ExpectationFailed;
        }

        var transaction = _db.CreateTransaction();
        AddFence(transaction, fence);
        transaction.AddCondition(Condition.KeyExists(state));
        if (field == StateFields.HoldOp && !await WatchOperatorHoldAsync(transaction, state).ConfigureAwait(false))
        {
            return PendingRecoveryHold;
        }

        if (protect && !await ProtectContractHoldAsync(transaction, state).ConfigureAwait(false))
        {
            return ExpectationFailed;
        }

        var write = transaction.HashSetAsync(state, field, reason, When.Always, Master);
        return await ExecuteAllAsync(transaction, [write]).ConfigureAwait(false) ? Written : null;
    }

    private async Task<(long Code, string[] Pending)> HoldClearAsync(RedisKey state, LeaseFence? fence, bool protect, string[] fields)
    {
        var prefix = protect ? StateFields.ContractHoldPrefix : string.Empty;
        var inspectPending = !protect && fields.Contains(StateFields.HoldAuto, StringComparer.Ordinal);
        var pendingPrefix = inspectPending ? StateFields.ContractPendingPrefix : string.Empty;
        var clearingOperator = fields.Contains(StateFields.HoldOp, StringComparer.Ordinal);
        RedisValue[] arguments = [fence?.Token ?? string.Empty, prefix, pendingPrefix, clearingOperator ? "1" : "0", .. fields.Select(f => (RedisValue)f)];
        var reply = await EvaluateAsync(HoldClearScript, KeysOf(state, fence), arguments).ConfigureAwait(false);
        if (reply is not null)
        {
            if (reply.Resp2Type == ResultType.Array)
            {
                var pending = ((RedisResult[]?)reply)!;
                return (ExpectationFailed, pending.Select(key => key.ToString()).Order(StringComparer.Ordinal).ToArray());
            }

            return ((long)reply, []);
        }

        return await WatchedOfAsync(() => TryHoldClearAsync(state, fence, protect, inspectPending, fields)).ConfigureAwait(false);
    }

    private async Task<(long Code, string[] Pending)?> TryHoldClearAsync(RedisKey state, LeaseFence? fence, bool protect, bool inspectPending, string[] fields)
    {
        if (fence is not null && !await HoldsFenceAsync(fence).ConfigureAwait(false))
        {
            return (LeaseNotHeld, []);
        }

        if (!await _db.KeyExistsAsync(state, Master).ConfigureAwait(false))
        {
            return (ExpectationFailed, []);
        }

        var transaction = _db.CreateTransaction();
        var queued = new List<Task>();
        AddFence(transaction, fence);
        transaction.AddCondition(Condition.KeyExists(state));
        if (fields.Contains(StateFields.HoldOp, StringComparer.Ordinal) &&
            !await WatchOperatorHoldAsync(transaction, state).ConfigureAwait(false))
        {
            return (PendingRecoveryHold, []);
        }

        if (protect && !await ProtectContractHoldAsync(transaction, state).ConfigureAwait(false))
        {
            return (ExpectationFailed, []);
        }

        if (inspectPending && await WatchStateWithoutPendingAsync(transaction, state).ConfigureAwait(false) is { Length: > 0 } pending)
        {
            return (ExpectationFailed, pending);
        }

        queued.Add(transaction.HashDeleteAsync(state, [.. fields.Select(f => (RedisValue)f)], Master));
        return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) ? (Written, []) : null;
    }

    private async Task<bool> WatchOperatorHoldAsync(ITransaction transaction, RedisKey state)
    {
        RedisValue[] fields = [StateFields.Durable, StateFields.Id, StateFields.RecoveryHoldIdentity, InstanceWitness.RepairIdentity];
        var held = await _db.HashGetAsync(state, fields, Master).ConfigureAwait(false);
        if (held[0] != "1" && !held[1].IsNull && (held[1] == held[2] || held[1] == held[3]))
        {
            return false;
        }

        for (var index = 0; index < fields.Length; index++)
        {
            transaction.AddCondition(Condition.HashEqual(state, fields[index], held[index]));
        }

        return true;
    }

    private async Task<string[]> WatchStateWithoutPendingAsync(ITransaction transaction, RedisKey state)
    {
        var snapshot = await _db.HashGetAllAsync(state, Master).ConfigureAwait(false);
        var pending = snapshot.Where(entry => entry.Name.ToString().StartsWith(StateFields.ContractPendingPrefix, StringComparison.Ordinal))
            .Select(entry => entry.Value.ToString()).Order(StringComparer.Ordinal).ToArray();
        if (pending.Length > 0)
        {
            return pending;
        }

        // A pending field can be inserted before WATCH starts, even if a different field is removed at the same time.
        transaction.AddCondition(Condition.HashLengthEqual(state, snapshot.Length));
        foreach (var entry in snapshot)
        {
            transaction.AddCondition(Condition.HashEqual(state, entry.Name, entry.Value));
        }

        return [];
    }

    private async Task<bool> ProtectContractHoldAsync(ITransaction transaction, RedisKey state)
    {
        var reason = await _db.HashGetAsync(state, StateFields.HoldAuto, Master).ConfigureAwait(false);
        if (((string?)reason)?.StartsWith(StateFields.ContractHoldPrefix, StringComparison.Ordinal) == true)
        {
            return false;
        }

        transaction.AddCondition(Condition.HashEqual(state, StateFields.HoldAuto, reason));
        return true;
    }
}
