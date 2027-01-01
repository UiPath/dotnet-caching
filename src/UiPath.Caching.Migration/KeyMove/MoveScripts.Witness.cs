namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    // Keep every proof during the two-copy window. Once full, refuse additions instead of pruning.
    internal const int WitnessTokenLimit = 4096;

    /// <summary>A watched write that aborted while every condition held: a watched key changed under it, so its result is unknown. Never a script reply.</summary>
    internal const long WatchAborted = long.MinValue + 1;

    /// <summary>The witness set has no room for the tokens, which are not in it: no proof, and nothing that was there is gone.</summary>
    internal const long WitnessesFull = -26;

    // A summary is one flat list, as nested arrays cost the server time: the checkpoint sets come last, after the size of the first one.
    // A digest field that is missing is false, which keeps its place in the list as a null.
    internal const string SampleWitnessScript = InstanceHashBlob.Lua + """
        local identity = redis.call('HGET', KEYS[1], 'id')
        if identity ~= ARGV[1] then return false end
        local value = false
        if ARGV[2] == '1' then value = redis.call('GET', KEYS[2]) elseif ARGV[2] == 'h' then value = hash_blob(KEYS[2]) end
        local tokens, peers = redis.call('SMEMBERS', KEYS[7]), redis.call('SMEMBERS', KEYS[8])
        if ARGV[3] == '1' then return {identity, value, redis.call('SMEMBERS', KEYS[3]), redis.call('SMEMBERS', KEYS[4]), tokens, peers} end
        local token_digest, peer_digest = redis.call('HMGET', KEYS[5], 'n', 's'), redis.call('HMGET', KEYS[6], 'n', 's')
        local summary = {identity, value, redis.call('SCARD', KEYS[3]), redis.call('SCARD', KEYS[4]), token_digest[1], token_digest[2], peer_digest[1], peer_digest[2], #tokens}
        for i = 1, #tokens do summary[#summary + 1] = tokens[i] end
        for i = 1, #peers do summary[#summary + 1] = peers[i] end
        return summary
        """;

    // A set's digest holds its size and the sum of a 40-bit hash per member, so two sets of equal size and sum are equal for a read's purposes.
    // A write that the scripts do not see deletes the digest, and a missing digest over a non-empty set is never trusted.
    // The hash is read in two halves: Redis on Windows, which Azure Cache for Redis runs, reads at most 32 bits with a base of 16.
    internal const string WitnessDigestLua = """
        local function member_hash(token)
            local hex = redis.sha1hex(token)
            return string.format('%.0f', tonumber(string.sub(hex, 1, 5), 16) * 1048576 + tonumber(string.sub(hex, 6, 10), 16))
        end
        local function track_added(call, set, digest, token)
            if call('SCARD', set) == 1 then
                call('HSET', digest, 'n', 1, 's', member_hash(token))
            elseif call('HEXISTS', digest, 'n') == 1 then
                call('HINCRBY', digest, 'n', 1)
                call('HINCRBY', digest, 's', member_hash(token))
            end
        end
        local function rebuild_digest(set, digest)
            local n, s = 0, 0
            for _, token in ipairs(redis.call('SMEMBERS', set)) do n = n + 1; s = s + tonumber(member_hash(token)) end
            redis.call('HSET', digest, 'n', n, 's', string.format('%.0f', s))
        end
        """ + "\n";

    // The control field a completed settle pass leaves; a gate counts the control as the group's own record, so it adds nothing to a start.
    private const string SettledField = "wsd";

    private const string WitnessScript = ControlLiveLua + WitnessDigestLua + """
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control == 'changed' then return -1 end
        local limit = tonumber(ARGV[3])
        local size = redis.call('SCARD', KEYS[2])
        if size + #ARGV - 3 > limit then
            local added = 0
            for i = 4, #ARGV do added = added + 1 - redis.call('SISMEMBER', KEYS[2], ARGV[i]) end
            if added > 0 and size + added > limit then return -26 end
        end
        if #KEYS >= 3 then redis.call('SADD', KEYS[3], ARGV[2]) end
        for i = 4, #ARGV do
            if redis.call('SADD', KEYS[2], ARGV[i]) == 1 and KEYS[4] then track_added(redis.call, KEYS[2], KEYS[4], ARGV[i]) end
        end
        return 1
        """;

    private const string CheckWitnessTokenScript = ControlLiveLua + """
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control == 'changed' then return -1 end
        local present = redis.call('SISMEMBER', KEYS[2], ARGV[2])
        if present == 1 and KEYS[3] then redis.call('SADD', KEYS[3], ARGV[2]) end
        return present
        """;

    private const string ReadCheckpointScript = """
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] or (ARGV[2] == '1' and redis.call('HGET', KEYS[1], 'dur') ~= '1') then return false end
        return {redis.call('SMEMBERS', KEYS[2]), redis.call('SMEMBERS', KEYS[3])}
        """;

    private const string RepairWitnessLua = ControlLiveLua + WitnessDigestLua + """
        local function apply_repair(KEYS, ARGV)
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control ~= 'live' or
            redis.call('HGET', KEYS[1], 'ep') ~= ARGV[2] or redis.call('HGET', KEYS[1], 'dur') ~= '1' then return 0 end
        if redis.call('GET', KEYS[2]) == ARGV[1] then return 1 end
        local retired = {}
        local rewritten = false
        for _, token in ipairs(redis.call('SMEMBERS', KEYS[3])) do
            if string.sub(token, 1, #ARGV[3]) == ARGV[3] then rewritten = true else retired[#retired + 1] = token end
        end
        -- An effect under the new identity has already rewritten the key, so only the earlier proofs are retired.
        if rewritten then
            for _, token in ipairs(retired) do redis.call('SREM', KEYS[3], token) end
        else
            redis.call('DEL', unpack(KEYS, 3))
        end
        redis.call('SADD', KEYS[3], ARGV[4])
        if KEYS[7] then rebuild_digest(KEYS[3], KEYS[7]) end
        redis.call('SET', KEYS[2], ARGV[1])
        return 1
        end
        """ + "\n";

    private const string RepairWitnessScript = RepairWitnessLua + "return apply_repair(KEYS, ARGV)";

    private const string RepairWitnessBatchScript = RepairWitnessLua + """
        -- repair witness slot batch
        for i = 2, #KEYS, 6 do
            local applied = apply_repair({KEYS[1], unpack(KEYS, i, i + 5)}, ARGV)
            if applied ~= 1 then return applied end
        end
        return 1
        """;

    private const string RetireWitnessScript = ControlLiveLua + """
        -- retire witness
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control ~= 'live' then return 0 end
        redis.call('DEL', unpack(KEYS, 3))
        redis.call('SREM', KEYS[2], ARGV[2])
        return 1
        """;

    private const string RetireWitnessBatchScript = ControlLiveLua + """
        -- retire witness batch
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control ~= 'live' then return 0 end
        redis.call('DEL', unpack(KEYS, 3))
        redis.call('SREM', KEYS[2], unpack(ARGV, 2))
        return 1
        """;

    private const string MarkSettledScript = ControlLiveLua + $$"""
        -- mark settled
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control ~= 'live' then return 0 end
        redis.call('HSET', KEYS[1], '{{SettledField}}', ARGV[1])
        return 1
        """;

    private const string RetireCheckpointScript = ControlLiveLua + """
        -- retire checkpoint
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control ~= 'live' then return 0 end
        if ARGV[2] == '1' then redis.call('SET', KEYS[3], ARGV[1]) end
        redis.call('DEL', KEYS[2])
        return 1
        """;

    private const string ReplaceRepairWitnessesScript = ControlLiveLua + WitnessDigestLua + """
        -- replace repair witnesses
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control ~= 'live' or
            redis.call('HGET', KEYS[1], 'ep') ~= ARGV[2] or redis.call('HGET', KEYS[1], 'dur') ~= '1' then return 0 end
        local receipt = redis.call('GET', KEYS[3])
        local retired = {}
        local count = 0
        local holdsReplacement = false
        for _, token in ipairs(redis.call('SMEMBERS', KEYS[2])) do
            if string.sub(token, 1, #ARGV[3]) == ARGV[3] then
                count = count + 1
                holdsReplacement = holdsReplacement or token == ARGV[4]
            else retired[#retired + 1] = token end
        end
        if not holdsReplacement and count >= tonumber(ARGV[5]) then return 0 end
        if #KEYS >= 4 then redis.call('SADD', KEYS[4], ARGV[6]) end
        if receipt == ARGV[1] and holdsReplacement and #retired == 0 then return 1 end
        redis.call('SADD', KEYS[2], ARGV[4])
        for _, token in ipairs(retired) do redis.call('SREM', KEYS[2], token) end
        if KEYS[5] then rebuild_digest(KEYS[2], KEYS[5]) end
        redis.call('SET', KEYS[3], ARGV[1])
        return 1
        """;

    private static readonly RedisValue[] DigestFields = ["n", "s"];

    internal static void RequireIndexName(WitnessIndex? index)
    {
        if (index is { Member.IsNullOrEmpty: true })
        {
            throw new ArgumentException("A witness index entry needs the name of the key it indexes.", nameof(index));
        }
    }

    /// <summary>The refusal of a watched witness write, read from its conditions alone, and whether the set was at capacity.</summary>
    internal static (long Code, bool AtCapacity) WitnessRefusal(bool identity, bool unfenced, bool held, bool? room)
    {
        if (!unfenced)
        {
            return (ExitFenced, false);
        }

        if (!identity)
        {
            return (IdentityMismatch, false);
        }

        if (!held)
        {
            return (ExpectationFailed, room == false);
        }

        return room == false ? (WitnessesFull, true) : (WatchAborted, false);
    }

    /// <summary>Samples one copy; a summary sample reads sizes and digests instead of the member sets, which a full sample returns. The checkpoint sets are always read in full.</summary>
    internal async Task<WitnessSample?> SampleWitnessAsync(InstanceWitnessKeys keys, string id, WitnessData data, bool full = true)
    {
        var local = keys.Key;
        var checkpoints = keys.Checkpoints;
        var reply = await EvaluateAsync(
            SampleWitnessScript,
            [local.Effect.Control, local.Effect.Data, local.Effect.Tokens, local.PeerWitnesses, local.TokenDigest, local.PeerDigest, checkpoints.Tokens, checkpoints.PeerWitnesses],
            [id, DataLetter(data), full ? "1" : "0"]).ConfigureAwait(false);
        if (reply is null)
        {
            return await SampleWitnessWatchedAsync(local, checkpoints, id, data, full).ConfigureAwait(false);
        }

        if (reply.IsNull || (RedisResult[]?)reply is not { } parts)
        {
            return null;
        }

        return full
            ? new WitnessSample((RedisValue)parts[0], (RedisValue)parts[1], ReadWitnessSets(parts, 2), ReadWitnessSets(parts, 4))
            : new WitnessSample((RedisValue)parts[0], (RedisValue)parts[1], default, ReadSummaryCheckpoints(parts), ReadWitnessSummary(parts));
    }

    internal async Task<bool> WriteWitnessAsync(RedisKey control, RedisKey witnesses, string id, RedisValue[] tokens, WitnessIndex? index = null) =>
        await WriteWitnessResultAsync(control, witnesses, id, tokens, index).ConfigureAwait(false) == Written;

    internal async Task<long> WriteWitnessResultAsync(RedisKey control, RedisKey witnesses, string id, RedisValue[] tokens, WitnessIndex? index = null)
    {
        RequireIndexName(index);
        tokens = tokens.Length > 1 ? [.. tokens.Distinct()] : tokens;
        RedisKey[] keys = [control, witnesses, .. IndexKeys(index)];
        var reply = await EvaluateAsync(WitnessScript, keys, [id, index?.Member ?? RedisValue.EmptyString, WitnessTokenLimit, .. tokens]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        var (code, atCapacity) = await TryWriteWitnessAsync(control, witnesses, id, tokens, index, []).ConfigureAwait(false);
        if (!atCapacity)
        {
            return code;
        }

        // A replay at capacity can still prove its tokens. WATCH their membership in the retry.
        var existing = (await _db.SetMembersAsync(witnesses, Master).ConfigureAwait(false)).ToHashSet();
        return (await TryWriteWitnessAsync(control, witnesses, id, tokens, index, [.. tokens.Where(existing.Contains)]).ConfigureAwait(false)).Code;
    }

    internal async IAsyncEnumerable<RedisValue> ScanWitnessKeysAsync(RedisKey index, [EnumeratorCancellation] CancellationToken cancellationToken, int pageSize = 128)
    {
        await using var entries = _db.SetScanAsync(index, pageSize: pageSize, flags: Master).GetAsyncEnumerator(cancellationToken);
        while (true)
        {
            bool next;
            try
            {
                next = await entries.MoveNextAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (RedisUtils.IsServerRefusal(ex))
            {
                break;
            }

            if (!next)
            {
                yield break;
            }

            yield return entries.Current;
        }

        foreach (var member in await _db.SetMembersAsync(index, Master).WaitAsync(cancellationToken).ConfigureAwait(false))
        {
            yield return member;
        }
    }

    internal async Task<bool?> CheckWitnessTokenAsync(RedisKey control, RedisKey tokens, string id, RedisValue token, RedisKey proven = default) =>
        await CheckWitnessTokenResultAsync(control, tokens, id, token, proven).ConfigureAwait(false) switch
        {
            Written => true,
            IdentityMismatch or ExitFenced => null,
            _ => false,
        };

    internal async Task<long> CheckWitnessTokenResultAsync(RedisKey control, RedisKey tokens, string id, RedisValue token, RedisKey proven = default)
    {
        RedisKey[] keys = proven == default(RedisKey) ? [control, tokens] : [control, tokens, proven];
        var reply = await EvaluateAsync(CheckWitnessTokenScript, keys, [id, token]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        if (proven != default(RedisKey) && await ProveWatchedAsync(control, tokens, proven, id, token).ConfigureAwait(false))
        {
            return Written;
        }

        var transaction = _db.CreateTransaction();
        var identity = transaction.HashGetAsync(control, ExitGuardFields, Master);
        var present = transaction.SetContainsAsync(tokens, token, Master);
        if (!await ExecuteAllAsync(transaction, [identity, present]).ConfigureAwait(false))
        {
            return IdentityMismatch;
        }

        var status = WatchedExitGuard(identity.Result, id);
        return status == Written && !present.Result ? ExpectationFailed : status;
    }

    internal async Task<WitnessSets?> ReadCheckpointAsync(CheckpointKeys keys, string id, bool requireCommitted = true)
    {
        var reply = await EvaluateAsync(ReadCheckpointScript, [keys.Control, keys.Tokens, keys.PeerWitnesses], [id, requireCommitted ? "1" : "0"]).ConfigureAwait(false);
        if (reply is not null)
        {
            return !reply.IsNull && (RedisResult[]?)reply is { } parts ? ReadWitnessSets(parts, 0) : null;
        }

        var transaction = _db.CreateTransaction();
        var identity = transaction.HashGetAsync(keys.Control, [StateFields.Id, StateFields.Durable], Master);
        var tokens = transaction.SetMembersAsync(keys.Tokens, Master);
        var peer = transaction.SetMembersAsync(keys.PeerWitnesses, Master);
        if (!await ExecuteAllAsync(transaction, [identity, tokens, peer]).ConfigureAwait(false) ||
            await identity.ConfigureAwait(false) is not [var held, var durable] || held != id || (requireCommitted && durable != "1"))
        {
            return null;
        }

        return new WitnessSets(await tokens.ConfigureAwait(false), await peer.ConfigureAwait(false));
    }

    internal async Task<bool> ApplyWitnessRepairAsync(
        RedisKey control, RedisKey receipt, StateRecord state, string tokenPrefix, RedisKey[] remove, RedisValue replacement, RedisKey? digest = null)
    {
        RedisKey[] keys = digest is { } tokenDigest ? [control, receipt, .. remove, tokenDigest] : [control, receipt, .. remove];
        var reply = await EvaluateAsync(RepairWitnessScript, keys, [state.Id, state.Ep, tokenPrefix, replacement]).ConfigureAwait(false);
        return reply is not null
            ? (long)reply == Written
            : await WatchedOfAsync<bool>(() => TryWitnessRepairAsync(control, receipt, state, tokenPrefix, remove, replacement, digest)).ConfigureAwait(false);
    }

    internal async Task<bool> ApplyKeyRepairBatchAsync(
        RedisKey control, StateRecord state, string tokenPrefix, RedisValue replacement, WitnessRepairFlush[] batch)
    {
        var keys = new List<RedisKey>(1 + 6 * batch.Length) { control };
        foreach (var item in batch)
        {
            keys.Add(item.Receipt);
            keys.AddRange(item.Remove);
            keys.Add(item.Digest);
        }

        var reply = await EvaluateAsync(RepairWitnessBatchScript, [.. keys], [state.Id, state.Ep, tokenPrefix, replacement]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == Written;
        }

        var writes = batch.Select(item => WatchedOfAsync<bool>(() => TryWitnessRepairAsync(control, item.Receipt, state, tokenPrefix, item.Remove, replacement, item.Digest)));
        return Array.IndexOf(await Task.WhenAll(writes).ConfigureAwait(false), false) < 0;
    }

    internal async Task<bool> ReplaceRepairWitnessesAsync(
        RedisKey control, RedisKey witnesses, RedisKey receipt, StateRecord state, string tokenPrefix, RedisValue replacement, WitnessIndex? index = null)
    {
        RedisKey[] keys = [control, witnesses, receipt, .. IndexKeys(index)];
        var reply = await EvaluateAsync(ReplaceRepairWitnessesScript, keys, [state.Id, state.Ep, tokenPrefix, replacement, WitnessTokenLimit + 1, index?.Member ?? RedisValue.EmptyString]).ConfigureAwait(false);
        return reply is not null
            ? (long)reply == Written
            : await WatchedOfAsync<bool>(() => TryReplaceRepairWitnessesAsync(control, witnesses, receipt, state, tokenPrefix, replacement, index)).ConfigureAwait(false);
    }

    /// <summary>Deletes one side's evidence of a key and its index entry, while the control identity still holds.</summary>
    internal async Task<bool> RetireWitnessAsync(RedisKey control, WitnessIndex index, string id, RedisKey[] remove)
    {
        RequireIndexName(index);
        var reply = await EvaluateAsync(RetireWitnessScript, [control, index.Key, .. remove], [id, index.Member]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == Written;
        }

        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
        RequireUnfenced(transaction, control);
        return await ExecuteAllAsync(transaction, [transaction.KeyDeleteAsync(remove, Master), transaction.SetRemoveAsync(index.Key, index.Member, Master)]).ConfigureAwait(false);
    }

    /// <summary>Deletes one side's evidence and index entries for a batch of keys in one control slot, while the control identity still holds.</summary>
    internal async Task<bool> RetireWitnessBatchAsync(RedisKey control, RedisKey index, string id, RedisValue[] members, RedisKey[] remove)
    {
        if (members.Length == 0)
        {
            return true;
        }

        for (var i = 0; i < members.Length; i++)
        {
            if (members[i].IsNullOrEmpty)
            {
                throw new ArgumentException("A witness index entry needs the name of the key it indexes.", nameof(members));
            }
        }

        var reply = await EvaluateAsync(RetireWitnessBatchScript, [control, index, .. remove], [id, .. members]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == Written;
        }

        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
        RequireUnfenced(transaction, control);
        return await ExecuteAllAsync(transaction, [transaction.KeyDeleteAsync(remove, Master), transaction.SetRemoveAsync(index, members, Master)]).ConfigureAwait(false);
    }

    /// <summary>Deletes the peer-witness set and marks the checkpoint retired, or with <paramref name="tokens"/> deletes the token set.</summary>
    internal async Task<bool> RetireCheckpointAsync(CheckpointKeys keys, string id, bool tokens)
    {
        var set = tokens ? keys.Tokens : keys.PeerWitnesses;
        var reply = await EvaluateAsync(RetireCheckpointScript, [keys.Control, set, keys.Retired], [id, tokens ? "0" : "1"]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == Written;
        }

        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(keys.Control, StateFields.Id, id));
        RequireUnfenced(transaction, keys.Control);
        List<Task> queued = tokens ? [] : [transaction.StringSetAsync(keys.Retired, id, flags: Master)];
        queued.Add(transaction.KeyDeleteAsync(set, Master));
        return await ExecuteAllAsync(transaction, queued).ConfigureAwait(false);
    }

    /// <summary>Records on the control that a witness pass settled every key under <paramref name="id"/>.</summary>
    internal async Task<bool> MarkSettledAsync(RedisKey control, string id)
    {
        var reply = await EvaluateAsync(MarkSettledScript, [control], [id]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == Written;
        }

        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
        RequireUnfenced(transaction, control);
        return await ExecuteAllAsync(transaction, [transaction.HashSetAsync(control, SettledField, id, flags: Master)]).ConfigureAwait(false);
    }

    /// <summary>Whether a witness pass recorded on this control that it settled every key under <paramref name="id"/>.</summary>
    internal async Task<bool> SettledAsync(RedisKey control, string id) =>
        await _db.HashGetAsync(control, SettledField, Master).ConfigureAwait(false) == id;

    /// <summary>Whether retirement of this checkpoint began on this instance.</summary>
    internal async Task<bool> CheckpointRetiredAsync(CheckpointKeys keys, string id) =>
        await _db.StringGetAsync(keys.Retired, Master).ConfigureAwait(false) == id;

    private static RedisKey[] IndexKeys(WitnessIndex? index) => index switch
    {
        { Digest: { } digest } digested => [digested.Key, digest],
        { } indexed => [indexed.Key],
        _ => [],
    };

    private static WitnessSets ReadWitnessSets(RedisResult[] parts, int offset) =>
        new((RedisValue[]?)parts[offset] ?? [], (RedisValue[]?)parts[offset + 1] ?? []);

    private static WitnessDigest ParseDigest(RedisValue[]? fields) => fields is [var count, var sum] ? WitnessDigest.Parse(count, sum) : default;

    private static WitnessSummary ReadWitnessSummary(RedisResult[] parts) =>
        new(
            (long)parts[2],
            WitnessDigest.Parse((RedisValue)parts[4], (RedisValue)parts[5]),
            (long)parts[3],
            WitnessDigest.Parse((RedisValue)parts[6], (RedisValue)parts[7]));

    private static WitnessSets ReadSummaryCheckpoints(RedisResult[] parts)
    {
        const int CountAt = 8;
        var members = parts.AsSpan(CountAt + 1);
        var tokens = (int)parts[CountAt];
        return new WitnessSets(ReadMembers(members[..tokens]), ReadMembers(members[tokens..]));
    }

    private static RedisValue[] ReadMembers(ReadOnlySpan<RedisResult> parts)
    {
        if (parts.IsEmpty)
        {
            return [];
        }

        var members = new RedisValue[parts.Length];
        for (var i = 0; i < members.Length; i++)
        {
            members[i] = (RedisValue)parts[i];
        }

        return members;
    }

    // The proven token joins its set in the transaction that checks the identity and the token, so a key that changed or went away gets no proven set.
    private static string DataLetter(WitnessData data) => data switch
    {
        WitnessData.Value => "1",
        WitnessData.Hash => HashLetter,
        _ => "0",
    };

    private async Task<bool> ProveWatchedAsync(RedisKey control, RedisKey tokens, RedisKey proven, string id, RedisValue token)
    {
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
        RequireUnfenced(transaction, control);
        transaction.AddCondition(Condition.SetContains(tokens, token));
        return await ExecuteAllAsync(transaction, [transaction.SetAddAsync(proven, token, Master)]).ConfigureAwait(false);
    }

    private async Task<WitnessSample?> SampleWitnessWatchedAsync(InstanceKeyRecords local, CheckpointKeys checkpoints, string id, WitnessData data, bool full)
    {
        if (data == WitnessData.Hash)
        {
            throw new NotSupportedException(HashReadNeedsScripts);
        }

        var transaction = _db.CreateTransaction();
        var identity = transaction.HashGetAsync(local.Effect.Control, StateFields.Id, Master);
        var value = data == WitnessData.Value ? transaction.StringGetAsync(local.Effect.Data, Master) : Task.FromResult(RedisValue.Null);
        var tokens = full ? transaction.SetMembersAsync(local.Effect.Tokens, Master) : Task.FromResult(Array.Empty<RedisValue>());
        var peer = full ? transaction.SetMembersAsync(local.PeerWitnesses, Master) : Task.FromResult(Array.Empty<RedisValue>());
        var tokenCount = full ? Task.FromResult(0L) : transaction.SetLengthAsync(local.Effect.Tokens, Master);
        var peerCount = full ? Task.FromResult(0L) : transaction.SetLengthAsync(local.PeerWitnesses, Master);
        var tokenDigest = full ? Task.FromResult(Array.Empty<RedisValue>()) : transaction.HashGetAsync(local.TokenDigest, DigestFields, Master);
        var peerDigest = full ? Task.FromResult(Array.Empty<RedisValue>()) : transaction.HashGetAsync(local.PeerDigest, DigestFields, Master);
        var checkpointTokens = transaction.SetMembersAsync(checkpoints.Tokens, Master);
        var checkpointPeer = transaction.SetMembersAsync(checkpoints.PeerWitnesses, Master);
        if (!await ExecuteAllAsync(transaction, [identity, value, tokens, peer, tokenCount, peerCount, tokenDigest, peerDigest, checkpointTokens, checkpointPeer]).ConfigureAwait(false))
        {
            return null;
        }

        var held = await identity.ConfigureAwait(false);
        if (held != id)
        {
            return null;
        }

        var checkpointSets = new WitnessSets(await checkpointTokens.ConfigureAwait(false), await checkpointPeer.ConfigureAwait(false));
        return full
            ? new WitnessSample(held, await value.ConfigureAwait(false), new WitnessSets(await tokens.ConfigureAwait(false), await peer.ConfigureAwait(false)), checkpointSets)
            : new WitnessSample(
                held,
                await value.ConfigureAwait(false),
                default,
                checkpointSets,
                new WitnessSummary(
                    await tokenCount.ConfigureAwait(false),
                    ParseDigest(await tokenDigest.ConfigureAwait(false)),
                    await peerCount.ConfigureAwait(false),
                    ParseDigest(await peerDigest.ConfigureAwait(false))));
    }

    private async Task<(long Code, bool AtCapacity)> TryWriteWitnessAsync(
        RedisKey control, RedisKey witnesses, string id, RedisValue[] tokens, WitnessIndex? index, RedisValue[] existing)
    {
        var transaction = _db.CreateTransaction();
        var identity = transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
        var unfenced = RequireUnfenced(transaction, control);
        ConditionResult[] contains = existing.Length == 0 ? [] : new ConditionResult[existing.Length];
        for (var i = 0; i < existing.Length; i++)
        {
            contains[i] = transaction.AddCondition(Condition.SetContains(witnesses, existing[i]));
        }

        var additions = tokens.Length - existing.Length;
        var room = additions == 0 ? null : transaction.AddCondition(Condition.SetLengthLessThan(witnesses, WitnessTokenLimit - additions + 1));
        var metadata = QueueCheckedMetadata(transaction, null, index);
        var applied = await ExecuteAllAsync(transaction, [metadata, transaction.SetAddAsync(witnesses, tokens, Master)]).ConfigureAwait(false);
        if (applied)
        {
            return (Written, false);
        }

        return WitnessRefusal(identity.WasSatisfied, unfenced.WasSatisfied, Array.TrueForAll(contains, static held => held.WasSatisfied), room?.WasSatisfied);
    }

    private async Task<bool?> TryWitnessRepairAsync(
        RedisKey control, RedisKey receipt, StateRecord state, string tokenPrefix, RedisKey[] remove, RedisValue replacement, RedisKey? digest)
    {
        var tokens = await _db.SetMembersAsync(remove[0], Master).ConfigureAwait(false);
        var retired = tokens.Where(token => !token.ToString().StartsWith(tokenPrefix, StringComparison.Ordinal)).ToArray();
        var rewritten = retired.Length != tokens.Length;
        if (rewritten && await _db.StringGetAsync(receipt, Master).ConfigureAwait(false) == state.Id)
        {
            return await HoldsIdentityAsync(control, state.Id).ConfigureAwait(false);
        }

        var transaction = _db.CreateTransaction();
        var identity = transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, state.Id));
        var epoch = transaction.AddCondition(Condition.HashEqual(control, StateFields.Ep, state.Ep));
        var committed = transaction.AddCondition(Condition.HashEqual(control, StateFields.Durable, "1"));
        var unfenced = RequireUnfenced(transaction, control);
        var received = transaction.AddCondition(Condition.StringNotEqual(receipt, state.Id));
        transaction.AddCondition(Condition.SetLengthEqual(remove[0], tokens.Length));
        foreach (var token in tokens)
        {
            transaction.AddCondition(Condition.SetContains(remove[0], token));
        }

        Task delete;
        if (!rewritten)
        {
            delete = transaction.KeyDeleteAsync(remove, Master);
        }
        else if (retired.Length == 0)
        {
            delete = Task.CompletedTask;
        }
        else
        {
            delete = transaction.SetRemoveAsync(remove[0], retired, Master);
        }
        var tokenWrite = transaction.SetAddAsync(remove[0], replacement, flags: Master);
        var invalidate = digest is { } tokenDigest ? transaction.KeyDeleteAsync(tokenDigest, Master) : Task.CompletedTask;
        if (await ExecuteAllAsync(transaction, [delete, tokenWrite, invalidate, transaction.StringSetAsync(receipt, state.Id, flags: Master)]).ConfigureAwait(false))
        {
            return true;
        }

        if (!identity.WasSatisfied || !epoch.WasSatisfied || !committed.WasSatisfied || !unfenced.WasSatisfied)
        {
            return false;
        }

        return received.WasSatisfied ? null : await _db.StringGetAsync(receipt, Master).ConfigureAwait(false) == state.Id;
    }

    private async Task<bool?> TryReplaceRepairWitnessesAsync(
        RedisKey control, RedisKey witnesses, RedisKey receipt, StateRecord state, string tokenPrefix, RedisValue replacement, WitnessIndex? index)
    {
        var priorReceipt = await _db.StringGetAsync(receipt, Master).ConfigureAwait(false);
        var tokens = await _db.SetMembersAsync(witnesses, Master).ConfigureAwait(false);
        var retired = tokens.Where(token => !token.ToString().StartsWith(tokenPrefix, StringComparison.Ordinal)).ToArray();
        if (tokens.Length - retired.Length > WitnessTokenLimit && !tokens.Contains(replacement))
        {
            return false;
        }

        var transaction = _db.CreateTransaction();
        var identity = transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, state.Id));
        var epoch = transaction.AddCondition(Condition.HashEqual(control, StateFields.Ep, state.Ep));
        var committed = transaction.AddCondition(Condition.HashEqual(control, StateFields.Durable, "1"));
        var unfenced = RequireUnfenced(transaction, control);
        transaction.AddCondition(Condition.StringEqual(receipt, priorReceipt));
        transaction.AddCondition(Condition.SetLengthEqual(witnesses, tokens.Length));
        foreach (var token in tokens)
        {
            transaction.AddCondition(Condition.SetContains(witnesses, token));
        }

        var addition = transaction.SetAddAsync(witnesses, replacement, flags: Master);
        var removal = retired.Length == 0 ? Task.CompletedTask : transaction.SetRemoveAsync(witnesses, retired, Master);
        var metadata = QueueCheckedMetadata(transaction, null, index);
        if (await ExecuteAllAsync(transaction, [addition, removal, metadata, transaction.StringSetAsync(receipt, state.Id, flags: Master)]).ConfigureAwait(false))
        {
            return true;
        }

        return identity.WasSatisfied && epoch.WasSatisfied && committed.WasSatisfied && unfenced.WasSatisfied ? null : false;
    }

    internal readonly record struct WitnessRepairFlush(RedisKey Receipt, RedisKey[] Remove, RedisKey Digest);
}
