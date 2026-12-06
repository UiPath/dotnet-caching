using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    /// <summary>The longest replica wait a promotion step may ask for.</summary>
    internal const long MaxReplicaWaitMilliseconds = 1000;

    /// <summary>A watched publish of a value with a life needs PXAT, from Redis 6.2; an older server without scripts publishes nothing.</summary>
    internal const long ExpiryUnsupported = -13;

    private const string PublishDeadlineSuffix = ":publish-deadline:";
    private const string DeadlineLive = "1";
    private const string Present = "1";
    private const long AbsentLife = -2;

    // KEYS 1 control, 2 fence, 3 marker. ARGV 1 id, 2 nonce, 3 fence life, 4 '1' when a marker sends the unit to the cleanup.
    private const string InstanceCaptureScript = """
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return {-1} end
        if ARGV[4] == '1' then
          local marker = redis.call('GET', KEYS[3])
          if marker then return {-4, marker} end
        end
        local fence = redis.call('GET', KEYS[2]) or ARGV[2]
        redis.call('SET', KEYS[2], fence, 'PX', ARGV[3])
        local t = redis.call('TIME')
        return {0, fence, string.format('%.0f', t[1] * 1000 + math.floor(t[2] / 1000))}
        """;

    // KEYS 1 control, 2 data, 3 fence, 4 marker, then the evidence sets the caller compares. ARGV 1 id, 2 the letters of the fields to read (v l f m),
    // or e for the presence of the value without the value.
    private const string InstanceSnapshotScript = """
        local identity = redis.call('HGET', KEYS[1], 'id')
        if identity ~= ARGV[1] then return false end
        local function wants(field) return string.find(ARGV[2], field, 1, true) ~= nil end
        local value = wants('v') and redis.call('GET', KEYS[2]) or (wants('e') and redis.call('EXISTS', KEYS[2]) == 1 and '1')
        local reply = {identity, value, wants('l') and redis.call('PTTL', KEYS[2]) or -2,
          wants('f') and redis.call('GET', KEYS[3]), wants('m') and redis.call('GET', KEYS[4])}
        for i = 5, #KEYS do reply[#reply + 1] = redis.call('SMEMBERS', KEYS[i]) end
        return reply
        """;

    // KEYS 1 control, 2 fence, 3 data, 4 tokens, then the witness index and the token digest.
    // ARGV 1 id, 2 captured fence, 3 'nx' or 'set', 4 value, 5 life or -1, 6 capture time, 7 new fence, 8 fence life, 9 token, 10 index member, 11 token limit,
    // 12 '1' when the server takes PXAT. The PX form, before 6.2, measures the life left from TIME within the same script.
    private const string InstancePublishScript = WitnessDigestLua + """
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return -1 end
        if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
        if ARGV[3] == 'nx' and redis.call('EXISTS', KEYS[3]) == 1 then return 2 end
        if redis.call('SCARD', KEYS[4]) >= tonumber(ARGV[11]) then return -6 end
        if ARGV[5] == '-1' then
          redis.call('SET', KEYS[3], ARGV[4])
        else
          local t = redis.call('TIME')
          local deadline = tonumber(ARGV[6]) + tonumber(ARGV[5])
          local left = deadline - (t[1] * 1000 + math.floor(t[2] / 1000))
          if left < 1 then return -3 end
          if ARGV[12] == '1' then
            redis.call('SET', KEYS[3], ARGV[4], 'PXAT', string.format('%.0f', deadline))
          else
            redis.call('SET', KEYS[3], ARGV[4], 'PX', string.format('%.0f', left))
          end
        end
        redis.call('SET', KEYS[2], ARGV[7], 'PX', ARGV[8])
        redis.call('SADD', KEYS[4], ARGV[9])
        redis.call('PERSIST', KEYS[4])
        if KEYS[5] then
          redis.call('SADD', KEYS[5], ARGV[10])
          if KEYS[6] then track_added(redis.call, KEYS[4], KEYS[6], ARGV[9]) end
        end
        return 1
        """;

    // KEYS 1 control, 2 marker. ARGV 1 id, 2 the marker the unit captured.
    private const string InstanceUnmarkScript = """
        if redis.call('HGET', KEYS[1], 'id') ~= ARGV[1] then return -1 end
        if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
        redis.call('DEL', KEYS[2])
        return 1
        """;

    private static readonly Version AbsoluteExpiryMinimum = new(6, 2);

    // SET with PXAT, from Redis 6.2.
    private bool AbsoluteExpiry => _serverVersion is { } version && version >= AbsoluteExpiryMinimum;

    /// <summary>CAP of an instance move: the fence in force, created from <paramref name="nonce"/> when absent, and the clock of the server that will publish.</summary>
    /// <param name="checkMarker">Forward only: a marker answers <see cref="LiveSupersession"/> with its value before any fence is taken.</param>
    internal async Task<InstanceCapture> InstanceCaptureAsync(CheckedMoveKeys keys, string id, string nonce, long fenceTtlMilliseconds, bool checkMarker)
    {
        var reply = await EvaluateAsync(InstanceCaptureScript, [keys.Control, keys.Fence, keys.Marker], [id, nonce, fenceTtlMilliseconds, checkMarker ? "1" : "0"]).ConfigureAwait(false);
        if (reply is not null)
        {
            var parts = (RedisResult[]?)reply ?? [];
            return (long)parts[0] switch
            {
                0 => new InstanceCapture(0, (RedisValue)parts[1], RedisValue.Null, (long)parts[2]),
                LiveSupersession => new InstanceCapture(LiveSupersession, RedisValue.Null, (RedisValue)parts[1], 0),
                _ => new InstanceCapture(IdentityMismatch, RedisValue.Null, RedisValue.Null, 0),
            };
        }

        // One guarded transaction, as the script: the identity and the marker are checked before the fence is taken.
        for (var attempt = 0; attempt < MaxWatchAborts; attempt++)
        {
            var transaction = _db.CreateTransaction();
            transaction.AddCondition(Condition.HashEqual(keys.Control, StateFields.Id, id));
            if (checkMarker)
            {
                transaction.AddCondition(Condition.KeyNotExists(keys.Marker));
            }

            // The fence in force keeps its value and takes a new life in one SET; a fence that changes before EXEC aborts the attempt.
            var held = await _db.StringGetAsync(keys.Fence, Master).ConfigureAwait(false);
            transaction.AddCondition(held.IsNull ? Condition.KeyNotExists(keys.Fence) : Condition.StringEqual(keys.Fence, held));
            var fence = held.IsNull ? (RedisValue)nonce : held;
            var set = transaction.StringSetAsync(keys.Fence, fence, TimeSpan.FromMilliseconds(fenceTtlMilliseconds), When.Always, Master);
            if (await ExecuteAllAsync(transaction, [set]).ConfigureAwait(false))
            {
                return new InstanceCapture(0, fence, RedisValue.Null, await ServerTimeAsync(keys.Data).ConfigureAwait(false));
            }

            if (await CaptureRefusalAsync(keys, id, checkMarker).ConfigureAwait(false) is { } refused)
            {
                return refused;
            }
        }

        throw new RedisException($"The capture of '{keys.Data}' aborted {MaxWatchAborts} times while its conditions held; the capture is refused.");
    }

    /// <summary>SNAP: the fields and evidence sets <paramref name="read"/> names, in one atomic read under the control identity; null when the identity refuses.</summary>
    /// <remarks>A field not read is null, and a life not read is -2. With <see cref="InstanceRead.Presence"/> alone the value is "1" when present.</remarks>
    internal async Task<InstanceSnapshot?> InstanceSnapshotAsync(InstanceWitnessKeys keys, string id, InstanceRead read)
    {
        var local = keys.Key;
        var effect = local.Effect;
        RedisKey[] sets = [];
        if (read.HasFlag(InstanceRead.Witnesses))
        {
            sets = [effect.Tokens, local.PeerWitnesses, keys.Checkpoints.Tokens, keys.Checkpoints.PeerWitnesses];
        }
        else if (read.HasFlag(InstanceRead.Tokens))
        {
            sets = [effect.Tokens, keys.Checkpoints.Tokens];
        }

        var fields = string.Concat(
            Letter(InstanceRead.Value, "v"), Letter(InstanceRead.Presence, "e"), Letter(InstanceRead.Life, "l"), Letter(InstanceRead.Fence, "f"), Letter(InstanceRead.Marker, "m"));
        var reply = await EvaluateAsync(InstanceSnapshotScript, [effect.Control, effect.Data, effect.Fence, effect.Marker, .. sets], [id, fields]).ConfigureAwait(false);
        if (reply is not null)
        {
            return reply.IsNull || (RedisResult[]?)reply is not { } parts
                ? null
                : ReadSnapshot((RedisValue)parts[0], (RedisValue)parts[1], (long)parts[2], (RedisValue)parts[3], (RedisValue)parts[4], [.. parts.Skip(5).Select(static part => (RedisValue[]?)part ?? [])]);
        }

        var transaction = _db.CreateTransaction();
        var identity = transaction.HashGetAsync(effect.Control, StateFields.Id, Master);
        var value = read.HasFlag(InstanceRead.Value) || !read.HasFlag(InstanceRead.Presence)
            ? Queue(InstanceRead.Value, () => transaction.StringGetAsync(effect.Data, Master), RedisValue.Null)
            : PresenceAsync(transaction.KeyExistsAsync(effect.Data, Master));
        var life = Queue(InstanceRead.Life, () => transaction.ExecuteAsync("PTTL", [effect.Data], Master), RedisResult.Create((RedisValue)AbsentLife));
        var fence = Queue(InstanceRead.Fence, () => transaction.StringGetAsync(effect.Fence, Master), RedisValue.Null);
        var marker = Queue(InstanceRead.Marker, () => transaction.StringGetAsync(effect.Marker, Master), RedisValue.Null);
        var members = Array.ConvertAll(sets, set => transaction.SetMembersAsync(set, Master));
        if (!await ExecuteAllAsync(transaction, [identity, value, life, fence, marker, .. members]).ConfigureAwait(false) || identity.Result != id)
        {
            return null;
        }

        return ReadSnapshot(identity.Result, value.Result, (long)life.Result, fence.Result, marker.Result, Array.ConvertAll(members, static set => set.Result));

        string Letter(InstanceRead field, string letter) => read.HasFlag(field) ? letter : string.Empty;

        Task<T> Queue<T>(InstanceRead field, Func<Task<T>> queue, T absent) => read.HasFlag(field) ? queue() : Task.FromResult(absent);

        static async Task<RedisValue> PresenceAsync(Task<bool> exists) => await exists.ConfigureAwait(false) ? Present : RedisValue.Null;
    }

    /// <summary>Whether the state record of the group is held for reconciliation, by an operator or by the library.</summary>
    internal async Task<bool> StateHeldAsync(RedisKey state)
    {
        var holds = await _db.HashGetAsync(state, [StateFields.HoldOp, StateFields.HoldAuto], Master).ConfigureAwait(false);
        return holds.Any(static hold => !hold.IsNullOrEmpty);
    }

    /// <summary>PUB of an instance move: publishes under the control identity and the captured fence, replaces the fence and records a persistent token, never past <c>tcap + life</c> on this server's clock.</summary>
    /// <returns>-1 identity, 0 fence moved or gone, 2 the target exists (nx only), -3 past the deadline, -6 token set full, 1 published.</returns>
    /// <param name="owned">Checked before each watched attempt; false ends the publish with <see cref="OwnershipLostException"/>.</param>
    internal async Task<long> InstancePublishAsync(CheckedMoveKeys keys, string id, InstancePublication publication, WitnessIndex index, Func<bool>? owned = null)
    {
        RequireIndexName(index);
        var p = publication;
        CheckLife(p.Life, nameof(publication));
        RequireOwnership(owned);
        var reply = await EvaluateAsync(
            InstancePublishScript,
            [keys.Control, keys.Fence, keys.Data, keys.Tokens, .. IndexKeys(index)],
            [id, p.Fence, p.OnlyIfAbsent ? "nx" : "set", p.Value, Ttl(p.Life), p.CapturedAt, p.NewFence, p.FenceTtlMilliseconds, p.Token, index.Member, WitnessTokenLimit, AbsoluteExpiry ? "1" : "0"]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        if (p.Life != NoExpiry && !AbsoluteExpiry)
        {
            return ExpiryUnsupported;
        }

        return await WatchedAsync(() => TryInstancePublishAsync(keys, id, p, index, owned), owned).ConfigureAwait(false);
    }

    /// <summary>CLEAN2: deletes the marker the unit captured, under the control identity. -1 identity, 0 the marker changed or is gone, 1 deleted.</summary>
    internal async Task<long> InstanceUnmarkAsync(RedisKey control, RedisKey marker, string id, RedisValue expected)
    {
        var reply = await EvaluateAsync(InstanceUnmarkScript, [control, marker], [id, expected]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(async () =>
        {
            var transaction = _db.CreateTransaction();
            transaction.AddCondition(Condition.HashEqual(control, StateFields.Id, id));
            transaction.AddCondition(Condition.StringEqual(marker, expected));
            if (await ExecuteAllAsync(transaction, [transaction.KeyDeleteAsync(marker, Master)]).ConfigureAwait(false))
            {
                return Written;
            }

            if (!await HoldsIdentityAsync(control, id).ConfigureAwait(false))
            {
                return IdentityMismatch;
            }

            return await _db.StringGetAsync(marker, Master).ConfigureAwait(false) != expected ? FenceMoved : null;
        }).ConfigureAwait(false);
    }

    /// <summary>EXIST: whether the primary holds <paramref name="key"/>.</summary>
    internal Task<bool> ExistsAsync(RedisKey key) => _db.KeyExistsAsync(key, Master);

    /// <summary>A replica acknowledgement of this connection's writes to the primary of <paramref name="key"/>; true when at least one replica answered within the timeout.</summary>
    internal async Task<bool> ReplicaWaitAsync(RedisKey key, long timeoutMilliseconds)
    {
        // WAIT with a timeout of 0 blocks without end, so the timeout is always positive and bounded.
        ArgumentOutOfRangeException.ThrowIfLessThan(timeoutMilliseconds, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(timeoutMilliseconds, MaxReplicaWaitMilliseconds);
        var endpoint = await _db.IdentifyEndpointAsync(key, Master).ConfigureAwait(false)
            ?? throw new RedisException($"No server holds the slot of '{key}'.");
        return (long)await _db.Multiplexer.GetServer(endpoint).ExecuteAsync("WAIT", 1, timeoutMilliseconds).ConfigureAwait(false) >= 1;
    }

    private static InstanceSnapshot ReadSnapshot(RedisValue id, RedisValue value, long life, RedisValue fence, RedisValue marker, RedisValue[][] sets)
    {
        var (tokens, checkpoints) = sets.Length switch
        {
            2 => (new WitnessSets(sets[0], []), new WitnessSets(sets[1], [])),
            4 => (new WitnessSets(sets[0], sets[1]), new WitnessSets(sets[2], sets[3])),
            _ => (new WitnessSets([], []), new WitnessSets([], [])),
        };
        return new InstanceSnapshot(value, life, fence, marker, new WitnessSample(id, value, tokens, checkpoints));
    }

    private async Task<InstanceCapture?> CaptureRefusalAsync(CheckedMoveKeys keys, string id, bool checkMarker)
    {
        var batch = _db.CreateBatch();
        var held = batch.HashGetAsync(keys.Control, StateFields.Id, Master);
        var marker = checkMarker ? batch.StringGetAsync(keys.Marker, Master) : Task.FromResult(RedisValue.Null);
        batch.Execute();
        await Task.WhenAll(held, marker).ConfigureAwait(false);
        if (held.Result != id)
        {
            return new InstanceCapture(IdentityMismatch, RedisValue.Null, RedisValue.Null, 0);
        }

        return marker.Result.IsNull ? null : new InstanceCapture(LiveSupersession, RedisValue.Null, marker.Result, 0);
    }

    // A value with a life is published with an attempt-local deadline key in its slot that expires at tcap + life, watched through EXEC: an EXEC after the
    // deadline aborts, so it can neither overwrite a copy nor lengthen the life. The key and the value expire at the deadline itself (PXAT, from 6.2).
    // A connection change seen while the deadline key is set ends the attempt before the publish.
    private async Task<long?> TryInstancePublishAsync(CheckedMoveKeys keys, string id, InstancePublication p, WitnessIndex index, Func<bool>? owned)
    {
        if (p.Life == NoExpiry)
        {
            return await TryInstancePublishOnceAsync(keys, id, p, index, null, null).ConfigureAwait(false);
        }

        var life = new Expiration(DateTimeOffset.FromUnixTimeMilliseconds(p.CapturedAt + p.Life).UtcDateTime);
        var guard = keys.Marker.Append(PublishDeadlineSuffix + NewNonce());
        try
        {
            await _db.StringSetAsync(guard, DeadlineLive, life, ValueCondition.NotExists, Master).ConfigureAwait(false);
            RequireOwnership(owned);
            return await TryInstancePublishOnceAsync(keys, id, p, index, guard, life).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                await _db.KeyDeleteAsync(guard, Master).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                // The deadline key expires at the deadline even if this cleanup cannot reach Redis.
            }
        }
    }

    private async Task<long?> TryInstancePublishOnceAsync(CheckedMoveKeys keys, string id, InstancePublication p, WitnessIndex index, RedisKey? guard, Expiration? life)
    {
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(keys.Control, StateFields.Id, id));
        transaction.AddCondition(Condition.StringEqual(keys.Fence, p.Fence));
        if (p.OnlyIfAbsent)
        {
            transaction.AddCondition(Condition.KeyNotExists(keys.Data));
        }

        transaction.AddCondition(Condition.SetLengthLessThan(keys.Tokens, WitnessTokenLimit));
        if (guard is { } deadlineKey)
        {
            transaction.AddCondition(Condition.StringEqual(deadlineKey, DeadlineLive));
        }

        List<Task> queued = [transaction.StringSetAsync(keys.Data, p.Value, life ?? default, ValueCondition.Always, Master)];
        queued.Add(transaction.StringSetAsync(keys.Fence, p.NewFence, TimeSpan.FromMilliseconds(p.FenceTtlMilliseconds), When.Always, Master));
        queued.Add(transaction.SetAddAsync(keys.Tokens, p.Token, Master));
        queued.Add(transaction.KeyPersistAsync(keys.Tokens, Master));
        queued.Add(QueueCheckedMetadata(transaction, null, index));
        if (await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
        {
            return Published;
        }

        var batch = _db.CreateBatch();
        var held = batch.HashGetAsync(keys.Control, StateFields.Id, Master);
        var fence = batch.StringGetAsync(keys.Fence, Master);
        var exists = batch.KeyExistsAsync(keys.Data, Master);
        var size = batch.SetLengthAsync(keys.Tokens, Master);
        var live = guard is { } key ? batch.KeyExistsAsync(key, Master) : Task.FromResult(true);
        batch.Execute();
        await Task.WhenAll(held, fence, exists, size, live).ConfigureAwait(false);
        if (held.Result != id)
        {
            return IdentityMismatch;
        }

        return (fence.Result != p.Fence, p.OnlyIfAbsent && exists.Result, size.Result >= WitnessTokenLimit, !live.Result) switch
        {
            (true, _, _, _) => FenceMoved,
            (_, true, _, _) => DestinationExists,
            (_, _, true, _) => RecordFull,
            (_, _, _, true) => PastDeadline,
            _ => null,
        };
    }
}
