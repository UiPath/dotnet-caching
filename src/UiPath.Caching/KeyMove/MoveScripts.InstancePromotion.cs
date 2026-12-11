using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    /// <summary>The longest replica wait a promotion step may ask for.</summary>
    internal const long MaxReplicaWaitMilliseconds = 1000;

    /// <summary>A watched publish of a value with a life needs PXAT, from Redis 6.2; an older server without scripts publishes nothing.</summary>
    internal const long ExpiryUnsupported = -13;

    /// <summary>The target's witness of the source is no longer the one VCHK compared: a source effect was proven after the snapshot. Nothing is published.</summary>
    internal const long SourceMoved = -14;

    /// <summary>The publishing server's clock reads earlier than the capture time: it stepped back, so no deadline on it is safe. Nothing is published.</summary>
    internal const long ClockMoved = -15;

    /// <summary>An absent-only publish found another value on the target, or the same value with a life that may outlast the source's. Nothing is published and nothing may be deleted.</summary>
    internal const long DestinationDiffers = 3;

    /// <summary>An absent-only publish found effects and no value on the target: a delete, which a read ranks above the source copy. Only the token is recorded.</summary>
    internal const long DestinationDeleted = 4;

    /// <summary>A snapshot whose source expiry could not be read to the millisecond: the unit then neither records nor uses a copy record.</summary>
    internal const long UnmeasuredExpiry = -3;

    private const string PublishDeadlineSuffix = ":publish-deadline:";
    private const string CopyRecordSuffix = ":promotion-copy";
    private const string DeadlineLive = "1";
    private const string Present = "1";
    private const long AbsentLife = -2;

    // A watched read in which a millisecond passed between two reads that must share one: the attempt reads again.
    private const long Unsettled = long.MinValue;

    // KEYS 1 control, 2 fence, 3 marker, 4 witness index. ARGV 1 id, 2 nonce, 3 fence life, 4 index member. A marker sends the unit to the cleanup.
    // The index entry comes with the fence, so the completion that retires the key's records finds every fence a capture took.
    private const string InstanceCaptureScript = ControlLiveLua + """
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return {exit_fenced} end
        if control == 'changed' then return {-1} end
        local marker = redis.call('GET', KEYS[3])
        if marker then return {-4, marker} end
        local fence = redis.call('GET', KEYS[2]) or ARGV[2]
        redis.call('SET', KEYS[2], fence, 'PX', ARGV[3])
        redis.call('SADD', KEYS[4], ARGV[4])
        local t = redis.call('TIME')
        return {0, fence, string.format('%.0f', t[1] * 1000 + math.floor(t[2] / 1000))}
        """;

    // KEYS 1 control, 2 data, 3 fence, 4 marker, then the evidence sets the caller compares. ARGV 1 id, 2 the letters of the fields to read (v l f m),
    // or e for the presence of the value without the value, d for the value of a hash unit (a hash's digest), or h for the fields of a hash,
    // 3 '1' when the server takes PEXPIRETIME, with d or h: 4 the most fields a hash may have, and with h: 5 '1' when the server takes HPTTL. h sets the digest
    // as the value and appends {refusal, fields} after the sets: refusal 1 too many fields, 2 a field TTL, 3 a key of another type.
    // The reply carries the absolute expiry after the marker, on the source's clock. Before 7.0 it is TIME plus PTTL, taken only when a second TIME
    // reads the same millisecond: before 7.0 both clocks run during a script, so one read alone can be a millisecond short. Three failed tries
    // leave it unmeasured (-3).
    private const string InstanceSnapshotScript = HeldValueLua + """
        local identity = redis.call('HGET', KEYS[1], 'id')
        if identity ~= ARGV[1] then return false end
        local function wants(field) return string.find(ARGV[2], field, 1, true) ~= nil end
        local function clock()
          local t = redis.call('TIME')
          return t[1] * 1000 + math.floor(t[2] / 1000)
        end
        local value, hash
        if wants('h') then
          value, hash = hash_fields(KEYS[2], tonumber(ARGV[4]), ARGV[5] == '1')
        else
          value = wants('v') and redis.call('GET', KEYS[2]) or wants('d') and held_value(KEYS[2], tonumber(ARGV[4])) or (wants('e') and redis.call('EXISTS', KEYS[2]) == 1 and '1')
        end
        local life, expiry = -2, -2
        if wants('l') then
          life = redis.call('PTTL', KEYS[2])
          expiry = life
          if life >= 0 and ARGV[3] == '1' then
            expiry = redis.call('PEXPIRETIME', KEYS[2])
          elseif life >= 0 then
            expiry = -3
            for _ = 1, 3 do
              local at = clock()
              local left = redis.call('PTTL', KEYS[2])
              if clock() == at then
                expiry = at + left
                break
              end
            end
          end
        end
        local reply = {identity, value, life, wants('f') and redis.call('GET', KEYS[3]), wants('m') and redis.call('GET', KEYS[4]), string.format('%.0f', expiry)}
        for i = 5, #KEYS do reply[#reply + 1] = redis.call('SMEMBERS', KEYS[i]) end
        if hash then reply[#reply + 1] = hash end
        return reply
        """;

    // KEYS 1 control, 2 fence, 3 data, 4 tokens, 5 the witness held here of the source, 6 the copy record, then the witness index and the token digest.
    // ARGV 1 id, 2 captured fence, 3 'nx' or 'set', 4 value, 5 life or -1, 6 capture time, 7 new fence, 8 fence life, 9 token, 10 index member, 11 token limit,
    // 12 '1' when the server takes PXAT, 13 the source's absolute expiry, or -1 or -3 for none, then the members of the witness VCHK compared.
    // The deadline is the capture time plus the life, both on this server's clock: the capture precedes the snapshot, so the copy expires no later
    // than the source. A clock that reads earlier than the capture stepped back, and the publish refuses (-15). The PX form, before 6.2, measures the life
    // left from TIME within the same script.
    // The witness check repeats VCHK at the publish itself: a source effect proven after the snapshot has its token here, so its value is never published over.
    // An absent-only publish takes a target with effects and no value for a delete, as a read does, and tells an equal value from another one.
    // An equal value counts as the source's only while it cannot outlive the source copy (see bounded). Codes 2 and 4 publish nothing and record the token
    // alone, so the replica wait and the witness that follow prove the copy or the delete the source copy then gives way to.
    // A forward copy with a life leaves a copy record that holds the source expiry its deadline was bounded by. The record is set after the copy, so before 7.0,
    // where time moves during a script, it never expires before the copy.
    private const string InstancePublishScript = ControlLiveLua + WitnessDigestLua + """
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control == 'changed' then return -1 end
        if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
        if redis.call('SCARD', KEYS[5]) ~= #ARGV - 13 then return -14 end
        for i = 14, #ARGV do
          if redis.call('SISMEMBER', KEYS[5], ARGV[i]) == 0 then return -14 end
        end
        local function now()
          local t = redis.call('TIME')
          return t[1] * 1000 + math.floor(t[2] / 1000)
        end
        local timed = ARGV[5] ~= '-1'
        local capture, source = tonumber(ARGV[6]), tonumber(ARGV[13])
        local deadline = capture + tonumber(ARGV[5])
        if timed and now() < capture then return -15 end
        local function full() return redis.call('SCARD', KEYS[4]) >= tonumber(ARGV[11]) end
        local function record(code)
          redis.call('SADD', KEYS[4], ARGV[9])
          redis.call('PERSIST', KEYS[4])
          if KEYS[7] then
            redis.call('SADD', KEYS[7], ARGV[10])
            if KEYS[8] then track_added(redis.call, KEYS[4], KEYS[8], ARGV[9]) end
          end
          return code
        end
        -- The copy cannot outlive the source when it expires by this publish's deadline, its life left read before the clock. A copy an earlier unit
        -- published may also go on: the source expiry its record holds is no later than this snapshot's (one clock, the source's), and the copy expires
        -- no later than its record (one clock, this one's). Before 7.0 the record is read on both sides of the copy until one millisecond holds all three.
        local function bounded()
          local left = redis.call('PTTL', KEYS[3])
          if left < 0 then return false end
          if left <= deadline - now() then return true end
          local recorded = tonumber(redis.call('GET', KEYS[6]))
          if source < 0 or not recorded or recorded > source then return false end
          for _ = 1, 3 do
            local before = redis.call('PTTL', KEYS[6])
            local copy = redis.call('PTTL', KEYS[3])
            if redis.call('PTTL', KEYS[6]) == before then return before >= 0 and copy <= before end
          end
          return false
        end
        if ARGV[3] == 'nx' then
          local held = redis.call('GET', KEYS[3])
          if held then
            if held ~= ARGV[4] or (timed and not bounded()) then return 3 end
            if full() then return -6 end
            return record(2)
          end
          if redis.call('SCARD', KEYS[4]) > 0 then
            if full() then return -6 end
            return record(4)
          end
        end
        if full() then return -6 end
        if not timed then
          redis.call('SET', KEYS[3], ARGV[4])
        else
          local left = deadline - now()
          if left < 1 then return -3 end
          local at = string.format('%.0f', deadline)
          local copied = ARGV[3] == 'nx' and source >= 0
          if ARGV[12] == '1' then
            redis.call('SET', KEYS[3], ARGV[4], 'PXAT', at)
            if copied then redis.call('SET', KEYS[6], ARGV[13], 'PXAT', at) end
          else
            redis.call('SET', KEYS[3], ARGV[4], 'PX', string.format('%.0f', left))
            if copied then redis.call('SET', KEYS[6], ARGV[13], 'PX', string.format('%.0f', left)) end
          end
        end
        redis.call('SET', KEYS[2], ARGV[7], 'PX', ARGV[8])
        return record(1)
        """;

    // KEYS 1 control, 2 marker. ARGV 1 id, 2 the marker the unit captured.
    private const string InstanceUnmarkScript = ControlLiveLua + """
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control == 'changed' then return -1 end
        if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
        redis.call('DEL', KEYS[2])
        return 1
        """;

    private static readonly Version AbsoluteExpiryMinimum = new(6, 2);
    private static readonly Version ExpiryTimeMinimum = new(7, 0);

    // SET with PXAT, from Redis 6.2.
    private bool AbsoluteExpiry => _serverVersion is { } version && version >= AbsoluteExpiryMinimum;

    // PEXPIRETIME, from Redis 7.0.
    private bool ExpiryTime => _serverVersion is { } version && version >= ExpiryTimeMinimum;

    /// <summary>CAP of an instance move: the fence in force, created from <paramref name="nonce"/> when absent, and the clock of the server that will publish; a marker answers <see cref="LiveSupersession"/> with its value before any fence is taken.</summary>
    internal async Task<InstanceCapture> InstanceCaptureAsync(CheckedMoveKeys keys, WitnessIndex index, string id, string nonce, long fenceTtlMilliseconds)
    {
        RequireIndexName(index);
        var reply = await EvaluateAsync(InstanceCaptureScript, [keys.Control, keys.Fence, keys.Marker, index.Key], [id, nonce, fenceTtlMilliseconds, index.Member]).ConfigureAwait(false);
        if (reply is not null)
        {
            var parts = (RedisResult[]?)reply ?? [];
            return (long)parts[0] switch
            {
                0 => new InstanceCapture(0, (RedisValue)parts[1], RedisValue.Null, (long)parts[2]),
                LiveSupersession => new InstanceCapture(LiveSupersession, RedisValue.Null, (RedisValue)parts[1], 0),
                ExitFenced => RefusedCapture(ExitFenced),
                _ => RefusedCapture(IdentityMismatch),
            };
        }

        // One guarded transaction, as the script: the identity and the marker are checked before the fence is taken.
        for (var attempt = 0; attempt < MaxWatchAborts; attempt++)
        {
            var transaction = _db.CreateTransaction();
            transaction.AddCondition(Condition.HashEqual(keys.Control, StateFields.Id, id));
            RequireUnfenced(transaction, keys.Control);
            transaction.AddCondition(Condition.KeyNotExists(keys.Marker));

            // The fence in force keeps its value and takes a new life in one SET; a fence that changes before EXEC aborts the attempt.
            var held = await _db.StringGetAsync(keys.Fence, Master).ConfigureAwait(false);
            transaction.AddCondition(held.IsNull ? Condition.KeyNotExists(keys.Fence) : Condition.StringEqual(keys.Fence, held));
            var fence = held.IsNull ? (RedisValue)nonce : held;
            var set = transaction.StringSetAsync(keys.Fence, fence, TimeSpan.FromMilliseconds(fenceTtlMilliseconds), When.Always, Master);
            if (await ExecuteAllAsync(transaction, [set, transaction.SetAddAsync(index.Key, index.Member, Master)]).ConfigureAwait(false))
            {
                return new InstanceCapture(0, fence, RedisValue.Null, await ServerTimeAsync(keys.Data).ConfigureAwait(false));
            }

            if (await CaptureRefusalAsync(keys, id).ConfigureAwait(false) is { } refused)
            {
                return refused;
            }
        }

        throw new RedisException($"The capture of '{keys.Data}' aborted {MaxWatchAborts} times while its conditions held; the capture is refused.");
    }

    /// <summary>SNAP: the fields and evidence sets <paramref name="read"/> names, in one atomic read under the control identity; null when the identity refuses.</summary>
    /// <remarks>A field not read is null, and a life not read is -2. With <see cref="InstanceRead.Presence"/> alone the value is "1" when present.</remarks>
    /// <param name="hashFields">Above 0 the key belongs to a hash unit of at most this many fields: its value is read as the digest a hash snapshot gives, which only the script computes.</param>
    internal async Task<InstanceSnapshot?> InstanceSnapshotAsync(InstanceWitnessKeys keys, string id, InstanceRead read, int hashFields = 0)
    {
        var effect = keys.Key.Effect;
        var sets = SnapshotSets(keys, read);
        var hash = hashFields > 0;
        var fields = hash ? SnapshotFields(read).Replace("v", DigestLetter, StringComparison.Ordinal) : SnapshotFields(read);
        var expiry = ExpiryTime ? "1" : "0";
        RedisValue[] args = hash ? [id, fields, expiry, hashFields] : [id, fields, expiry];
        var reply = await EvaluateAsync(InstanceSnapshotScript, [effect.Control, effect.Data, effect.Fence, effect.Marker, .. sets], args).ConfigureAwait(false);
        if (reply is null)
        {
            // Only a script computes a hash's digest, so a hash unit on a side without scripts refuses rather than read the hash as a string.
            return hash ? null : await WatchedSnapshotAsync(effect, sets, id, read).ConfigureAwait(false);
        }

        return reply.IsNull || (RedisResult[]?)reply is not { } parts
            ? null
            : ReadSnapshot((RedisValue)parts[0], (RedisValue)parts[1], ((long)parts[2], (long)parts[5]), (RedisValue)parts[3], (RedisValue)parts[4], Sets(parts));

        static RedisValue[][] Sets(RedisResult[] parts) => [.. parts.Skip(6).Select(static part => (RedisValue[]?)part ?? [])];
    }

    /// <summary>Whether the state record of the group is held for reconciliation, by an operator or by the library.</summary>
    internal async Task<bool> StateHeldAsync(RedisKey state)
    {
        var holds = await _db.HashGetAsync(state, [StateFields.HoldOp, StateFields.HoldAuto], Master).ConfigureAwait(false);
        return holds.Any(static hold => !hold.IsNullOrEmpty);
    }

    /// <summary>
    /// PUB of an instance move: publishes under the control identity, the captured fence and the witness of the source VCHK compared, replaces the fence and
    /// records a persistent token. The value expires at <c>tcap + life</c>, on this server's clock alone.
    /// </summary>
    /// <returns>
    /// -1 identity, 0 fence moved or gone, -14 the witness of the source changed, -15 this server's clock stepped back since the capture,
    /// 2 the target holds the same value and it cannot outlive the source copy, 3 another value or one that may outlive it, 4 a delete
    /// (2 to 4 nx only; 2 and 4 record the token alone), -3 past the deadline, -6 token set full, 1 published, -13 a value with a life before 6.2 without scripts.
    /// </returns>
    /// <param name="witnesses">The set on the target that witnesses the source's tokens.</param>
    /// <param name="owned">Checked before each watched attempt; false ends the publish with <see cref="OwnershipLostException"/>.</param>
    internal async Task<long> InstancePublishAsync(CheckedMoveKeys keys, RedisKey witnesses, string id, InstancePublication publication, WitnessIndex index, Func<bool>? owned = null)
    {
        RequireIndexName(index);
        var p = publication;
        CheckLife(p.Life, nameof(publication));
        RequireOwnership(owned);
        var reply = await EvaluateAsync(
            InstancePublishScript,
            [keys.Control, keys.Fence, keys.Data, keys.Tokens, witnesses, CopyRecord(keys), .. IndexKeys(index)],
            [
                id, p.Fence, p.OnlyIfAbsent ? "nx" : "set", p.Value, Ttl(p.Life), p.CapturedAt, p.NewFence, p.FenceTtlMilliseconds, p.Token, index.Member, WitnessTokenLimit,
                AbsoluteExpiry ? "1" : "0", p.SourceExpiry, .. p.Witnessed,
            ]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        // Before 6.2 a value with a life cannot be published without scripts. The target checks still run first, so a case that publishes nothing
        // ends with its own outcome.
        if (p.Life != NoExpiry && !AbsoluteExpiry)
        {
            return await WatchedAsync(() => TryUnpublishedAsync(keys, witnesses, id, p, index), owned).ConfigureAwait(false);
        }

        return await WatchedAsync(() => TryInstancePublishAsync(keys, witnesses, id, p, index, owned), owned).ConfigureAwait(false);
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
            RequireUnfenced(transaction, control);
            transaction.AddCondition(Condition.StringEqual(marker, expected));
            if (await ExecuteUnmarkAsync(transaction, marker).ConfigureAwait(false))
            {
                return Written;
            }

            var status = WatchedExitGuard(await _db.HashGetAsync(control, ExitGuardFields, Master).ConfigureAwait(false), id);
            if (status != Written)
            {
                return status;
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

    // The evidence sets a snapshot reads: both sets of this side and of its checkpoint, the token sets alone, or none.
    private static RedisKey[] SnapshotSets(InstanceWitnessKeys keys, InstanceRead read)
    {
        var local = keys.Key;
        if (read.HasFlag(InstanceRead.Witnesses))
        {
            return [local.Effect.Tokens, local.PeerWitnesses, keys.Checkpoints.Tokens, keys.Checkpoints.PeerWitnesses];
        }

        return read.HasFlag(InstanceRead.Tokens) ? [local.Effect.Tokens, keys.Checkpoints.Tokens] : [];
    }

    // The letters the snapshot script takes for the fields to read.
    private static string SnapshotFields(InstanceRead read)
    {
        return string.Concat(
            Letter(InstanceRead.Value, "v"), Letter(InstanceRead.Presence, "e"), Letter(InstanceRead.Life, "l"), Letter(InstanceRead.Fence, "f"), Letter(InstanceRead.Marker, "m"));

        string Letter(InstanceRead field, string letter) => read.HasFlag(field) ? letter : string.Empty;
    }

    // A command of a watched snapshot, queued only when the snapshot reads its field.
    private static Task<T> Queued<T>(bool wanted, Func<Task<T>> queue, T absent) => wanted ? queue() : Task.FromResult(absent);

    private static async Task<RedisValue> PresenceAsync(Task<bool> exists) => await exists.ConfigureAwait(false) ? Present : RedisValue.Null;

    // The absolute expiry of a watched snapshot: PEXPIRETIME from 7.0, else the server clock plus the PTTL read between two clock reads of one millisecond.
    private static long WatchedExpiry(long life, RedisResult? clock, RedisResult? again, RedisResult? absolute)
    {
        if (life < 0)
        {
            return life;
        }

        if (absolute is not null)
        {
            return (long)absolute;
        }

        var at = Milliseconds(clock!);
        return at == Milliseconds(again!) ? at + life : UnmeasuredExpiry;
    }

    // The reply of TIME in milliseconds.
    private static long Milliseconds(RedisResult clock)
    {
        var now = ((RedisResult[])clock)!;
        return ((long)now[0] * 1000) + ((long)now[1] / 1000);
    }

    // The deadline of a published value, on the target's clock alone: the capture time plus the life SNAP read after it.
    private static long PublishDeadline(InstancePublication p) => p.CapturedAt + p.Life;

    // The copy record of a forward copy: the source expiry the copy's deadline was bounded by, expiring with the copy. In the slot of the marker.
    private static RedisKey CopyRecord(CheckedMoveKeys keys) => keys.Marker.Append(CopyRecordSuffix);

    private static InstanceSnapshot ReadSnapshot(RedisValue id, RedisValue value, (long Left, long Expiry) life, RedisValue fence, RedisValue marker, RedisValue[][] sets)
    {
        var (tokens, checkpoints) = sets.Length switch
        {
            2 => (new WitnessSets(sets[0], []), new WitnessSets(sets[1], [])),
            4 => (new WitnessSets(sets[0], sets[1]), new WitnessSets(sets[2], sets[3])),
            _ => (new WitnessSets([], []), new WitnessSets([], [])),
        };
        return new InstanceSnapshot(value, life.Left, life.Expiry, fence, marker, new WitnessSample(id, value, tokens, checkpoints));
    }

    // The refusals of a watched publish after the identity, the fence and the witness, in the order the script checks them; null when all hold.
    private static long? PublishRefusal(InstancePublication p, PublishTarget target)
    {
        if (p.Life != NoExpiry && target.Now < p.CapturedAt)
        {
            return ClockMoved;
        }

        if (p.OnlyIfAbsent && !target.Value.IsNull)
        {
            return target.Value != p.Value ? DestinationDiffers : EqualCopy(p, target);
        }

        if (target.Tokens >= WitnessTokenLimit)
        {
            return RecordFull;
        }

        if (p.OnlyIfAbsent && target.Tokens > 0)
        {
            return DestinationDeleted;
        }

        return target.Live ? null : PastDeadline;
    }

    // An equal copy goes on while it cannot outlive the source copy, as the script's bounded function decides.
    private static long EqualCopy(InstancePublication p, PublishTarget target)
    {
        if (p.Life != NoExpiry)
        {
            var bounded = Bounded(p, target);
            if (bounded is not true)
            {
                return bounded is null ? Unsettled : DestinationDiffers;
            }
        }

        return target.Tokens >= WitnessTokenLimit ? RecordFull : DestinationExists;
    }

    // True when the copy expires by this publish's deadline, or by its copy record while the source expires no earlier than the record says.
    // Null when a millisecond passed between the two reads of the record.
    private static bool? Bounded(InstancePublication p, PublishTarget target)
    {
        var (left, now, copy) = (target.Left, target.Now, target.Copy);
        if (left < 0)
        {
            return false;
        }

        if (left <= PublishDeadline(p) - now)
        {
            return true;
        }

        if (p.SourceExpiry < 0 || !long.TryParse((string?)copy.Source, out var recorded) || recorded > p.SourceExpiry)
        {
            return false;
        }

        return copy.Before == copy.After ? copy.Before >= 0 && left <= copy.Before : null;
    }

    // The identity, the fence and the witness of the source a watched step of the publish runs under; returns the exit fence condition.
    private static ConditionResult Guard(ITransaction transaction, CheckedMoveKeys keys, RedisKey witnesses, string id, InstancePublication p)
    {
        transaction.AddCondition(Condition.HashEqual(keys.Control, StateFields.Id, id));
        var unfenced = RequireUnfenced(transaction, keys.Control);
        transaction.AddCondition(Condition.StringEqual(keys.Fence, p.Fence));
        transaction.AddCondition(Condition.SetLengthEqual(witnesses, p.Witnessed.Length));
        foreach (var witnessed in p.Witnessed)
        {
            transaction.AddCondition(Condition.SetContains(witnesses, witnessed));
        }

        return unfenced;
    }

    // The persistent token and its index entry, as the script's record function adds them.
    private static List<Task> RecordToken(ITransaction transaction, CheckedMoveKeys keys, InstancePublication p, WitnessIndex index) =>
        [transaction.SetAddAsync(keys.Tokens, p.Token, Master), transaction.KeyPersistAsync(keys.Tokens, Master), QueueCheckedMetadata(transaction, null, index)];

    private static InstanceCapture RefusedCapture(long code) => new(code, RedisValue.Null, RedisValue.Null, 0);

    // A transaction the server discarded at queue time throws what the primary refuses with when a write is sent alone, so the caller blames the side as for the effect.
    private async Task<bool> ExecuteUnmarkAsync(ITransaction transaction, RedisKey marker)
    {
        try
        {
            return await ExecuteAllAsync(transaction, [transaction.KeyDeleteAsync(marker, Master)]).ConfigureAwait(false);
        }
        catch (Exception ex) when (QueueAborted(ex))
        {
            if (await WriteRefusalAsync(marker, memoryBound: false).ConfigureAwait(false) is { } refusal)
            {
                throw refusal;
            }

            throw;
        }
    }

    // SNAP without scripts: one transaction with the same reads as the script.
    private async Task<InstanceSnapshot?> WatchedSnapshotAsync(CheckedMoveKeys effect, RedisKey[] sets, string id, InstanceRead read)
    {
        // The clock is read on both sides of the PTTL: the expiry they add up to counts only when both clock reads give one millisecond.
        var transaction = _db.CreateTransaction();
        var identity = transaction.HashGetAsync(effect.Control, StateFields.Id, Master);
        var value = read.HasFlag(InstanceRead.Value) || !read.HasFlag(InstanceRead.Presence)
            ? Queued(read.HasFlag(InstanceRead.Value), () => transaction.StringGetAsync(effect.Data, Master), RedisValue.Null)
            : PresenceAsync(transaction.KeyExistsAsync(effect.Data, Master));
        var timed = read.HasFlag(InstanceRead.Life);
        var clock = timed && !ExpiryTime ? transaction.ExecuteAsync("TIME", [], Master) : null;
        var life = Queued(timed, () => transaction.ExecuteAsync("PTTL", [effect.Data], Master), RedisResult.Create((RedisValue)AbsentLife));
        var again = clock is null ? null : transaction.ExecuteAsync("TIME", [], Master);
        var absolute = timed && ExpiryTime ? transaction.ExecuteAsync("PEXPIRETIME", [effect.Data], Master) : null;
        var fence = Queued(read.HasFlag(InstanceRead.Fence), () => transaction.StringGetAsync(effect.Fence, Master), RedisValue.Null);
        var marker = Queued(read.HasFlag(InstanceRead.Marker), () => transaction.StringGetAsync(effect.Marker, Master), RedisValue.Null);
        var members = Array.ConvertAll(sets, set => transaction.SetMembersAsync(set, Master));
        List<Task> queued = [identity, value, life, fence, marker, .. members];
        queued.AddRange(new Task?[] { clock, again, absolute }.OfType<Task>());
        if (!await ExecuteAllAsync(transaction, queued).ConfigureAwait(false) || identity.Result != id)
        {
            return null;
        }

        var left = (long)life.Result;
        return ReadSnapshot(identity.Result, value.Result, (left, WatchedExpiry(left, clock?.Result, again?.Result, absolute?.Result)), fence.Result, marker.Result, Array.ConvertAll(members, static set => set.Result));
    }

    private async Task<InstanceCapture?> CaptureRefusalAsync(CheckedMoveKeys keys, string id)
    {
        var batch = _db.CreateBatch();
        var held = batch.HashGetAsync(keys.Control, ExitGuardFields, Master);
        var marker = batch.StringGetAsync(keys.Marker, Master);
        batch.Execute();
        await Task.WhenAll(held, marker).ConfigureAwait(false);
        var status = WatchedExitGuard(held.Result, id);
        if (status != Written)
        {
            return RefusedCapture(status);
        }

        return marker.Result.IsNull ? null : new InstanceCapture(LiveSupersession, RedisValue.Null, marker.Result, 0);
    }

    // A value with a life is published with an attempt-local deadline key in its slot that expires at the deadline, watched through EXEC: an EXEC after the
    // deadline aborts, so it can neither overwrite a copy nor lengthen the life. The deadline is tcap + life on the target's clock. A clock that reads
    // earlier than the capture stepped back and ends the attempt; a step after that read is not seen. The key and the value expire at the deadline itself
    // (PXAT, from 6.2). A connection change seen while the deadline key is set ends the attempt before the publish.
    private async Task<long?> TryInstancePublishAsync(CheckedMoveKeys keys, RedisKey witnesses, string id, InstancePublication p, WitnessIndex index, Func<bool>? owned)
    {
        if (p.Life == NoExpiry)
        {
            return await TryInstancePublishOnceAsync(keys, witnesses, id, p, index, null, null).ConfigureAwait(false);
        }

        if (await ServerTimeAsync(keys.Data).ConfigureAwait(false) < p.CapturedAt)
        {
            return await ClockRefusalAsync(keys, witnesses, id, p).ConfigureAwait(false);
        }

        var life = new Expiration(DateTimeOffset.FromUnixTimeMilliseconds(PublishDeadline(p)).UtcDateTime);
        var guard = keys.Marker.Append(PublishDeadlineSuffix + NewNonce());
        try
        {
            await _db.StringSetAsync(guard, DeadlineLive, life, ValueCondition.NotExists, Master).ConfigureAwait(false);
            RequireOwnership(owned);
            return await TryInstancePublishOnceAsync(keys, witnesses, id, p, index, guard, life).ConfigureAwait(false);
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

    // The script's order: the identity, the fence and the witness refuse before the clock does. Null when a read aborted and the attempt runs again.
    private async Task<long?> ClockRefusalAsync(CheckedMoveKeys keys, RedisKey witnesses, string id, InstancePublication p)
    {
        var transaction = _db.CreateTransaction();
        var held = transaction.HashGetAsync(keys.Control, ExitGuardFields, Master);
        var fence = transaction.StringGetAsync(keys.Fence, Master);
        var seen = transaction.SetMembersAsync(witnesses, Master);
        if (!await ExecuteAllAsync(transaction, [held, fence, seen]).ConfigureAwait(false))
        {
            return null;
        }

        var status = WatchedExitGuard(held.Result, id);
        if (status != Written)
        {
            return status;
        }

        if (fence.Result != p.Fence)
        {
            return FenceMoved;
        }

        return seen.Result.ToHashSet().SetEquals(p.Witnessed) ? ClockMoved : SourceMoved;
    }

    private async Task<long?> TryInstancePublishOnceAsync(
        CheckedMoveKeys keys, RedisKey witnesses, string id, InstancePublication p, WitnessIndex index, RedisKey? guard, Expiration? life)
    {
        var transaction = _db.CreateTransaction();
        Guard(transaction, keys, witnesses, id, p);
        if (p.OnlyIfAbsent)
        {
            // An absent-only publish needs a target with no value and no effects: effects without a value are a delete.
            transaction.AddCondition(Condition.KeyNotExists(keys.Data));
            transaction.AddCondition(Condition.KeyNotExists(keys.Tokens));
        }
        else
        {
            transaction.AddCondition(Condition.SetLengthLessThan(keys.Tokens, WitnessTokenLimit));
        }

        if (guard is { } deadlineKey)
        {
            transaction.AddCondition(Condition.StringEqual(deadlineKey, DeadlineLive));
        }

        List<Task> queued = [];
        if (p.OnlyIfAbsent && life is { } copyLife && p.SourceExpiry >= 0)
        {
            queued.Add(transaction.StringSetAsync(CopyRecord(keys), p.SourceExpiry, copyLife, ValueCondition.Always, Master));
        }

        queued.Add(transaction.StringSetAsync(keys.Data, p.Value, life ?? default, ValueCondition.Always, Master));
        queued.Add(transaction.StringSetAsync(keys.Fence, p.NewFence, TimeSpan.FromMilliseconds(p.FenceTtlMilliseconds), When.Always, Master));
        queued.AddRange(RecordToken(transaction, keys, p, index));
        if (await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
        {
            return Published;
        }

        return await RefusedPublishAsync(keys, witnesses, id, p, index, guard).ConfigureAwait(false) switch
        {
            null or Unsettled => null,
            var code => code,
        };
    }

    // A watched publish before 6.2 of a value with a life: the target checks run as for a publish, and only a publish ends ExpiryUnsupported.
    private async Task<long?> TryUnpublishedAsync(CheckedMoveKeys keys, RedisKey witnesses, string id, InstancePublication p, WitnessIndex index) =>
        await RefusedPublishAsync(keys, witnesses, id, p, index, null).ConfigureAwait(false) switch
        {
            null => ExpiryUnsupported,
            Unsettled => null,
            var code => code,
        };

    // Reads the target as the publish script checks it. Codes 2 and 4 then record the token alone; null when the publish would go on.
    private async Task<long?> RefusedPublishAsync(CheckedMoveKeys keys, RedisKey witnesses, string id, InstancePublication p, WitnessIndex index, RedisKey? guard)
    {
        var copy = CopyRecord(keys);
        var transaction = _db.CreateTransaction();
        var held = transaction.HashGetAsync(keys.Control, ExitGuardFields, Master);
        var fence = transaction.StringGetAsync(keys.Fence, Master);
        var seen = transaction.SetMembersAsync(witnesses, Master);
        var value = transaction.StringGetAsync(keys.Data, Master);
        var size = transaction.SetLengthAsync(keys.Tokens, Master);
        var live = guard is { } key ? transaction.KeyExistsAsync(key, Master) : Task.FromResult(true);
        var source = transaction.StringGetAsync(copy, Master);
        var before = transaction.ExecuteAsync("PTTL", [copy], Master);
        var left = transaction.ExecuteAsync("PTTL", [keys.Data], Master);
        var after = transaction.ExecuteAsync("PTTL", [copy], Master);
        if (!await ExecuteAllAsync(transaction, [held, fence, seen, value, size, live, source, before, left, after]).ConfigureAwait(false))
        {
            return Unsettled;
        }

        // The clock of the target's own server, read after the life left, so the deadline compare never favours the copy.
        var now = await ServerTimeAsync(keys.Data).ConfigureAwait(false);
        var status = WatchedExitGuard(held.Result, id);
        if (status != Written)
        {
            return status;
        }

        if (fence.Result != p.Fence)
        {
            return FenceMoved;
        }

        if (!seen.Result.ToHashSet().SetEquals(p.Witnessed))
        {
            return SourceMoved;
        }

        var target = new PublishTarget(value.Result, (long)left.Result, now, size.Result, live.Result, new CopyReading(source.Result, (long)before.Result, (long)after.Result));
        var code = PublishRefusal(p, target);
        return code is DestinationExists or DestinationDeleted ? await RecordOnlyAsync(keys, witnesses, id, p, index, code.Value, target).ConfigureAwait(false) : code;
    }

    // Codes 2 and 4 without scripts: the token alone, under the conditions the refusal read, watched so that a change of the copy or of the delete aborts.
    private async Task<long> RecordOnlyAsync(CheckedMoveKeys keys, RedisKey witnesses, string id, InstancePublication p, WitnessIndex index, long code, PublishTarget target)
    {
        var transaction = _db.CreateTransaction();
        var unfenced = Guard(transaction, keys, witnesses, id, p);
        transaction.AddCondition(Condition.SetLengthEqual(keys.Tokens, target.Tokens));
        if (code == DestinationExists)
        {
            transaction.AddCondition(Condition.StringEqual(keys.Data, p.Value));
            transaction.AddCondition(target.Copy.Source.IsNull ? Condition.KeyNotExists(CopyRecord(keys)) : Condition.StringEqual(CopyRecord(keys), target.Copy.Source));
        }
        else
        {
            transaction.AddCondition(Condition.KeyNotExists(keys.Data));
        }

        if (await ExecuteAllAsync(transaction, RecordToken(transaction, keys, p, index)).ConfigureAwait(false))
        {
            return code;
        }

        return unfenced.WasSatisfied ? Unsettled : ExitFenced;
    }

    // The target as a refused watched publish reads it, with the server clock read after the life left.
    private readonly record struct PublishTarget(RedisValue Value, long Left, long Now, long Tokens, bool Live, CopyReading Copy);

    // The copy record and its life left, read before and after the copy's own life left.
    private readonly record struct CopyReading(RedisValue Source, long Before, long After);
}
