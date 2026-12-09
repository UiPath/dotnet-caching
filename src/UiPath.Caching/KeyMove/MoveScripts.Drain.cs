using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>
/// The control-checked scripts of the drain switch for set caches and streams. Each takes its data key and the control record of that key's slot, so it
/// runs on one slot of one server. They have no transaction fallback: a server that refuses scripts gets <see cref="DrainScriptsRequiredException"/>.
/// Each refuses with <see cref="ExitFenced"/> on a control fenced for an exit.
/// </summary>
internal sealed partial class MoveScripts
{
    internal const long DrainSideMismatch = -2;
    internal const long DrainNotDurable = -3;
    internal const long DrainCountChanged = -4;
    internal const long DrainBadArgument = -8;
    internal const long StreamNotDrained = 0;
    internal const long StreamAbsent = 2;

    /// <summary>A refresh that keeps the key's expiration as it is.</summary>
    internal const long KeepExpiry = 0;

    /// <summary>The most members one SREMC call or fields one XADDC call takes, so the script's <c>unpack</c> stays within the Lua stack.</summary>
    internal const int MaxDrainMembers = 1000;

    internal const string DrainMarkPrefix = "sd:";

    // SPRESENT, on the other side. KEYS 1 set, 2 ctl. ARGV 1 id, 2 side, 3 member, 4 px (-1 persist, 0 keep, else ms).
    // Returns the code and the set's remaining life in ms after the refresh (PTTL: -1 none, -2 no set).
    internal const string SetPresentScript = DrainPrefix + ExtendOnly + """
        if ARGV[2] == target(c) then return -2 end
        local px = whole(ARGV[4])
        if not px then return -8 end
        local present = redis.call('SISMEMBER', KEYS[1], ARGV[3])
        local exists = redis.call('EXISTS', KEYS[1])
        if exists == 1 then
          if px == -1 then redis.call('PERSIST', KEYS[1]) elseif px > 0 then extend(KEYS[1], px) end
        end
        local life = redis.call('PTTL', KEYS[1])
        if present == 1 then return {1, life} end
        if exists == 1 then return {0, life} end
        return {2, life}
        """;

    // SADDC, on the target. KEYS 1 set, 2 ctl. ARGV 1 id, 2 side, 3 member, 4 px, 5 mode ('max' while the other side may exist, else 'set').
    internal const string SetAddScript = DrainPrefix + ExtendOnly + $$"""
        if ARGV[2] ~= target(c) then return -2 end
        local px = whole(ARGV[4])
        if not px then return -8 end
        local existed = redis.call('EXISTS', KEYS[1])
        local added = redis.call('SADD', KEYS[1], ARGV[3])
        if px == -1 then redis.call('PERSIST', KEYS[1])
        elseif px > 0 then
          if existed == 0 or ARGV[5] == '{{ReplaceMode}}' then redis.call('PEXPIRE', KEYS[1], px) else extend(KEYS[1], px) end
        end
        return added
        """;

    // SEXPC, either side. KEYS 1 set, 2 ctl. ARGV 1 id, 2 side, 3 px, 4 mode.
    internal const string SetExpireScript = DrainPrefix + ExtendOnly + $$"""
        local px = whole(ARGV[3])
        if not px then return -8 end
        if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
        if px == -1 then redis.call('PERSIST', KEYS[1])
        elseif px > 0 then
          if ARGV[4] == '{{ReplaceMode}}' then redis.call('PEXPIRE', KEYS[1], px) else extend(KEYS[1], px) end
        end
        return 1
        """;

    // SREMC, either side. KEYS 1 set, 2 ctl. ARGV 1 id, 2 side, 3.. members.
    internal const string SetRemoveScript = DrainPrefix + """
        return redis.call('SREM', KEYS[1], unpack(ARGV, 3))
        """;

    // SDELD, the other side after an approved discard. KEYS 1 set, 2 ctl. ARGV 1 id, 2 side, 3 approved count.
    internal const string SetDiscardScript = DrainPrefix + """
        if ARGV[2] == target(c) then return -2 end
        local count = whole(ARGV[3])
        if not count or count < 0 then return -8 end
        if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
        if redis.call('SCARD', KEYS[1]) ~= count then return -4 end
        redis.call('UNLINK', KEYS[1])
        return 1
        """;

    // XADDC, the target only. KEYS 1 stream, 2 ctl. ARGV 1 id, 2 side, 3 maxlen ('' none), 4 approx ('1' or '0'), 5.. field and value pairs.
    internal const string StreamAddScript = DrainPrefix + """
        if ARGV[2] ~= target(c) then return -2 end
        if ARGV[3] ~= '' then
          local max = whole(ARGV[3])
          if not max or max < 0 then return -8 end
        end
        if ARGV[3] == '' then return redis.call('XADD', KEYS[1], '*', unpack(ARGV, 5)) end
        if ARGV[4] == '1' then return redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[3], '*', unpack(ARGV, 5)) end
        return redis.call('XADD', KEYS[1], 'MAXLEN', ARGV[3], '*', unpack(ARGV, 5))
        """;

    // STREAMRETIRE, the other side. KEYS 1 stream, 2 ctl. ARGV 1 id, 2 side, 3 approved entry count ('-' none), 4 approved pending total ('-' none),
    // 5.. pairs of an abandoned group name and the last-delivered id it was approved at. Checks in order: identity, durable, side, approval arguments,
    // absence, discard counts, drain test, delete. A group that moved off its approved id is live again. Entries with no live group (none, or every
    // one abandoned) are not drained: only a discard with both counts deletes them.
    internal const string StreamRetireScript = DrainPrefix + $$"""
        if ARGV[2] == target(c) then return -2 end
        local disc = (ARGV[3] ~= '{{NoApproval}}')
        local alen, apend = whole(ARGV[3]), whole(ARGV[4])
        if disc and ((not alen) or alen < 0 or (not apend) or apend < 0) then return -8 end
        if redis.call('EXISTS', KEYS[1]) == 0 then return 2 end
        local function flat(a) local m = {} for i = 1, #a, 2 do m[a[i]] = a[i + 1] end return m end
        local function idge(a, b)
          local am, as = string.match(a, '^(%d+)-(%d+)$')
          local bm, bs = string.match(b, '^(%d+)-(%d+)$')
          am, as, bm, bs = tonumber(am), tonumber(as), tonumber(bm), tonumber(bs)
          if am ~= bm then return am > bm end
          return as >= bs
        end
        local len = redis.call('XLEN', KEYS[1])
        local groups = redis.call('XINFO', 'GROUPS', KEYS[1])
        local last = nil
        if len > 0 then last = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)[1][1] end
        local approved = {}
        for i = 5, #ARGV - 1, 2 do approved[ARGV[i]] = ARGV[i + 1] end
        local pend, ok, live = 0, true, 0
        for _, gr in ipairs(groups) do
          local g = flat(gr)
          if approved[g['name']] ~= g['last-delivered-id'] then
            live = live + 1
            pend = pend + g['pending']
            if g['pending'] ~= 0 then ok = false end
            if len > 0 and not idge(g['last-delivered-id'], last) then ok = false end
          end
        end
        if len > 0 and live == 0 then ok = false end
        if disc then
          if len ~= alen or pend ~= apend then return -4 end
        elseif not ok then
          return 0
        end
        redis.call('UNLINK', KEYS[1])
        return 1
        """;

    // STREAMGRPDEL, the other side. KEYS 1 stream, 2 ctl. ARGV 1 id, 2 side, 3.. group names. Destroys the named groups and returns how many existed.
    internal const string StreamGroupsDestroyScript = DrainPrefix + """
        if ARGV[2] == target(c) then return -2 end
        if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
        local n = 0
        for i = 3, #ARGV do n = n + redis.call('XGROUP', 'DESTROY', KEYS[1], ARGV[i]) end
        return n
        """;

    // SDRAINSET, the per-stream, per-side mark on the state hash. KEYS 1 state. ARGV 1 id, 2 moveId, 3 dir, 4 field, 5 side, 6 count, 7 cleanup.
    internal const string DrainMarkScript = $$"""
        if string.sub(ARGV[4], 1, 3) ~= '{{DrainMarkPrefix}}' or (ARGV[5] ~= '{{DrainSides.Old}}' and ARGV[5] ~= '{{DrainSides.New}}') or #ARGV[4] > {{MaxDrainMarkBytes}} then return -8 end
        if string.sub(ARGV[4], -(#ARGV[5] + 1)) ~= ':' .. ARGV[5] then return -8 end
        local s = redis.call('HMGET', KEYS[1], '{{StateFields.Id}}', '{{StateFields.MoveId}}', '{{StateFields.Direction}}', '{{StateFields.Durable}}', '{{StateFields.NPop}}')
        if s[1] ~= ARGV[1] or s[4] ~= '1' then return -1 end
        if s[2] ~= ARGV[2] or s[3] ~= ARGV[3] then return -2 end
        if s[5] ~= '1' and ARGV[7] ~= '1' then return -8 end
        local v = ARGV[2] .. ':' .. ARGV[3] .. ':' .. ARGV[5] .. ':' .. ARGV[6]
        local old = redis.call('HGET', KEYS[1], ARGV[4])
        local own = ARGV[2] .. ':' .. ARGV[3] .. ':'
        if old and string.sub(old, 1, #own) == own then return 2 end
        redis.call('HSET', KEYS[1], ARGV[4], v)
        return 1
        """;

    private const string NoApproval = "-";
    private const long NoLife = -2;
    private const string ExtendMode = "max";
    private const string ReplaceMode = "set";
    private const string CommandMapDisabled = "This operation has been disabled in the command-map";
    private const string MaxDrainMarkBytes = "600";
    private const string NegativeMaxLength = "The length bound of a stream cannot be negative.";
    private const string DrainMarkTooLong = "The drain mark field of the stream is longer than " + MaxDrainMarkBytes + " bytes.";

    // The largest whole number a script takes: Lua prints a larger one in exponent form, and a deadline this far off still fits PEXPIRE.
    private const string MaxWhole = "99999999999999";

    // The target side of the control record c = HMGET ctl id dur np dir st xf ep, then the identity, durable and exit fence checks every drain script begins with.
    // A fenced control refuses with the exit fence reply, -18.
    private const string DrainPrefix = $$"""
        local function target(c)
          if c[3] == '0' then return '{{DrainSides.Old}}' end
          if c[4] == '{{MoverPasses.Forward}}' then return '{{DrainSides.New}}' end
          if c[5] == '{{KeyMoveStates.Preparing}}' then return '{{DrainSides.New}}' end
          return '{{DrainSides.Old}}'
        end
        local c = redis.call('HMGET', KEYS[2], '{{StateFields.Id}}', '{{StateFields.Durable}}', '{{StateFields.RecordNPop}}', '{{StateFields.Direction}}', '{{StateFields.State}}', '{{ExitFenceEpochField}}', '{{StateFields.Ep}}')
        if c[1] ~= ARGV[1] then return -1 end
        if c[2] ~= '1' then return -3 end
        if c[6] and tonumber(c[6]) > (tonumber(c[7]) or 0) then return -18 end
        local function whole(v)
          local n = tonumber(v)
          if n and n % 1 == 0 and n >= -1 and n <= {{MaxWhole}} then return n end
          return nil
        end

        """;

    // Extends the key's life to px only when it has an earlier deadline; a key with no deadline keeps none.
    private const string ExtendOnly = """
        local function extend(key, px)
          local cur = redis.call('PTTL', key)
          if cur >= 0 and cur < px then redis.call('PEXPIRE', key, px) end
        end

        """;

    private static readonly int MaxDrainMarkField = int.Parse(MaxDrainMarkBytes, System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>SPRESENT: tests the member on the other side and refreshes that side's life in the same step.</summary>
    /// <returns>The code, 1 present, 0 absent from an existing set, 2 no set, or -1 identity, -3 not durable, -2 the side is the target, -8 a bad px;
    /// and the set's remaining life after the refresh, as PTTL gives it.</returns>
    public async Task<DrainPresence> SetPresentAsync(RedisKey set, RedisKey control, string id, string side, RedisValue member, long px)
    {
        var reply = await DrainEvaluateAsync(SetPresentScript, [set, control], [id, side, member, px]).ConfigureAwait(false);
        return reply.Resp2Type == ResultType.Integer ? new DrainPresence((long)reply, NoLife) : new DrainPresence((long)reply[0], (long)reply[1]);
    }

    /// <summary>SADDC: adds the member on the target side.</summary>
    /// <param name="otherMayExist">Whether the other side may still exist; while it may, the target's life is only extended.</param>
    /// <returns>1 added, 0 already a member; -1 identity, -3 not durable, -2 the side is not the target.</returns>
    public Task<long> SetAddAsync(RedisKey set, RedisKey control, string id, string side, RedisValue member, long px, bool otherMayExist) =>
        DrainLongAsync(SetAddScript, set, control, [id, side, member, px, Mode(otherMayExist)]);

    /// <summary>SEXPC: refreshes the life of a set on either side.</summary>
    /// <returns>1 refreshed, 0 no set; -1 identity, -3 not durable.</returns>
    public Task<long> SetExpireAsync(RedisKey set, RedisKey control, string id, string side, long px, bool otherMayExist) =>
        DrainLongAsync(SetExpireScript, set, control, [id, side, px, Mode(otherMayExist)]);

    /// <summary>SREMC: removes members on either side.</summary>
    /// <returns>The number removed; -1 identity, -3 not durable.</returns>
    public Task<long> SetRemoveAsync(RedisKey set, RedisKey control, string id, string side, IReadOnlyList<RedisValue> members)
    {
        ArgumentNullException.ThrowIfNull(members);
        ArgumentOutOfRangeException.ThrowIfZero(members.Count);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(members.Count, MaxDrainMembers);
        return DrainLongAsync(SetRemoveScript, set, control, [id, side, .. members]);
    }

    /// <summary>SDELD: deletes the other side's set when it still holds the approved number of members.</summary>
    /// <returns>1 deleted, 0 no set; -4 the count changed; -1 identity, -3 not durable, -2 the side is the target.</returns>
    public Task<long> SetDiscardAsync(RedisKey set, RedisKey control, string id, string side, long approvedCount) =>
        DrainLongAsync(SetDiscardScript, set, control, [id, side, approvedCount]);

    /// <summary>XADDC: publishes on the target side only.</summary>
    /// <returns>The new entry id, or the refusal: -1 identity, -3 not durable, -2 the side is not the target, -8 a bound that is not a whole number.</returns>
    public async Task<DrainPublish> StreamAddAsync(RedisKey stream, RedisKey control, string id, string side, long? maxLength, bool approximate, IReadOnlyList<NameValueEntry> fields)
    {
        ArgumentNullException.ThrowIfNull(fields);
        ArgumentOutOfRangeException.ThrowIfZero(fields.Count);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(fields.Count, MaxDrainMembers);
        if (maxLength < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxLength), NegativeMaxLength);
        }

        var arguments = new RedisValue[4 + (2 * fields.Count)];
        arguments[0] = id;
        arguments[1] = side;
        arguments[2] = maxLength is { } max ? max : RedisValue.EmptyString;
        arguments[3] = approximate ? "1" : "0";
        for (var i = 0; i < fields.Count; i++)
        {
            arguments[4 + (2 * i)] = fields[i].Name;
            arguments[5 + (2 * i)] = fields[i].Value;
        }

        var reply = await DrainEvaluateAsync(StreamAddScript, [stream, control], arguments).ConfigureAwait(false);
        return reply.Resp2Type == ResultType.Integer ? new DrainPublish((long)reply, RedisValue.Null) : new DrainPublish(1, (RedisValue)reply);
    }

    /// <summary>STREAMRETIRE: deletes the other side's stream once drained, or once an approved discard still matches.</summary>
    /// <param name="discard">The approved entry count (XLEN) and pending total, or null for the drain test.</param>
    /// <param name="abandoned">Groups whose abandon is approved, each with the last-delivered id it was approved at; they are skipped by the drain test and the pending total only while they stay there.</param>
    /// <returns>1 deleted, 2 already absent, 0 not drained; -4 the approved counts changed; -1 identity, -3 not durable, -2 the side is the target.</returns>
    public Task<long> StreamRetireAsync(RedisKey stream, RedisKey control, string id, string side, (long Length, long Pending)? discard, IReadOnlyList<(string Group, string Position)> abandoned)
    {
        ArgumentNullException.ThrowIfNull(abandoned);
        RedisValue[] arguments =
        [
            id, side, discard is { } d ? (RedisValue)d.Length : NoApproval, discard is { } p ? (RedisValue)p.Pending : NoApproval, .. abandoned.SelectMany(a => new RedisValue[] { a.Group, a.Position }),
        ];
        return DrainLongAsync(StreamRetireScript, stream, control, arguments);
    }

    /// <summary>STREAMGRPDEL: destroys groups of the other side's stream, under the control record's identity.</summary>
    /// <returns>The number of groups destroyed; -1 identity, -3 not durable, -2 the side is the target.</returns>
    public Task<long> StreamGroupsDestroyAsync(RedisKey stream, RedisKey control, string id, string side, IReadOnlyList<string> groups)
    {
        ArgumentNullException.ThrowIfNull(groups);
        ArgumentOutOfRangeException.ThrowIfZero(groups.Count);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(groups.Count, MaxDrainMembers);
        return DrainLongAsync(StreamGroupsDestroyScript, stream, control, [id, side, .. groups.Select(g => (RedisValue)g)]);
    }

    /// <summary>SDRAINSET: marks one side of one stream drained, under the state's identity, move and direction.</summary>
    /// <param name="cleanup">A cleanup retire after a way back to off; only then may the state's <c>nPop</c> be 0.</param>
    /// <returns>1 set, 2 this move already has a mark and it is kept; -1 identity changed or not durable, -2 move or direction changed, -8 a bad field or <c>nPop</c> 0 without cleanup.</returns>
    public async Task<long> DrainMarkAsync(RedisKey state, string id, string moveId, string direction, string stream, string side, long count, bool cleanup)
    {
        var field = CheckDrainMarkField(stream, side);
        return (long)await DrainEvaluateAsync(DrainMarkScript, [state], [id, moveId, direction, field, side, count, cleanup ? "1" : "0"]).ConfigureAwait(false);
    }

    /// <summary>Throws when the mark field of the stream is too long to write, so a retire can check it before it deletes anything.</summary>
    internal static string CheckDrainMarkField(string stream, string side)
    {
        var field = DrainMarkField(stream, side);
        if (System.Text.Encoding.UTF8.GetByteCount(field) > MaxDrainMarkField)
        {
            throw new ArgumentOutOfRangeException(nameof(stream), DrainMarkTooLong);
        }

        return field;
    }

    /// <summary>The state field of the drain mark of one side of a stream.</summary>
    internal static string DrainMarkField(string stream, string side) => $"{DrainMarkPrefix}{stream}:{side}";

    private static RedisValue Mode(bool otherMayExist) => otherMayExist ? ExtendMode : ReplaceMode;

    // A refusal of the EVAL itself: by the server, or by the client's command map. Any other client refusal, such as a cross-slot call, is a bug of the
    // caller and reaches it as it is.
    private static bool EvalRefused(Exception ex) => ex switch
    {
        RedisServerException => RedisUtils.ScriptNeverRan(ex),
        RedisCommandException command => command.Message.StartsWith(CommandMapDisabled, StringComparison.Ordinal),
        _ => false,
    };

    private async Task<long> DrainLongAsync(string script, RedisKey key, RedisKey control, RedisValue[] arguments) =>
        (long)await DrainEvaluateAsync(script, [key, control], arguments).ConfigureAwait(false);

    private async Task<RedisResult> DrainEvaluateAsync(string script, RedisKey[] keys, RedisValue[] arguments)
    {
        if (!UsesScripts)
        {
            throw new DrainScriptsRequiredException();
        }

        try
        {
            return await _db.ScriptEvaluateAsync(script, keys, arguments, Master).ConfigureAwait(false);
        }
        catch (Exception ex) when (EvalRefused(ex))
        {
            throw new DrainScriptsRequiredException(ex);
        }
    }
}
