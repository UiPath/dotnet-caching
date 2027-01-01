namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    internal const int CheckedWatchAttempts = 32;
    internal const long DefaultCheckedTokenLifetime = 60_000;

    private const string ExecAbortReply = "EXECABORT";

    // ARGV 18 to 21 of the checked effect: identity only ('1') or a hash compared by its digest ('h'), the new fence and its life, and the marker set to the token. ARGV 22 the hash effect ('' for a string), 23 the count of its arguments, 24 the proven size at which the tokens are taken, then the arguments, then the members the token set must hold.
    // KEYS 8 the proven set of a write that takes it, and 9 the peer witnesses when they need room too. The take comes last: the server does not undo it when a later command fails. A proven token the side no longer holds was lost in a failover, and its witness must stay to show that, so it is dropped and not taken.
    private const string WriterOption = "1";
    private const string HashCompareOption = "h";

    private const string CheckedEffectScript = ControlLiveLua + WitnessDigestLua + HeldValueLua + HashEffectLua + """
        local function check(command, ...)
          local reply = redis.pcall(command, ...)
          if type(reply) == 'table' and reply.err then
            error("checked move command '" .. command .. "': " .. reply.err)
          end
          return reply
        end
        local function value(index)
          if ARGV[index] == '0' then return false end
          return ARGV[index + 1]
        end
        local function data_value(key)
          if ARGV[18] == 'h' then return held_value(key, digest_count(value(4))) end
          return check('GET', key)
        end
        local indexed = ARGV[15] ~= ''
        local journaled = #KEYS > 5 and not indexed
        local hash_op = ARGV[22]
        local members = 25 + tonumber(ARGV[23])
        local due = false
        local function preconditions()
          local control = live(KEYS[1], ARGV[1])
          if control == 'fenced' then return exit_fenced end
          if control == 'changed' then return 0 end
          if journaled and check('HEXISTS', KEYS[6], ARGV[13]) ~= 0 then return 3 end
          if check('SISMEMBER', KEYS[5], ARGV[11]) ~= 0 then return 2 end
          if ARGV[18] ~= '1' and (check('GET', KEYS[2]) ~= value(2)
            or data_value(KEYS[3]) ~= value(4)
            or check('GET', KEYS[4]) ~= value(6)) then return 0 end
          if ARGV[17] ~= '' and check('SCARD', KEYS[5]) ~= tonumber(ARGV[17]) then return 0 end
          for i = members, #ARGV do
            if check('SISMEMBER', KEYS[5], ARGV[i]) ~= 1 then return 0 end
          end
          if indexed and check('SCARD', KEYS[5]) >= tonumber(ARGV[16]) then return 4 end
          if KEYS[9] and check('SCARD', KEYS[9]) >= tonumber(ARGV[16]) then return 4 end
          due = KEYS[8] and check('SCARD', KEYS[8]) >= tonumber(ARGV[24])
          return 1
        end
        local read_ok, decision = pcall(preconditions)
        if not read_ok then return {-2, decision} end
        if decision ~= 1 then return decision end
        if journaled then check('HSET', KEYS[6], ARGV[13], ARGV[14]) end
        if indexed then check('SADD', KEYS[6], ARGV[15]) end
        local next = value(8)
        if not next then
          check('DEL', KEYS[3])
        elseif hash_op ~= '' then
          hash_effect(KEYS[3], hash_op, 25, members - 1, ARGV[10])
        elseif ARGV[10] == '-1' then
          check('SET', KEYS[3], next)
        else
          check('SET', KEYS[3], next, 'PX', ARGV[10])
        end
        if ARGV[19] ~= '' then check('SET', KEYS[2], ARGV[19], 'PX', ARGV[20]) end
        if ARGV[21] == '1' then check('SET', KEYS[4], ARGV[11]) end
        check('SADD', KEYS[5], ARGV[11])
        if indexed and KEYS[7] then track_added(check, KEYS[5], KEYS[7], ARGV[11]) end
        if journaled or indexed then
          check('PERSIST', KEYS[5])
        elseif check('PEXPIRE', KEYS[5], ARGV[12]) ~= 1 then
          error("checked move command 'PEXPIRE': could not retain the token set")
        end
        if not due then return 1 end
        local taken = {}
        for _, token in ipairs(check('SMEMBERS', KEYS[8])) do
          if check('SISMEMBER', KEYS[5], token) == 1 then taken[#taken + 1] = token end
        end
        check('DEL', KEYS[8])
        return {1, taken}
        """;

    private const string CheckContractTokenScript = """
        local value = redis.call('GET', KEYS[1])
        if ARGV[1] == '0' then
          if value then return 0 end
        elseif value ~= ARGV[2] then return 0 end
        if redis.call('SISMEMBER', KEYS[2], ARGV[3]) == tonumber(ARGV[4]) then return 1 end
        return 0
        """;

    private const string ReplaceContractIntentScript = """
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
        return 1
        """;

    private const string SettleContractIntentScript = """
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', ARGV[4])
        redis.call('ZADD', KEYS[2], ARGV[5], ARGV[6])
        redis.call('PEXPIRE', KEYS[2], ARGV[3])
        redis.call('PEXPIRE', KEYS[3], ARGV[3])
        return redis.call('HDEL', KEYS[1], ARGV[1])
        """;

    private const string DeleteSettledTokenBatchScript = """
        if redis.call('HLEN', KEYS[1]) ~= 0 then return 0 end
        for i = 3, #KEYS do redis.call('DEL', KEYS[i]) end
        redis.call('ZREM', KEYS[2], unpack(ARGV))
        return 1
        """;

    internal static void ValidateCheckedEffect(CheckedMoveExpectation expected, long lifetime, string token, long tokenLifetime)
    {
        CheckLife(lifetime, nameof(lifetime));
        ArgumentException.ThrowIfNullOrEmpty(expected.Id);
        ArgumentException.ThrowIfNullOrEmpty(token);
        ArgumentOutOfRangeException.ThrowIfLessThan(tokenLifetime, 1);
    }

    internal static bool CheckedWriteWasNotSent(Exception exception) =>
        exception is OperationCanceledException or RedisCommandException ||
        (exception is RedisTimeoutException or RedisConnectionException && !WriteMayHaveBeenSent(exception));

    /// <summary>A server at its memory limit that refuses a command that would add to it (OOM); reads and deletes still run.</summary>
    internal static bool IsMemoryRefusal(Exception exception) => exception is RedisServerException && exception.Message.Contains("OOM ", StringComparison.Ordinal);

    /// <summary>Whether a conditional write's command is proven never to have run: one that <see cref="CheckedWriteWasNotSent"/> says was not sent, or whose EVAL the server refused, which runs no part of the script.</summary>
    internal static bool ConditionalWriteWasNotSent(Exception exception) =>
        CheckedWriteWasNotSent(exception) || RedisUtils.ScriptNeverRan(exception);

    internal static bool QueueAborted(Exception exception) =>
        exception is RedisServerException && exception.Message.StartsWith(ExecAbortReply, StringComparison.OrdinalIgnoreCase);

    /// <summary>Whether a server queues a transaction of deletes under a full memory, by what it reports of itself: Redis from 7.4, Valkey from 8.1 by its own version. Any other product, and any version that does not parse, is taken to refuse them.</summary>
    internal static bool QueuesDeletes(ProductVariant product, string? productVersion, Version? serverVersion) => product switch
    {
        ProductVariant.Redis => serverVersion is { } version && version >= QueuedDeleteMinimum,
        ProductVariant.Valkey => Version.TryParse(productVersion, out var version) && version >= ValkeyQueuedDeleteMinimum,
        _ => false,
    };

    internal Task<CheckedMoveResult> CheckedEffectAsync(
        CheckedMoveKeys keys,
        CheckedMoveExpectation expected,
        RedisValue value,
        long lifetime,
        string token,
        TimeProvider? timeProvider = null,
        long tokenLifetime = DefaultCheckedTokenLifetime,
        CheckedJournalWrite? journal = null,
        CancellationToken cancellationToken = default)
    {
        ValidateCheckedEffect(expected, lifetime, token, tokenLifetime);
        return CheckedEffectCoreAsync(keys, expected, value, lifetime, token, timeProvider, tokenLifetime, journal, null, cancellationToken);
    }

    internal Task<CheckedMoveResult> PersistentCheckedEffectAsync(
        CheckedMoveKeys keys,
        CheckedMoveExpectation expected,
        RedisValue value,
        long lifetime,
        string token,
        WitnessIndex index,
        TimeProvider timeProvider,
        CancellationToken cancellationToken,
        Func<bool>? owned = null,
        CheckedBump? bump = null,
        InstanceHashEffect? hash = null)
    {
        CheckLife(lifetime, nameof(lifetime));
        ArgumentException.ThrowIfNullOrEmpty(expected.Id);
        ArgumentException.ThrowIfNullOrEmpty(token);
        RequireIndexName(index);
        if (bump is { } replaced && (replaced.FenceLife < 1 || replaced.Fence.IsNullOrEmpty))
        {
            throw new ArgumentException("A bump needs a new fence that lives at least 1 ms.", nameof(bump));
        }

        return CheckedEffectCoreAsync(keys, expected, value, lifetime, token, timeProvider, null, null, index, cancellationToken, owned, bump, hash);
    }

    internal async Task DeleteCheckedTokenSetsAsync(IEnumerable<RedisKey> tokenSets, CancellationToken cancellationToken)
    {
        foreach (var key in tokenSets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await _db.KeyDeleteAsync(key, Master).ConfigureAwait(false);
        }
    }

    internal async Task<bool> DeleteSettledTokenBatchAsync(RedisKey journal, RedisKey inventory, RedisValue[] members)
    {
        var tokenKeys = Array.ConvertAll(members, static member => (RedisKey)(byte[]?)member);
        var reply = await EvaluateAsync(DeleteSettledTokenBatchScript, [journal, inventory, .. tokenKeys], members).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == Written;
        }

        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashLengthEqual(journal, 0));
        return await ExecuteAllAsync(transaction,
        [
            transaction.KeyDeleteAsync(tokenKeys, Master),
            transaction.SortedSetRemoveAsync(inventory, members, Master),
        ]).ConfigureAwait(false);
    }

    internal async Task<bool> CheckedTokenAgreesAsync(RedisKey data, RedisKey tokens, string token, RedisValue value, bool present = true)
    {
        var reply = await EvaluateAsync(CheckContractTokenScript, [data, tokens], [value.IsNull ? "0" : "1", value.IsNull ? RedisValue.EmptyString : value, token, present ? "1" : "0"]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply == 1;
        }

        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.StringEqual(data, value));
        transaction.AddCondition(present ? Condition.SetContains(tokens, token) : Condition.SetNotContains(tokens, token));
        var stored = transaction.StringGetAsync(data, Master);
        return await transaction.ExecuteAsync(Master).ConfigureAwait(false) &&
            await stored.ConfigureAwait(false) == value;
    }

    internal async Task<long> SettleContractIntentAsync(
        RedisKey journal, RedisKey inventory, RedisValue field, RedisValue evidence, RedisKey tokens, long retryMilliseconds, long now)
    {
        var deadline = now + retryMilliseconds;
        RedisValue tokenName = (byte[]?)tokens;
        var reply = await EvaluateAsync(SettleContractIntentScript, [journal, inventory, tokens], [field, evidence, retryMilliseconds, now, deadline, tokenName]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(journal, field, evidence));
        return await ExecuteAllAsync(transaction,
        [
            transaction.SortedSetRemoveRangeByScoreAsync(inventory, double.NegativeInfinity, now, flags: Master),
            transaction.SortedSetAddAsync(inventory, tokenName, deadline, flags: Master),
            transaction.ExecuteAsync("PEXPIRE", [inventory, retryMilliseconds], Master),
            transaction.ExecuteAsync("PEXPIRE", [tokens, retryMilliseconds], Master),
            transaction.HashDeleteAsync(journal, field, Master),
        ]).ConfigureAwait(false) ? Written : ExpectationFailed;
    }

    internal async Task<long> ReplaceContractIntentAsync(RedisKey journal, string field, string original, string updated)
    {
        var reply = await EvaluateAsync(ReplaceContractIntentScript, [journal], [field, original, updated]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(journal, field, original));
        var write = transaction.HashSetAsync(journal, field, updated, flags: Master);
        return await ExecuteAllAsync(transaction, [write]).ConfigureAwait(false) ? Written : ExpectationFailed;
    }

    /// <summary>Whether the primary leaves a write unanswered: the client hides what the server refused at queue time behind EXECABORT, so a write sent alone to the same primary shows it.</summary>
    internal async Task<bool> WriteLeavesSideUnansweredAsync(RedisKey key, bool memoryBound = true) => await WriteRefusalAsync(key, memoryBound).ConfigureAwait(false) is not null;

    /// <summary>The error a write of nothing to <paramref name="key"/> gets when the primary cannot serve it, else null; the write leaves any value, life or absence as it is.</summary>
    internal async Task<Exception?> WriteRefusalAsync(RedisKey key, bool memoryBound = true)
    {
        try
        {
            if (memoryBound || !QueuesDeletes(key))
            {
                _ = await _db.StringSetRangeAsync(key, 0, RedisValue.EmptyString, Master).ConfigureAwait(false);
            }
            else
            {
                _ = await _db.HashDeleteAsync(key, RedisValue.EmptyString, Master).ConfigureAwait(false);
            }

            return null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return InstanceSourceBreaker.LeavesSideUnanswered(ex) ? ex : null;
        }
        catch (RedisCommandException)
        {
            // A command map without SETRANGE refuses the probe in the client; no server refusal is known then.
            return null;
        }
    }

    private static bool WriteMayHaveBeenSent(Exception exception) => exception switch
    {
        RedisTimeoutException timeout => timeout.Commandstatus is CommandStatus.Sent or CommandStatus.Unknown,
        RedisConnectionException connection => !ServerBarrier.NotSent(connection) && connection.CommandStatus is CommandStatus.Sent or CommandStatus.Unknown,
        _ => false,
    };

    private static bool IsCheckedExecFailure(Exception exception) =>
        exception is RedisServerException ex &&
        (QueueAborted(ex) || RedisUtils.IsDenied(ex) || ex.Message.StartsWith("ERR EXEC without MULTI", StringComparison.OrdinalIgnoreCase));

    private static CheckedMoveResult ReadCheckedReply(RedisResult reply)
    {
        if (reply.Resp2Type == ResultType.Array && (RedisResult[]?)reply is [var code, var detail])
        {
            return (long)code == Written
                ? new CheckedMoveResult(CheckedMoveOutcome.Applied) { Taken = (RedisValue[]?)detail }
                : new CheckedMoveResult(CheckedMoveOutcome.Refused, (string?)detail);
        }

        return (long)reply switch
        {
            1 => new CheckedMoveResult(CheckedMoveOutcome.Applied),
            2 => new CheckedMoveResult(CheckedMoveOutcome.AlreadyApplied),
            3 => new CheckedMoveResult(CheckedMoveOutcome.Busy, BusyReason: CheckedMoveResult.JournalPending),
            4 => new CheckedMoveResult(CheckedMoveOutcome.Busy, BusyReason: CheckedMoveResult.TokenCapacity),
            ExitFenced => new CheckedMoveResult(CheckedMoveOutcome.Refused, InstanceWriteResult.ExitFenced),
            _ => new CheckedMoveResult(CheckedMoveOutcome.Refused),
        };
    }

    private static Task<bool> QueueCheckedDataEffect(ITransaction transaction, RedisKey key, RedisValue value, long lifetime)
    {
        if (value.IsNull)
        {
            return transaction.KeyDeleteAsync(key, Master);
        }

        TimeSpan? expiry = lifetime == NoExpiry ? null : TimeSpan.FromMilliseconds(lifetime);
        return transaction.StringSetAsync(key, value, expiry, When.Always, Master);
    }

    private static RedisKey[] CheckedMetadataKeys(CheckedJournalWrite? journal, WitnessIndex? index)
    {
        if (journal is { } intent)
        {
            return [intent.Key];
        }

        return index switch
        {
            { Digest: { } digest, Room: { PeerWitnesses: { } witnesses } room } first => [first.Key, digest, room.Proven, witnesses],
            { Digest: { } digest, Room: { } room } last => [last.Key, digest, room.Proven],
            { Digest: { } digest } digested => [digested.Key, digest],
            { } inventory => [inventory.Key],
            _ => [],
        };
    }

    private static Task QueueCheckedMetadata(ITransaction transaction, CheckedJournalWrite? journal, WitnessIndex? index)
    {
        if (journal is { } intent)
        {
            return transaction.HashSetAsync(intent.Key, intent.Field, intent.Payload, flags: Master);
        }

        return index switch
        {
            { Digest: { } digest } digested => Task.WhenAll(transaction.SetAddAsync(digested.Key, digested.Member, Master), transaction.KeyDeleteAsync(digest, Master)),
            { } inventory => transaction.SetAddAsync(inventory.Key, inventory.Member, Master),
            _ => Task.CompletedTask,
        };
    }

    // The conditions of a watched checked effect: the expectation, a token not yet recorded, and the token set's size and members when the expectation names them.
    private static ConditionResult[] CheckedConditions(ITransaction transaction, CheckedMoveKeys keys, CheckedMoveExpectation expected, string token)
    {
        ConditionResult[] sized = expected.Tokens is { } size ? [transaction.AddCondition(Condition.SetLengthEqual(keys.Tokens, size))] : [];
        ConditionResult[] held = [.. (expected.Members ?? []).Select(member => transaction.AddCondition(Condition.SetContains(keys.Tokens, member)))];
        ConditionResult[] copies = expected.IdentityOnly
            ? []
            :
            [
                transaction.AddCondition(Condition.StringEqual(keys.Fence, expected.Fence)),
                transaction.AddCondition(Condition.StringEqual(keys.Data, expected.Data)),
                transaction.AddCondition(Condition.StringEqual(keys.Marker, expected.Marker)),
            ];
        return
        [
            transaction.AddCondition(Condition.HashEqual(keys.Control, StateFields.Id, expected.Id)),
            .. copies,
            transaction.AddCondition(Condition.SetNotContains(keys.Tokens, token)),
            .. sized,
            .. held,
        ];
    }

    // A writer's new fence and, when it marks, its token as the marker, queued in the same transaction as the effect.
    private static Task QueueCheckedBump(ITransaction transaction, CheckedMoveKeys keys, CheckedBump? bump, string token)
    {
        if (bump is not { } replaced)
        {
            return Task.CompletedTask;
        }

        var fence = transaction.StringSetAsync(keys.Fence, replaced.Fence, TimeSpan.FromMilliseconds(replaced.FenceLife), When.Always, Master);
        return replaced.Mark ? Task.WhenAll(fence, transaction.StringSetAsync(keys.Marker, token, null, When.Always, Master)) : fence;
    }

    // What the connection already knows of the primary that gets the probe; no round trip.
    private bool QueuesDeletes(RedisKey key)
    {
        try
        {
            var product = _db.Multiplexer.GetServer(key, flags: Master).GetProductVariant(out var productVersion);
            return QueuesDeletes(product, productVersion, _serverVersion);
        }
        catch (Exception ex) when (ex is RedisException or InvalidOperationException)
        {
            return false;
        }
    }

    // An EXEC the server aborted or denied applied nothing, and a primary that refused the queued command leaves its side unanswered; any other failure leaves the outcome unknown.
    private async Task<CheckedMoveResult> FailedExecAsync(Exception exception, RedisKey near)
    {
        if (exception is RedisServerException server && (QueueAborted(server) || RedisUtils.IsDenied(server)))
        {
            var unanswered = QueueAborted(server) && await WriteLeavesSideUnansweredAsync(near).ConfigureAwait(false);
            return new CheckedMoveResult(CheckedMoveOutcome.Refused, exception.Message) { Unanswered = unanswered };
        }

        return new CheckedMoveResult(CheckedMoveOutcome.Unknown, exception.Message) { Unanswered = WriteMayHaveBeenSent(exception) };
    }

    private async Task<CheckedMoveResult> CheckedEffectCoreAsync(
        CheckedMoveKeys keys,
        CheckedMoveExpectation expected,
        RedisValue value,
        long lifetime,
        string token,
        TimeProvider? timeProvider,
        long? tokenLifetime,
        CheckedJournalWrite? journal,
        WitnessIndex? index,
        CancellationToken cancellationToken,
        Func<bool>? owned = null,
        CheckedBump? bump = null,
        InstanceHashEffect? hash = null)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (UsesScripts)
        {
            RequireOwnership(owned);
            return await CheckedScriptAsync(keys, expected, value, lifetime, token, tokenLifetime, journal, index, bump, hash).ConfigureAwait(false);
        }

        if (hash is not null)
        {
            return new CheckedMoveResult(CheckedMoveOutcome.Refused, CheckedMoveResult.HashScriptsRequired);
        }

        var clock = timeProvider ?? TimeProvider.System;
        for (var attempt = 0; attempt < CheckedWatchAttempts; attempt++)
        {
            RequireOwnership(owned);
            if (await TryCheckedEffectAsync(keys, expected, value, lifetime, token, tokenLifetime, journal, index, bump).ConfigureAwait(false) is { } result)
            {
                return result;
            }

            if (attempt + 1 < CheckedWatchAttempts)
            {
                var delay = TimeSpan.FromMilliseconds(1 << Math.Min(attempt, 5));
                await Task.Delay(delay, clock, cancellationToken).ConfigureAwait(false);
            }
        }

        return new CheckedMoveResult(CheckedMoveOutcome.Busy, BusyReason: CheckedMoveResult.WatchContention);
    }

    private async Task<CheckedMoveResult> CheckedScriptAsync(
        CheckedMoveKeys keys,
        CheckedMoveExpectation expected,
        RedisValue value,
        long lifetime,
        string token,
        long? tokenLifetime,
        CheckedJournalWrite? journal,
        WitnessIndex? index,
        CheckedBump? bump,
        InstanceHashEffect? hash)
    {
        static RedisValue Present(RedisValue value) => value.IsNull ? "0" : "1";
        static RedisValue Argument(RedisValue value) => value.IsNull ? RedisValue.EmptyString : value;
        static RedisValue Option(bool on) => on ? WriterOption : RedisValue.EmptyString;
        static RedisValue Compare(CheckedMoveExpectation expected) => expected switch
        {
            { IdentityOnly: true } => WriterOption,
            { Hash: true } => HashCompareOption,
            _ => RedisValue.EmptyString,
        };
        var hashArguments = hash?.ScriptArguments() ?? [];
        try
        {
            var reply = await _db.ScriptEvaluateAsync(
                CheckedEffectScript,
                [keys.Control, keys.Fence, keys.Data, keys.Marker, keys.Tokens, .. CheckedMetadataKeys(journal, index)],
                [
                    expected.Id, Present(expected.Fence), Argument(expected.Fence), Present(expected.Data), Argument(expected.Data),
                    Present(expected.Marker), Argument(expected.Marker), Present(value), Argument(value), Ttl(lifetime), token,
                    tokenLifetime is { } ttl ? ttl : RedisValue.EmptyString,
                    journal?.Field ?? RedisValue.EmptyString, journal?.Payload ?? RedisValue.EmptyString,
                    index?.Member ?? RedisValue.EmptyString, WitnessTokenLimit, expected.Tokens ?? RedisValue.EmptyString,
                    Compare(expected), bump?.Fence ?? RedisValue.EmptyString,
                    bump is { } bumped ? bumped.FenceLife : RedisValue.EmptyString, Option(bump is { Mark: true }),
                    hash?.Letter ?? RedisValue.EmptyString, hashArguments.Length, CompactAt, .. hashArguments,
                    .. expected.Members ?? [],
                ],
                Master).ConfigureAwait(false);
            return ReadCheckedReply(reply);
        }
        catch (RedisServerException ex) when (ex.Message.Contains("checked move command '", StringComparison.Ordinal))
        {
            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ex.Message);
        }
        catch (RedisServerException ex) when (RedisUtils.IsDenied(ex))
        {
            return new CheckedMoveResult(CheckedMoveOutcome.Refused, ex.Message);
        }
        catch (Exception ex) when (WriteMayHaveBeenSent(ex))
        {
            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ex.Message) { Unanswered = true };
        }
    }

    private async Task<CheckedMoveResult?> TryCheckedEffectAsync(
        CheckedMoveKeys keys,
        CheckedMoveExpectation expected,
        RedisValue value,
        long lifetime,
        string token,
        long? tokenLifetime,
        CheckedJournalWrite? journal,
        WitnessIndex? index,
        CheckedBump? bump)
    {
        var transaction = _db.CreateTransaction();
        var checks = CheckedConditions(transaction, keys, expected, token);
        var unfenced = RequireUnfenced(transaction, keys.Control);
        var journalClear = journal is { } entry ? transaction.AddCondition(Condition.HashNotExists(entry.Key, entry.Field)) : null;
        var hasRoom = index.HasValue ? transaction.AddCondition(Condition.SetLengthLessThan(keys.Tokens, WitnessTokenLimit)) : null;
        var metadata = QueueCheckedMetadata(transaction, journal, index);
        var effect = QueueCheckedDataEffect(transaction, keys.Data, value, lifetime);
        var bumped = QueueCheckedBump(transaction, keys, bump, token);
        var add = transaction.SetAddAsync(keys.Tokens, token, Master);
        var expires = !journal.HasValue && tokenLifetime.HasValue;
        var expiry = expires ? transaction.ExecuteAsync("PEXPIRE", [keys.Tokens, tokenLifetime.GetValueOrDefault()], Master) : null;
        Task retain = expiry ?? (Task)transaction.KeyExpireAsync(keys.Tokens, (TimeSpan?)null, flags: Master);
        bool executed;
        try
        {
            executed = await transaction.ExecuteAsync(Master).ConfigureAwait(false);
        }
        catch (Exception ex) when (WriteMayHaveBeenSent(ex) || IsCheckedExecFailure(ex))
        {
            // The client also faults the queued tasks when the transaction itself fails.
            _ = effect.Exception;
            _ = bumped.Exception;
            _ = add.Exception;
            _ = retain.Exception;
            _ = metadata.Exception;
            return await FailedExecAsync(ex, keys.Tokens).ConfigureAwait(false);
        }

        if (!executed)
        {
            if (!unfenced.WasSatisfied)
            {
                return new CheckedMoveResult(CheckedMoveOutcome.Refused, InstanceWriteResult.ExitFenced);
            }

            return await RefusedCheckedEffectAsync(keys, expected.Id, token, checks, journal, journalClear, hasRoom).ConfigureAwait(false);
        }

        try
        {
            await Task.WhenAll(metadata, effect, bumped, add, retain).ConfigureAwait(false);
            if (expiry is not null && (long)await expiry.ConfigureAwait(false) != 1)
            {
                return new CheckedMoveResult(CheckedMoveOutcome.Unknown, "PEXPIRE did not retain the checked move token set.");
            }

            return new CheckedMoveResult(CheckedMoveOutcome.Applied);
        }
        catch (Exception ex) when (ex is RedisServerException || WriteMayHaveBeenSent(ex))
        {
            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ex.Message) { Unanswered = ex is not RedisServerException || InstanceSourceBreaker.LeavesSideUnanswered(ex) };
        }
    }

    private async Task<CheckedMoveResult?> RefusedCheckedEffectAsync(
        CheckedMoveKeys keys, string id, string token, ConditionResult[] checks, CheckedJournalWrite? journal, ConditionResult? journalClear, ConditionResult? hasRoom)
    {
        var matches = checks.All(static check => check.WasSatisfied);
        if (journalClear?.WasSatisfied != false && hasRoom?.WasSatisfied != false && matches)
        {
            return null;
        }

        if (journal is { } intent && await _db.HashExistsAsync(intent.Key, intent.Field, Master).ConfigureAwait(false))
        {
            return new CheckedMoveResult(CheckedMoveOutcome.Busy, BusyReason: CheckedMoveResult.JournalPending);
        }

        if (await _db.HashGetAsync(keys.Control, StateFields.Id, Master).ConfigureAwait(false) == id &&
            await _db.SetContainsAsync(keys.Tokens, token, Master).ConfigureAwait(false))
        {
            return new CheckedMoveResult(CheckedMoveOutcome.AlreadyApplied);
        }

        return matches && hasRoom?.WasSatisfied == false
            ? new CheckedMoveResult(CheckedMoveOutcome.Busy, BusyReason: CheckedMoveResult.TokenCapacity)
            : new CheckedMoveResult(CheckedMoveOutcome.Refused);
    }
}
