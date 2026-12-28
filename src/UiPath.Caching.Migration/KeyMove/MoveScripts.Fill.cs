namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    // KEYS 1 control, 2 data, 3 marker, 4 tokens, 5 token digest, 6 fence.
    // ARGV 1 id, 2 the size of the token set, 3 its digest sum ('' when the members name it), 4 the value, 5 life, 6 the new fence, 7 its life, 8 the hash effect ('' for a string), 9 the count of its arguments, then the arguments, then the members the token set must hold.
    // -18 the exit fence, -1 the identity changed, 2 the key holds a value or a marker, 0 the token set changed, 1 stored.
    // It leaves no token, so the move finds the value by its scan, as it finds one of an older state. A fence is only replaced: with none there, no promotion is in flight.
    private const string FillCopiesScript = ControlLiveLua + HashEffectLua + """
        local control = live(KEYS[1], ARGV[1])
        if control == 'fenced' then return exit_fenced end
        if control ~= 'live' then return -1 end
        if redis.call('EXISTS', KEYS[2], KEYS[3]) ~= 0 then return 2 end
        if redis.call('SCARD', KEYS[4]) ~= tonumber(ARGV[2]) then return 0 end
        if ARGV[3] ~= '' then
          local digest = redis.call('HMGET', KEYS[5], 'n', 's')
          if digest[1] ~= ARGV[2] or digest[2] ~= ARGV[3] then return 0 end
        end
        local members = 10 + tonumber(ARGV[9])
        for i = members, #ARGV do
          if redis.call('SISMEMBER', KEYS[4], ARGV[i]) ~= 1 then return 0 end
        end
        if ARGV[8] ~= '' then
          hash_effect(KEYS[2], ARGV[8], 10, members - 1, ARGV[5])
        elseif ARGV[5] == '-1' then
          redis.call('SET', KEYS[2], ARGV[4])
        else
          redis.call('SET', KEYS[2], ARGV[4], 'PX', ARGV[5])
        end
        redis.call('SET', KEYS[6], ARGV[6], 'PX', ARGV[7], 'XX')
        return 1
        """;

    /// <summary>FILLC: stores a generated value in a two-copy state while the key holds nothing and its token set is the one of <paramref name="evidence"/>; a hash needs scripts.</summary>
    internal async Task<long> FillCopiesAsync(InstanceKeyRecords records, FillEvidence evidence, RedisValue value, InstanceHashEffect? hash, long px, CheckedBump bump)
    {
        CheckLife(px, nameof(px));
        var keys = records.Effect;
        var hashArguments = hash?.ScriptArguments() ?? [];
        var reply = await EvaluateAsync(
            FillCopiesScript,
            [keys.Control, keys.Data, keys.Marker, keys.Tokens, records.TokenDigest, keys.Fence],
            [
                evidence.Id, evidence.Tokens, evidence.Digest ?? RedisValue.EmptyString, value, Ttl(px), bump.Fence, bump.FenceLife,
                hash?.Letter ?? RedisValue.EmptyString, hashArguments.Length, .. hashArguments, .. evidence.Members,
            ]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return hash is null ? await WatchedAsync(() => TryFillCopiesAsync(records, evidence, value, px, bump)).ConfigureAwait(false) : HashScriptsRequired;
    }

    // Null when a watched key changed while every condition held, so the fill is tried again.
    private async Task<long?> TryFillCopiesAsync(InstanceKeyRecords records, FillEvidence evidence, RedisValue value, long px, CheckedBump bump)
    {
        var keys = records.Effect;
        var transaction = _db.CreateTransaction();
        var identity = transaction.AddCondition(Condition.HashEqual(keys.Control, StateFields.Id, evidence.Id));
        var unfenced = RequireUnfenced(transaction, keys.Control);
        ConditionResult[] absent = [transaction.AddCondition(Condition.KeyNotExists(keys.Data)), transaction.AddCondition(Condition.KeyNotExists(keys.Marker))];
        ConditionResult[] digest = evidence.Digest is { } sum
            ? [transaction.AddCondition(Condition.HashEqual(records.TokenDigest, DigestFields[0], evidence.Tokens)), transaction.AddCondition(Condition.HashEqual(records.TokenDigest, DigestFields[1], sum))]
            : [];
        ConditionResult[] tokens =
        [
            transaction.AddCondition(Condition.SetLengthEqual(keys.Tokens, evidence.Tokens)),
            .. digest,
            .. evidence.Members.Select(member => transaction.AddCondition(Condition.SetContains(keys.Tokens, member))),
        ];
        TimeSpan? expiry = px == NoExpiry ? null : TimeSpan.FromMilliseconds(px);
        List<Task> queued =
        [
            transaction.StringSetAsync(keys.Data, value, expiry, When.Always, Master),
            transaction.StringSetAsync(keys.Fence, bump.Fence, TimeSpan.FromMilliseconds(bump.FenceLife), When.Exists, Master),
        ];
        if (await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
        {
            return Written;
        }

        if (!unfenced.WasSatisfied)
        {
            return ExitFenced;
        }

        if (!identity.WasSatisfied)
        {
            return IdentityMismatch;
        }

        if (!Array.TrueForAll(absent, static held => held.WasSatisfied))
        {
            return Found;
        }

        return Array.TrueForAll(tokens, static held => held.WasSatisfied) ? null : ExpectationFailed;
    }
}
