namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    /// <summary>The fence no longer holds either token a retried write may carry: a newer write or a promotion came first, or the fence expired.</summary>
    public const long Superseded = -6;

    private const string BumpIfScript = """
        if redis.call('HGET', KEYS[3], 'id') ~= ARGV[6] then return -1 end
        local g = redis.call('GET', KEYS[1])
        if (not g) or (g ~= ARGV[5] and g ~= ARGV[7]) then return -6 end
        redis.call('SET', KEYS[1], ARGV[5], 'PX', ARGV[1])
        if ARGV[2] == 'del' then
          if ARGV[8] ~= '' then redis.call('HDEL', KEYS[3], ARGV[8]) end
          return redis.call('DEL', KEYS[2])
        end
        if ARGV[4] == '-1' then redis.call('SET', KEYS[2], ARGV[3]) else redis.call('SET', KEYS[2], ARGV[3], 'PX', ARGV[4]) end
        return 1
        """;

    // KEYS 1 fence, 2 data, 3 control. ARGV 1 id, 2 fence nonce, 3 fence life, 4 '0' for a first attempt, '1' for a retry that applies while the fence holds a token of its own, 5 the observed token.
    // -1 the identity changed, -6 a retry whose fence holds neither token; else 1 when the one command that removes the data and the old fence removed a key and 0 when it removed none. The fence is read, with GET, only by a retry, which has to judge it: a first attempt may run for a user who may not read it. So the count cannot say which of the two keys went, and one key removed reads as 1, the side on which a delete is not taken for a no-op; a count of 0 is a data key that was not there, and the result is never negative, whatever a server that checks expiry key by key says in between. The old fence is deleted with the data in one command (the server checks the rights on both keys before it removes either, and a delete allocates nothing), and the new one is then set; a fence a full server refuses leaves no token at all, and a retry that finds none is dropped.
    private const string StandardDeleteScript = """
        if redis.call('HGET', KEYS[3], 'id') ~= ARGV[1] then return -1 end
        if ARGV[4] ~= '0' then
          local g = redis.call('GET', KEYS[1])
          if not g or (g ~= ARGV[2] and g ~= ARGV[5]) then return -6 end
        end
        local count = redis.call('DEL', KEYS[2], KEYS[1])
        redis.pcall('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
        if count > 0 then return 1 end
        return 0
        """;

    /// <summary>The delete of the standard copy of a move whose write has an earlier step, under the identity, replacing the fence in the same step so that a retry of it, or of any other step of an earlier write, finds it moved. A retry applies only while the fence holds the nonce of the first attempt or the token seen before it. -1 when the identity changed, <see cref="Superseded"/> when the fence moved, else 1 when a key was deleted and 0 when there was none.</summary>
    public async Task<long> StandardDeleteAsync(FencedKeys keys, string id, string nonce, long fenceTtlMilliseconds, FenceRetry? retry = null)
    {
        var kind = retry is null ? "0" : "1";
        var reply = await EvaluateAsync(StandardDeleteScript, [keys.Fence, keys.Data, keys.Control], [id, nonce, fenceTtlMilliseconds, kind, retry?.Observed ?? string.Empty]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(() => TryStandardDeleteAsync(keys, id, nonce, fenceTtlMilliseconds, retry)).ConfigureAwait(false);
    }
    /// <summary>BUMPIF: the retry of a BUMP set or delete. It writes only while the fence equals <paramref name="nonce"/> (what the first attempt set) or <paramref name="observed"/> (the token seen just before it), and leaves the fence at <paramref name="nonce"/>. An absent fence is superseded: it expires, so absence proves nothing.</summary>
    public async Task<long> BumpIfFenceAsync(FencedKeys keys, string id, string nonce, string? observed, long fenceTtlMilliseconds, BumpOperation operation, RedisValue value = default, long px = NoExpiry, string? markerField = null, SourceLayout? layout = null)
    {
        CheckLife(px, nameof(px));
        var op = operation == BumpOperation.Delete ? "del" : "set";

        // An unknown observed token is a value no fence holds, so only the nonce can match.
        var other = observed ?? string.Empty;
        var field = operation == BumpOperation.Delete ? markerField ?? string.Empty : string.Empty;
        if (layout is not null)
        {
            return await LayoutAsync(layout.BumpIf, [keys.Fence, keys.Data, keys.Control], [fenceTtlMilliseconds, op, value.IsNull ? RedisValue.EmptyString : value, Ttl(px), nonce, id, other, field]).ConfigureAwait(false);
        }

        var reply = await EvaluateAsync(BumpIfScript, [keys.Fence, keys.Data, keys.Control], [fenceTtlMilliseconds, op, value.IsNull ? RedisValue.EmptyString : value, Ttl(px), nonce, id, other, field]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(() => TryBumpIfFenceAsync(keys, id, nonce, other, fenceTtlMilliseconds, operation, value, px, field)).ConfigureAwait(false);
    }

    private async Task<long?> TryBumpIfFenceAsync(FencedKeys keys, string id, string nonce, string other, long fenceTtlMilliseconds, BumpOperation operation, RedisValue value, long px, string field)
    {
        if (!await HoldsIdentityAsync(keys.Control, id).ConfigureAwait(false))
        {
            return IdentityMismatch;
        }

        string? held = await _db.StringGetAsync(keys.Fence, Master).ConfigureAwait(false);
        if (held is null || (held != nonce && held != other))
        {
            return Superseded;
        }

        var transaction = _db.CreateTransaction();
        var queued = new List<Task>();
        transaction.AddCondition(Condition.HashEqual(keys.Control, "id", id));
        transaction.AddCondition(Condition.StringEqual(keys.Fence, held));
        queued.Add(transaction.StringSetAsync(keys.Fence, nonce, TimeSpan.FromMilliseconds(fenceTtlMilliseconds), When.Always, Master));
        Task<bool>? deleted = null;
        if (operation == BumpOperation.Delete)
        {
            if (field.Length > 0)
            {
                queued.Add(transaction.HashDeleteAsync(keys.Control, field, Master));
            }

            deleted = transaction.KeyDeleteAsync(keys.Data, Master);
        }
        else
        {
            queued.Add(transaction.StringSetAsync(keys.Data, value, px == NoExpiry ? null : TimeSpan.FromMilliseconds(px), When.Always, Master));
        }

        // On a watch abort the next pass distinguishes an identity change from a fence change.
        if (!await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
        {
            return null;
        }

        if (deleted is null)
        {
            return 1;
        }

        return await deleted.ConfigureAwait(false) ? 1 : 0;
    }

    private async Task<long?> TryStandardDeleteAsync(FencedKeys keys, string id, string nonce, long fenceTtlMilliseconds, FenceRetry? retry)
    {
        string? held = null;
        if (retry is { } conditional)
        {
            var (refusal, token) = await JudgeRetryAsync(keys.Control, id, new FenceBump(keys.Fence, nonce, fenceTtlMilliseconds), conditional).ConfigureAwait(false);
            if (refusal != 0)
            {
                return refusal;
            }

            held = token;
        }
        else if (!await HoldsIdentityAsync(keys.Control, id).ConfigureAwait(false))
        {
            return IdentityMismatch;
        }

        var transaction = _db.CreateTransaction();
        var queued = new List<Task>();
        transaction.AddCondition(Condition.HashEqual(keys.Control, "id", id));
        if (held is not null)
        {
            transaction.AddCondition(Condition.StringEqual(keys.Fence, held));
        }

        // The old fence goes in the same transaction as the data, so no token that was valid before the delete is valid after it, and a delete frees memory where a new key would not. No token is written afterwards: the fence stays absent, and a retry that finds none is dropped, so a token that was retired is never restored, by this attempt or by an older one that was paused.
        // A delete whose reply is lost is retried over the token seen before it: if it had not run the retry deletes, and if it had the fence is gone and the retry is dropped. A delete that could take no token has nothing to retry over.
        // One command for both keys, so the server checks the rights on both before it removes either.
        var removed = transaction.KeyDeleteAsync([keys.Data, keys.Fence], Master);
        queued.Add(removed);

        // On a watch abort the next pass distinguishes an identity change from a fence change.
        if (!await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
        {
            return null;
        }

        // As in the script, one key removed reads as 1: the count does not say which of the two it was.
        return await removed.ConfigureAwait(false) > 0 ? 1 : 0;
    }
}
