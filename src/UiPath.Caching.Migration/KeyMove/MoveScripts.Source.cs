namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    private const string SrcDelScript = """
        if redis.call('HGET', KEYS[2], 'id') ~= ARGV[1] then return -1 end
        return redis.call('DEL', KEYS[1])
        """;

    // ARGV 1 id, 2 nonce, 3 fence life. The type is read in the script that deletes, and a key of another type keeps its fence.
    private const string BumpDelHashScript = """
        if redis.call('HGET', KEYS[3], 'id') ~= ARGV[1] then return -1 end
        local kind = redis.call('TYPE', KEYS[2])
        if type(kind) == 'table' then kind = kind.ok end
        if kind ~= 'hash' and kind ~= 'none' then return -21 end
        redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
        return redis.call('DEL', KEYS[2])
        """;

    private const string SrcSetScript = """
        if redis.call('HGET', KEYS[2], 'id') ~= ARGV[1] then return -1 end
        if ARGV[4] == 'nx' and redis.call('EXISTS', KEYS[1]) == 1 then return 2 end
        if ARGV[3] == '-1' then redis.call('SET', KEYS[1], ARGV[2]) else redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3]) end
        return 1
        """;

    private const string SrcExpScript = """
        if redis.call('HGET', KEYS[2], 'id') ~= ARGV[1] then return -1 end
        if ARGV[2] == '-1' then
          if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
          redis.call('PERSIST', KEYS[1])
          return 1
        end
        return redis.call('PEXPIRE', KEYS[1], ARGV[2])
        """;

    private const string CmpDelScript = """
        if redis.call('HGET', KEYS[2], 'id') ~= ARGV[2] then return -1 end
        if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
        return 0
        """;

    private const string RequireTargetScript = "if redis.call('EXISTS', KEYS[3]) == 0 then return 5 end\n";

    private const string CmpDelWithTargetScript = RequireTargetScript + CmpDelScript;

    private const string CmpDelHashScript = """
        if redis.call('HGET', KEYS[2], 'id') ~= ARGV[1] then return -1 end
        if redis.call('HLEN', KEYS[1]) ~= tonumber(ARGV[2]) then return 0 end
        for i = 3, #ARGV, 2 do
          if redis.call('HGET', KEYS[1], ARGV[i]) ~= ARGV[i + 1] then return 0 end
        end
        return redis.call('DEL', KEYS[1])
        """;

    private const string CmpDelHashWithTargetScript = RequireTargetScript + CmpDelHashScript;

    /// <summary>SRCDEL: deletes a source key under the identity.</summary>
    public async Task<long> SourceDeleteAsync(RedisKey key, RedisKey control, string id, Func<bool>? owned = null)
    {
        RequireOwnership(owned);
        var reply = await EvaluateAsync(SrcDelScript, [key, control], [id]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(DeleteAsync, owned).ConfigureAwait(false);

        async Task<long?> DeleteAsync()
        {
            var transaction = _db.CreateTransaction();
            var queued = new List<Task>();
            transaction.AddCondition(Condition.HashEqual(control, "id", id));
            var deleted = transaction.KeyDeleteAsync(key, Master);
            if (await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
            {
                return await deleted.ConfigureAwait(false) ? 1 : 0;
            }

            return await HoldsIdentityAsync(control, id).ConfigureAwait(false) ? null : IdentityMismatch;
        }
    }

    /// <summary>SRCDEL of a source key that must still be a hash: another type is left, with the reply <see cref="WrongKind"/>.</summary>
    public async Task<long> SourceDeleteHashAsync(RedisKey key, RedisKey control, string id)
    {
        var reply = await EvaluateAsync(GuardedDeleteScript, [key, control], [ModeName(DeleteGuard.Identity), id, RedisValue.EmptyString, "hash", "0"]).ConfigureAwait(false);
        return reply is not null ? (long)reply : await WatchedAsync(() => TryDeleteHashAsync(key, control, id, null)).ConfigureAwait(false);
    }

    /// <summary>BUMP del of a key that must still be a hash: another type is left with its fence, with the reply <see cref="WrongKind"/>.</summary>
    public async Task<long> BumpDeleteHashAsync(FencedKeys keys, string id, string nonce, long fenceTtlMilliseconds)
    {
        var reply = await EvaluateAsync(BumpDelHashScript, [keys.Fence, keys.Data, keys.Control], [id, nonce, fenceTtlMilliseconds]).ConfigureAwait(false);
        return reply is not null ? (long)reply : await WatchedAsync(() => TryDeleteHashAsync(keys.Data, keys.Control, id, new FenceBump(keys.Fence, nonce, fenceTtlMilliseconds))).ConfigureAwait(false);
    }

    /// <summary>The type of a source key that is no <paramref name="expected"/>, for <see cref="SourceDeleteOtherTypeAsync"/>; null when there is nothing it deletes: the key is gone, or a list, a sorted set or a stream.</summary>
    public async Task<KeyMoveKind?> OtherSourceTypeAsync(RedisKey key, RedisType expected)
    {
        var type = await _db.KeyTypeAsync(key, Master).ConfigureAwait(false);
        return type switch
        {
            _ when type == expected => null,
            RedisType.String => KeyMoveKind.String,
            RedisType.Hash => KeyMoveKind.Hash,
            RedisType.Set => KeyMoveKind.Set,
            _ => null,
        };
    }

    /// <summary>Deletes a source key only while it is still of the type it was <paramref name="found"/> with.</summary>
    public Task<long> SourceDeleteOtherTypeAsync(RedisKey key, RedisKey control, string id, KeyMoveKind found) =>
        GuardedDeleteAsync(key, control, DeleteGuard.Identity, id, check: new KeyCheck(found, RequireExpiry: false));

    /// <summary>SRCSET: writes a source key under the identity; with <paramref name="onlyIfAbsent"/> an existing key is left alone.</summary>
    public async Task<long> SourceSetAsync(RedisKey key, RedisKey control, string id, RedisValue value, long px, bool onlyIfAbsent, SourceLayout? layout = null)
    {
        CheckLife(px, nameof(px));
        if (layout is not null)
        {
            return await LayoutAsync(layout.Set, [key, control], [id, value, Ttl(px), onlyIfAbsent ? "nx" : "set"]).ConfigureAwait(false);
        }

        var reply = await EvaluateAsync(SrcSetScript, [key, control], [id, value, Ttl(px), onlyIfAbsent ? "nx" : "set"]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await SourceSetWatchedAsync(key, control, id, value, px, onlyIfAbsent).ConfigureAwait(false);
    }

    /// <summary>SRCEXP: refreshes the life of a key that exists, on whichever side holds it; -1 removes the expiry.</summary>
    public async Task<long> SourceExpireAsync(RedisKey key, RedisKey control, string id, long px)
    {
        CheckLife(px, nameof(px));
        var reply = await EvaluateAsync(SrcExpScript, [key, control], [id, Ttl(px)]).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(async () =>
        {
            var transaction = _db.CreateTransaction();
            var queued = new List<Task>();
            transaction.AddCondition(Condition.HashEqual(control, "id", id));
            Task<bool> changed;
            if (px == NoExpiry)
            {
                transaction.AddCondition(Condition.KeyExists(key));
                changed = transaction.KeyPersistAsync(key, Master);
            }
            else
            {
                changed = transaction.KeyExpireAsync(key, TimeSpan.FromMilliseconds(px), Master);
            }

            if (await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
            {
                return px == NoExpiry || await changed.ConfigureAwait(false) ? 1 : 0;
            }

            if (!await HoldsIdentityAsync(control, id).ConfigureAwait(false))
            {
                return IdentityMismatch;
            }

            return await _db.KeyExistsAsync(key, Master).ConfigureAwait(false) ? null : 0;
        }).ConfigureAwait(false);
    }

    /// <summary>CMPDEL: deletes the source only while it holds exactly <paramref name="expected"/>; a key of another type reads as changed.</summary>
    public Task<long> CompareDeleteAsync(RedisKey key, RedisKey control, string id, RedisValue expected, Func<bool>? owned = null, SourceLayout? layout = null) =>
        layout is not null
            ? LayoutAsync(layout.CompareDelete, [key, control], [expected, id], owned)
            : CompareDeleteStringAsync(key, control, id, expected, owned, null);

    public async Task<long> CompareDeleteStringAsync(RedisKey key, RedisKey control, string id, RedisValue expected, Func<bool>? owned, RedisKey? requiredTarget)
    {
        try
        {
            var reply = requiredTarget is { } target
                ? await EvaluateAsync(CmpDelWithTargetScript, [key, control, target], [expected, id]).ConfigureAwait(false)
                : await EvaluateAsync(CmpDelScript, [key, control], [expected, id]).ConfigureAwait(false);
            if (reply is not null)
            {
                return (long)reply;
            }

            return await WatchedAsync(() => CompareDeleteAttemptAsync(key, control, id, expected, requiredTarget), owned).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsWrongType(ex))
        {
            // The script checks the identity before it touches the key; so does this.
            return await HoldsIdentityAsync(control, id).ConfigureAwait(false) ? 0 : IdentityMismatch;
        }
    }

    /// <summary>CMPDELH: deletes the source hash only while it holds exactly these fields and values; a key of another type reads as changed.</summary>
    public async Task<long> CompareDeleteHashAsync(RedisKey key, RedisKey control, string id, IReadOnlyList<HashEntry> expected, Func<bool>? owned = null, RedisKey? requiredTarget = null)
    {
        var args = new RedisValue[2 + (expected.Count * 2)];
        args[0] = id;
        args[1] = expected.Count;
        for (var i = 0; i < expected.Count; i++)
        {
            args[2 + (i * 2)] = expected[i].Name;
            args[3 + (i * 2)] = expected[i].Value;
        }

        try
        {
            RequireOwnership(owned);
            var reply = requiredTarget is { } target
                ? await EvaluateAsync(CmpDelHashWithTargetScript, [key, control, target], args).ConfigureAwait(false)
                : await EvaluateAsync(CmpDelHashScript, [key, control], args).ConfigureAwait(false);
            if (reply is not null)
            {
                return (long)reply;
            }

            return await WatchedAsync(() => TryCompareDeleteHashAsync(key, control, id, expected, requiredTarget), owned).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsWrongType(ex))
        {
            // The script checks the identity before it touches the key; so does this.
            return await HoldsIdentityAsync(control, id).ConfigureAwait(false) ? 0 : IdentityMismatch;
        }
    }

    private async Task<long?> TryDeleteHashAsync(RedisKey key, RedisKey control, string id, FenceBump? fence)
    {
        var transaction = _db.CreateTransaction();
        var queued = new List<Task>();
        transaction.AddCondition(Condition.HashEqual(control, "id", id));

        // The length read has no answer for a key of another type, and it watches the key until EXEC.
        transaction.AddCondition(Condition.HashLengthGreaterThan(key, 0));
        if (fence is { } bump)
        {
            queued.Add(transaction.StringSetAsync(bump.Fence, bump.Nonce, TimeSpan.FromMilliseconds(bump.TtlMilliseconds), When.Always, Master));
        }

        var deleted = transaction.KeyDeleteAsync(key, Master);
        if (await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
        {
            return await deleted.ConfigureAwait(false) ? 1 : 0;
        }

        if (!await HoldsIdentityAsync(control, id).ConfigureAwait(false))
        {
            return IdentityMismatch;
        }

        return await _db.KeyTypeAsync(key, Master).ConfigureAwait(false) switch
        {
            RedisType.None => fence is { } absent && !await FenceAbsentAsync(key, control, id, absent).ConfigureAwait(false) ? null : 0,
            RedisType.Hash => null,
            _ => WrongKind,
        };
    }

    // An absent key gets the fence too, as in the script.
    private Task<bool> FenceAbsentAsync(RedisKey key, RedisKey control, string id, FenceBump bump)
    {
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashEqual(control, "id", id));
        transaction.AddCondition(Condition.KeyNotExists(key));
        return ExecuteAllAsync(transaction, [transaction.StringSetAsync(bump.Fence, bump.Nonce, TimeSpan.FromMilliseconds(bump.TtlMilliseconds), When.Always, Master)]);
    }

    private async Task<long?> CompareDeleteAttemptAsync(RedisKey key, RedisKey control, string id, RedisValue expected, RedisKey? requiredTarget)
    {
        var transaction = _db.CreateTransaction();
        var queued = new List<Task>();
        transaction.AddCondition(Condition.HashEqual(control, "id", id));
        transaction.AddCondition(Condition.StringEqual(key, expected));
        if (requiredTarget is { } required)
        {
            transaction.AddCondition(Condition.KeyExists(required));
        }
        var deleted = transaction.KeyDeleteAsync(key, Master);
        if (await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
        {
            return await deleted.ConfigureAwait(false) ? 1 : 0;
        }

        if (!await HoldsIdentityAsync(control, id).ConfigureAwait(false))
        {
            return IdentityMismatch;
        }

        if (requiredTarget is { } remaining && !await _db.KeyExistsAsync(remaining, Master).ConfigureAwait(false))
        {
            return TargetGone;
        }

        return await _db.StringGetAsync(key, Master).ConfigureAwait(false) == expected ? null : 0;
    }

    private Task<long> SourceSetWatchedAsync(RedisKey key, RedisKey control, string id, RedisValue value, long px, bool onlyIfAbsent) =>
        WatchedAsync(async () =>
        {
            var transaction = _db.CreateTransaction();
            var queued = new List<Task>();
            transaction.AddCondition(Condition.HashEqual(control, "id", id));
            if (onlyIfAbsent)
            {
                transaction.AddCondition(Condition.KeyNotExists(key));
            }

            queued.Add(transaction.StringSetAsync(key, value, px == NoExpiry ? null : TimeSpan.FromMilliseconds(px), When.Always, Master));
            if (await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
            {
                return 1;
            }

            if (!await HoldsIdentityAsync(control, id).ConfigureAwait(false))
            {
                return IdentityMismatch;
            }

            return onlyIfAbsent && await _db.KeyExistsAsync(key, Master).ConfigureAwait(false) ? DestinationExists : null;
        });

    private async Task<long?> TryCompareDeleteHashAsync(RedisKey key, RedisKey control, string id, IReadOnlyList<HashEntry> expected, RedisKey? requiredTarget)
    {
        var transaction = _db.CreateTransaction();
        var queued = new List<Task>();
        transaction.AddCondition(Condition.HashEqual(control, "id", id));
        transaction.AddCondition(Condition.HashLengthEqual(key, expected.Count));
        foreach (var entry in expected)
        {
            transaction.AddCondition(Condition.HashEqual(key, entry.Name, entry.Value));
        }

        if (requiredTarget is { } required)
        {
            transaction.AddCondition(Condition.KeyExists(required));
        }

        var deleted = transaction.KeyDeleteAsync(key, Master);
        if (await ExecuteAllAsync(transaction, queued).ConfigureAwait(false))
        {
            return await deleted.ConfigureAwait(false) ? 1 : 0;
        }

        if (!await HoldsIdentityAsync(control, id).ConfigureAwait(false))
        {
            return IdentityMismatch;
        }

        if (requiredTarget is { } remaining && !await _db.KeyExistsAsync(remaining, Master).ConfigureAwait(false))
        {
            return TargetGone;
        }

        return await HashHoldsAsync(key, expected).ConfigureAwait(false) ? null : 0;
    }

    private async Task<bool> HashHoldsAsync(RedisKey key, IReadOnlyList<HashEntry> expected)
    {
        var held = await _db.HashGetAllAsync(key, Master).ConfigureAwait(false);
        if (held.Length != expected.Count)
        {
            return false;
        }

        var byName = held.ToDictionary(e => e.Name, e => e.Value);
        return expected.All(e => byName.TryGetValue(e.Name, out var v) && v == e.Value);
    }
}
