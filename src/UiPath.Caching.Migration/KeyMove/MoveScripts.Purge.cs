namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    /// <summary>A checked delete left the key: its Redis type is not the one asked for.</summary>
    public const long WrongKind = -21;

    /// <summary>A checked delete left the key: it has no TTL and one was asked for.</summary>
    public const long NoKeyExpiry = -22;

    /// <summary>A checked delete left the key: the server refuses scripts and is too old to hold the TTL check to the moment of the delete.</summary>
    public const long ExpiryUncheckable = -23;

    /// <summary>From this version EXPIRE takes XX, which the fallback needs to delete a key only while it has a TTL.</summary>
    internal static readonly Version ExpiryFlagMinimum = new(7, 0);

    // KEYS 1 target, 2 guard record (the target itself for a record or the state), 3 lease (optional). ARGV 1 mode, 2 identity or epoch, 3 lease token, 4 the type the target must have (empty for any), 5 '1' when it must have a TTL.
    // The type and the TTL are read in the script that deletes, so no writer can change the key between the check and the delete.
    private const string GuardedDeleteScript = """
        if #KEYS > 2 and redis.call('GET', KEYS[3]) ~= ARGV[3] then return -7 end
        local held = redis.call('HGET', KEYS[2], ARGV[1] == 'ep' and 'ep' or 'id')
        if ARGV[1] == 'id' then
          if held ~= ARGV[2] then return -1 end
        elseif ARGV[1] == 'idopt' then
          if held and held ~= ARGV[2] then return -1 end
        else
          if held and tonumber(held) > tonumber(ARGV[2]) then return -1 end
        end
        if ARGV[4] ~= '' then
          local kind = redis.call('TYPE', KEYS[1])
          if type(kind) == 'table' then kind = kind.ok end
          if kind == 'none' then return 0 end
          if kind ~= ARGV[4] then return -21 end
          if ARGV[5] == '1' and redis.call('PTTL', KEYS[1]) < 0 then return -22 end
        end
        return redis.call('DEL', KEYS[1])
        """;

    /// <summary>PURGE: deletes <paramref name="target"/> only while <paramref name="guard"/> passes its check, and, when a lease is given, only while it is the caller's.
    /// With <paramref name="check"/> the target must also be, at that moment, of the given type and, when asked, have a TTL; otherwise it is left and the reply is <see cref="WrongKind"/>, <see cref="NoKeyExpiry"/> or <see cref="ExpiryUncheckable"/>.</summary>
    public async Task<long> GuardedDeleteAsync(RedisKey target, RedisKey guard, DeleteGuard mode, string value, LeaseFence? fence = null, KeyCheck? check = null)
    {
        var token = fence?.Token ?? string.Empty;
        RedisValue[] arguments = [ModeName(mode), value, token, check?.TypeName ?? string.Empty, check is { RequireExpiry: true } ? "1" : "0"];
        var reply = await EvaluateAsync(GuardedDeleteScript, fence is null ? [target, guard] : [target, guard, fence.Key], arguments).ConfigureAwait(false);
        if (reply is not null)
        {
            return (long)reply;
        }

        return await WatchedAsync(() => DeleteAttemptAsync(target, guard, mode, value, fence, check)).ConfigureAwait(false);
    }

    // Null when EXEC aborted, or when a checked delete must be read again.
    private static async Task<long?> ExecuteDeleteAsync(ITransaction transaction, RedisKey target, KeyCheck? check)
    {
        var deleted = QueueDelete(transaction, target, check);
        try
        {
            if (!await ExecuteAllAsync(transaction, [deleted]).ConfigureAwait(false))
            {
                return null;
            }
        }
        catch (Exception ex) when (check is not null && IsWrongType(ex))
        {
            return WrongKind;
        }

        // A checked delete that removed nothing is read again: the key is gone, or it lost its TTL after the attempt read it, and the next attempt tells which.
        var removed = await deleted.ConfigureAwait(false);
        return removed == 0 && check is { RequireExpiry: true } ? null : removed;
    }

    private static Task<long> QueueDelete(ITransaction transaction, RedisKey target, KeyCheck? check)
    {
        if (check is not { } asked)
        {
            return CountAsync(transaction.KeyDeleteAsync(target, Master));
        }

        // The length read fails on a key of another type and watches the key, so a writer that replaces it or changes its TTL before EXEC aborts the transaction.
        transaction.AddCondition(asked.Kind switch
        {
            KeyMoveKind.Hash => Condition.HashLengthGreaterThan(target, 0),
            KeyMoveKind.Set => Condition.SetLengthGreaterThan(target, 0),
            _ => Condition.StringLengthGreaterThan(target, -1),
        });
        return asked.RequireExpiry ? ExpireNowAsync(transaction, target) : CountAsync(transaction.KeyDeleteAsync(target, Master));
    }

    // A timeout of zero deletes the key, and XX applies it only to a key that has a TTL, so a key made persistent is left.
    private static async Task<long> ExpireNowAsync(ITransaction transaction, RedisKey target) =>
        (long)await transaction.ExecuteAsync("PEXPIRE", [target, 0, "XX"], Master).ConfigureAwait(false);

    private static async Task<long> CountAsync(Task<bool> deleted) => await deleted.ConfigureAwait(false) ? 1 : 0;

    private static string ModeName(DeleteGuard mode) => mode switch
    {
        DeleteGuard.Identity => "id",
        DeleteGuard.IdentityOrNoRecord => "idopt",
        _ => "ep",
    };

    private static bool Passes(DeleteGuard mode, RedisValue held, string value) => mode switch
    {
        DeleteGuard.Identity => held == value,
        DeleteGuard.IdentityOrNoRecord => held.IsNull || held == value,
        _ => held.IsNull || (long.TryParse((string?)held, out var ep) && long.TryParse(value, out var limit) && ep <= limit),
    };

    // One attempt of the delete on a server that refuses scripts: the lease, the guard record and the key are read, and a transaction then holds each answer to EXEC.
    private async Task<long?> DeleteAttemptAsync(RedisKey target, RedisKey guard, DeleteGuard mode, string value, LeaseFence? fence, KeyCheck? check)
    {
        if (fence is not null && !await HoldsFenceAsync(fence).ConfigureAwait(false))
        {
            return LeaseNotHeld;
        }

        var field = mode == DeleteGuard.EpochAtMost ? StateFields.Ep : StateFields.Id;
        var held = await _db.HashGetAsync(guard, field, Master).ConfigureAwait(false);
        if (!Passes(mode, held, value))
        {
            return IdentityMismatch;
        }

        if (check is { } asked && await CheckedOutcomeAsync(target, asked).ConfigureAwait(false) is { } outcome)
        {
            return outcome;
        }

        var transaction = _db.CreateTransaction();
        AddFence(transaction, fence);
        transaction.AddCondition(held.IsNull ? Condition.HashNotExists(guard, field) : Condition.HashEqual(guard, field, held));
        return await ExecuteDeleteAsync(transaction, target, check).ConfigureAwait(false);
    }

    // The outcome a read of the target already decides, or null when the delete may be queued. The transaction then holds each answer to EXEC: the type by a condition that watches the key, the TTL by a delete that applies only to a key that has one.
    private async Task<long?> CheckedOutcomeAsync(RedisKey target, KeyCheck check)
    {
        var type = await _db.KeyTypeAsync(target, Master).ConfigureAwait(false);
        if (type == RedisType.None)
        {
            return 0;
        }

        if (type != check.Type)
        {
            return WrongKind;
        }

        if (!check.RequireExpiry)
        {
            return null;
        }

        var life = (long)await _db.ExecuteAsync("PTTL", [target], Master).ConfigureAwait(false);
        if (life == -2)
        {
            return 0;
        }

        if (life < 0)
        {
            return NoKeyExpiry;
        }

        return _serverVersion is { } version && version >= ExpiryFlagMinimum ? null : ExpiryUncheckable;
    }
}
