using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache : IFencedFillTier
{
    /// <summary>Persists the key unless it holds a tombstone, in one step.</summary>
    private const string PersistUnlessTombstoneScript = "local ok, h = pcall(redis.call, 'GETRANGE', KEYS[1], 0, 1) if ok then local a, b = string.byte(h, 1, 2) if a == 15 and b and b >= 48 and b <= 57 then return 0 end end return redis.call('PERSIST', KEYS[1])";

    /// <summary>Sets the key's deadline (ARGV[1], Unix milliseconds) unless it holds a tombstone, in one step.</summary>
    private const string ExpireUnlessTombstoneScript = "local ok, h = pcall(redis.call, 'GETRANGE', KEYS[1], 0, 1) if ok then local a, b = string.byte(h, 1, 2) if a == 15 and b and b >= 48 and b <= 57 then return 0 end end return redis.call('PEXPIREAT', KEYS[1], ARGV[1])";

    /// <summary>Sets the key (ARGV[1], for ARGV[2] milliseconds, none for 0) when it is missing or holds a tombstone, in one step; a value or a key of another type keeps it.</summary>
    private const string AddUnlessValueScript = "local ok, h = pcall(redis.call, 'GETRANGE', KEYS[1], 0, 1) if not ok then return 0 end if h == '' then if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end else local a, b = string.byte(h, 1, 2) if not (a == 15 and b and b >= 48 and b <= 57) then return 0 end end if tonumber(ARGV[2]) > 0 then redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2]) else redis.call('SET', KEYS[1], ARGV[1]) end return 1";

    /// <summary>How long a frame-aware node sends no refresh after the server refused its script.</summary>
    private static readonly TimeSpan RefreshScriptRetryAfter = TimeSpan.FromMinutes(5);

    private int _refreshScriptAnswered;
    private int _refreshScriptRefused;
    private long _refreshScriptRefusedAt;

    private enum UnreadableReplace
    {
        Stored,
        Changed,
        Refused,
    }

    public bool IsFenced => _tombstoneGrace is not null;

    /// <summary>Runs after a fill has judged a tombstone replaceable, or found an expired frame, and before it swaps it; tests land a write or a removal there.</summary>
    internal Func<Task>? BeforeTombstoneSwap { get; set; }

    /// <summary>Runs after a refresh without scripts has inspected the key and before it changes it; tests land a removal there.</summary>
    internal Func<Task>? BeforeRefreshChange { get; set; }

    /// <summary>Runs after a frame-aware refresh has built its arguments and before it sends the script; tests change the key or move a clock there.</summary>
    internal Func<Task>? BeforeRefreshSend { get; set; }

    /// <summary>The refresh script a frame-aware node sends; a test gives it another option word for the unwrap.</summary>
    internal string RefreshScript { get; set; } = FrameScripts.Refresh;

    /// <summary>Runs after a fill has read a value it cannot read and before it replaces those bytes; tests land a removal there.</summary>
    internal Func<Task>? BeforeUnreadableReplace { get; set; }

    /// <summary>Runs when a fill's read has been answered with a tombstone and before the age is judged; tests let time pass there, as it does while the answer is in flight.</summary>
    internal Action? AfterFillRead { get; set; }

    // The replay script needs EVAL as the rewrite scripts do, so a node that runs either sends the one-step tombstone forms.
    private bool TombstoneScriptsOn => RewriteScriptsOn || ReplayScriptsOn;

    // A stamped nonce while stamps are written, else the random one an older build writes; a replay loses against the second kind. The low 16 bits count per instance from a random start, so two removals of one node within a millisecond never leave equal bytes, which a compare-and-swap of a tombstone relies on.
    internal RedisValue NewTombstone(TimeSpan grace) =>
        WriteStampNow() is not 0 and var stamp ? TombstoneValue.Create((long)grace.TotalMilliseconds, stamp, (ushort)Interlocked.Increment(ref _nonceSequence)) : TombstoneValue.Create((long)grace.TotalMilliseconds);

    private protected override Task<TimeSpan?> TimeToLiveOfAsync(RedisKey key)
    {
        if (EntryMetadataEnabled)
        {
            return TimeToLiveByFrameAsync(key);
        }

        return !_readsTombstones ? base.TimeToLiveOfAsync(key) : TimeToLiveUnlessTombstoneAsync(key);
    }

    private protected override Task<DateTime?> ExpireTimeOfAsync(RedisKey key)
    {
        if (EntryMetadataEnabled)
        {
            return ExpireTimeByFrameAsync(key);
        }

        return !_readsTombstones ? base.ExpireTimeOfAsync(key) : ExpireTimeUnlessTombstoneAsync(key);
    }

    /// <summary>A refresh that is not awaited answers nothing.</summary>
    private static bool IsOne(RedisResult? reply) => reply is { IsNull: false } && (long)reply == 1;

    private static bool IsTombstoneHead(RedisValue head) => !head.IsNull && TombstoneValue.IsHead(((ReadOnlyMemory<byte>)head).Span);

    private async Task<TimeSpan?> TimeToLiveUnlessTombstoneAsync(RedisKey key)
    {
        var flags = ReadFlagsFor(key);
        var batch = Database.CreateBatch();
        var timeToLive = batch.KeyTimeToLiveAsync(key, flags);
        var head = batch.StringGetRangeAsync(key, 0, 1, flags);
        batch.Execute();
        try
        {
            var left = await timeToLive.ConfigureAwait(false);
            if (!IsTombstoneHead(await head.ConfigureAwait(false)))
            {
                return left;
            }
        }
        catch
        {
            head.Forget();
            throw;
        }

        await RepairTombstoneAsync(key).ConfigureAwait(false);
        return null;
    }

    private async Task<DateTime?> ExpireTimeUnlessTombstoneAsync(RedisKey key)
    {
        var flags = ReadFlagsFor(key);
        var batch = Database.CreateBatch();
        var expiration = batch.KeyExpireTimeAsync(key, flags);
        var head = batch.StringGetRangeAsync(key, 0, 1, flags);
        batch.Execute();
        try
        {
            var at = await expiration.ConfigureAwait(false);
            if (!IsTombstoneHead(await head.ConfigureAwait(false)))
            {
                return at;
            }
        }
        catch
        {
            head.Forget();
            throw;
        }

        await RepairTombstoneAsync(key).ConfigureAwait(false);
        return null;
    }

    private Task<bool> RemoveKeyAsync(RedisKey key) =>
        _tombstoneGrace is { } grace
            ? Database.StringSetAsync(key, NewTombstone(grace), grace, When.Always, CommandFlags.DemandMaster)
            : Database.KeyDeleteAsync(key, CommandFlags.DemandMaster);

    /// <summary>The number of keys removed, or -1 when the transaction did not commit.</summary>
    private Task<long> RemoveKeysAsync(RedisKey[] keys, TimeSpan? grace) =>
        grace is not { } held ? Database.KeyDeleteAsync(keys, CommandFlags.DemandMaster) : TombstoneKeysAsync(keys, held);

    private void QueueRemove(ITransaction transaction, RedisKey key)
    {
        if (_tombstoneGrace is { } grace)
        {
            transaction.StringSetAsync(key, NewTombstone(grace), grace, When.Always, CommandFlags.DemandMaster).Forget();
        }
        else
        {
            transaction.KeyDeleteAsync(key, CommandFlags.DemandMaster).Forget();
        }
    }

    private async Task<long> TombstoneKeysAsync(RedisKey[] keys, TimeSpan grace)
    {
        var transaction = Database.CreateTransaction(asyncState: null);
        foreach (var key in keys)
        {
            transaction.StringSetAsync(key, NewTombstone(grace), grace, When.Always, CommandFlags.DemandMaster).Forget();
        }

        return await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false) ? keys.Length : -1;
    }

    private Task<bool> ExistsAsync(RedisKey key)
    {
        if (EntryMetadataEnabled)
        {
            return ExistsUnlessExpiredAsync(key);
        }

        return !_readsTombstones ? Database.KeyExistsAsync(key, ReadFlagsFor(key)) : ExistsUnlessTombstoneAsync(key);
    }

    private async Task<bool> ExistsUnlessTombstoneAsync(RedisKey key)
    {
        var flags = ReadFlagsFor(key);
        var batch = Database.CreateBatch();
        var exists = batch.KeyExistsAsync(key, flags);
        var head = batch.StringGetRangeAsync(key, 0, 1, flags);
        batch.Execute();
        try
        {
            return await exists.ConfigureAwait(false) && !IsTombstoneHead(await head.ConfigureAwait(false));
        }
        catch
        {
            head.Forget();
            throw;
        }
    }

    /// <summary>One step with scripts; without, a transaction that applies only while the key still holds what was inspected, so a tombstone is never changed.</summary>
    private async ValueTask<bool> PersistUnlessTombstoneAsync(RedisKey key)
    {
        if (TombstoneScriptsOn)
        {
            try
            {
                return IsOne(await Database.ScriptEvaluateAsync(PersistUnlessTombstoneScript, [key], flags: RefreshFlags).ConfigureAwait(false));
            }
            catch (Exception ex) when (RedisUtils.RefusesScript(ex))
            {
                _rewriteScriptRefused(ex);
            }
        }

        return await RefreshUnlessTombstoneAsync(key, null).ConfigureAwait(false);
    }

    private async ValueTask<bool> ExpireUnlessTombstoneAsync(RedisKey key, DateTime expiration)
    {
        if (TombstoneScriptsOn)
        {
            try
            {
                var at = new DateTimeOffset(expiration.ToUniversalTime()).ToUnixTimeMilliseconds();
                return IsOne(await Database.ScriptEvaluateAsync(ExpireUnlessTombstoneScript, [key], [at], RefreshFlags).ConfigureAwait(false));
            }
            catch (Exception ex) when (RedisUtils.RefusesScript(ex))
            {
                _rewriteScriptRefused(ex);
            }
        }

        return await RefreshUnlessTombstoneAsync(key, expiration).ConfigureAwait(false);
    }

    /// <summary>Changes the key's deadline in a transaction that commits only while the key is as inspected; a tombstone seen is put back to its grace and the refresh is refused.</summary>
    private async ValueTask<bool> RefreshUnlessTombstoneAsync(RedisKey key, DateTime? expiration)
    {
        var head = await Database.StringGetRangeAsync(key, 0, TombstoneValue.MaxLength, CommandFlags.DemandMaster).ConfigureAwait(false);
        if (IsTombstoneHead(head))
        {
            await RepairTombstoneAsync(key).ConfigureAwait(false);
            return false;
        }

        if (BeforeRefreshChange is { } hook)
        {
            await hook().ConfigureAwait(false);
        }

        var transaction = Database.CreateTransaction(asyncState: null);
        // A value seen as long is held to the length condition; a short one is compared whole, so a larger replacement can still meet it.
        transaction.AddCondition(head.Length() > TombstoneValue.MaxLength ? Condition.StringLengthGreaterThan(key, TombstoneValue.MaxLength) : Condition.StringEqual(key, head));
        if (expiration is { } at)
        {
            transaction.KeyExpireAsync(key, at, CommandFlags.DemandMaster).Forget();
        }
        else
        {
            transaction.KeyPersistAsync(key, CommandFlags.DemandMaster).Forget();
        }

        return await transaction.ExecuteAsync(RefreshFlags).ConfigureAwait(false);
    }

    /// <summary>
    /// The refresh of a frame-aware node: the refresh script and no other command, whatever <c>ReadScriptsEnabled</c> says. It never changes a frame with a window; every other value
    /// gets the command of today, in one step on the server, and a frame with a deadline gets the new one in the same step. The gate is asked here, at the send, and the arguments are built again for each attempt of the write pipeline.
    /// </summary>
    private async ValueTask<bool> ExpireFrameAwareAsync(RedisKey key, DateTime? expiration)
    {
        if (Volatile.Read(ref _refreshScriptRefused) != 0 && Clock.GetElapsedTime(Volatile.Read(ref _refreshScriptRefusedAt)) < RefreshScriptRetryAfter)
        {
            return false;
        }

        RedisValue[] arguments =
        [
            expiration is { } at ? Math.Max(1, new DateTimeOffset(at.ToUniversalTime()).ToUnixTimeMilliseconds()) : FrameScripts.Never,
            FrameWrites.Allowed ? 1 : 0,
        ];
        if (BeforeRefreshSend is { } hook)
        {
            await hook().ConfigureAwait(false);
        }

        // Until a refresh script has answered, and for the first call after a pause, the caller awaits it: a refusal is not seen on a fire-and-forget send.
        var primed = Volatile.Read(ref _refreshScriptAnswered) != 0;
        try
        {
            var reply = await Database.ScriptEvaluateAsync(RefreshScript, [key], arguments, primed ? RefreshFlags : CommandFlags.DemandMaster).ConfigureAwait(false);
            if (primed)
            {
                return IsOne(reply);
            }

            Volatile.Write(ref _refreshScriptAnswered, 1);
            return (RefreshFlags & CommandFlags.FireAndForget) == 0 && IsOne(reply);
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            Volatile.Write(ref _refreshScriptAnswered, 0);
            Volatile.Write(ref _refreshScriptRefusedAt, Clock.GetTimestamp());
            Volatile.Write(ref _refreshScriptRefused, 1);
            LogRefreshScriptRefused(ex, Name);
            return false;
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The server refused the refresh script of the {CacheName} cache. With EntryMetadataEnabled the refresh runs only as a script, so its user needs EVAL, and RefreshAsync changes nothing until the server accepts it; the script is sent again in five minutes.")]
    private partial void LogRefreshScriptRefused(Exception ex, string cacheName);

    private async ValueTask<bool> HoldsTombstoneAsync(RedisKey key) =>
        IsTombstoneHead(await Database.StringGetRangeAsync(key, 0, 1, CommandFlags.DemandMaster).ConfigureAwait(false));

    /// <summary>A tombstone with no deadline or one past its grace goes back to its grace; a newer removal stands.</summary>
    private async ValueTask RepairTombstoneAsync(RedisKey key)
    {
        try
        {
            var (held, left) = await ReadWithLifetimeAsync(key).ConfigureAwait(false);
            if (TombstoneValue.TryRead(held, out var grace) && (left is not { } remaining || remaining.TotalMilliseconds > grace))
            {
                await RestoreGraceQuietlyAsync(key, held, grace).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or OutOfMemoryException))
        {
            LogRedisCacheException(ex);
        }
    }

    private async ValueTask RestoreGraceAsync(RedisKey key, RedisValue held, long grace) =>
        await FormatRewriteScripts.ReplaceStringAsync(Database, key, held, held, () => TimeSpan.FromMilliseconds(grace), RewriteScriptsOn, _rewriteScriptRefused).ConfigureAwait(false);

    /// <summary>As <see cref="RestoreGraceAsync"/>; a failure is logged, not thrown.</summary>
    private async ValueTask RestoreGraceQuietlyAsync(RedisKey key, RedisValue held, long grace)
    {
        try
        {
            await RestoreGraceAsync(key, held, grace).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or OutOfMemoryException))
        {
            LogRedisCacheException(ex);
        }
    }

    /// <summary>The key's value and its remaining lifetime as one snapshot; no lifetime for a key with none.</summary>
    private async ValueTask<(RedisValue Value, TimeSpan? Left)> ReadWithLifetimeAsync(RedisKey key)
    {
        var transaction = Database.CreateTransaction();
        var value = transaction.StringGetAsync(key, CommandFlags.DemandMaster);
        var timeToLive = transaction.KeyTimeToLiveAsync(key, CommandFlags.DemandMaster);
        if (!await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false))
        {
            throw new InvalidOperationException("The read transaction was not committed");
        }

        return (await value.ConfigureAwait(false), await timeToLive.ConfigureAwait(false));
    }

    /// <summary>One script while scripts are on; otherwise SET NX, then a compare-and-set over the tombstone if that is what held the key: a removed key is absent.</summary>
    private ValueTask<bool> AddOverTombstoneAsync(RedisKey key, RedisValue serialized, TimeSpan expiration) =>
        TombstoneScriptsOn && expiration > TimeSpan.Zero ? AddOverTombstoneByScriptAsync(key, serialized, expiration) : AddOverTombstoneByCommandsAsync(key, serialized, expiration);

    private async ValueTask<bool> AddOverTombstoneByScriptAsync(RedisKey key, RedisValue serialized, TimeSpan expiration)
    {
        try
        {
            var milliseconds = expiration == TimeSpan.MaxValue ? 0 : Math.Max(1, (long)Math.Ceiling(expiration.TotalMilliseconds));
            return IsOne(await Database.ScriptEvaluateAsync(AddUnlessValueScript, [key], [serialized, milliseconds], CommandFlags.DemandMaster).ConfigureAwait(false));
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            _rewriteScriptRefused(ex);
        }

        return await AddOverTombstoneByCommandsAsync(key, serialized, expiration).ConfigureAwait(false);
    }

    private async ValueTask<bool> AddOverTombstoneByCommandsAsync(RedisKey key, RedisValue serialized, TimeSpan expiration)
    {
        for (var attempt = 0; attempt < FillAttempts; attempt++)
        {
            if (await Database.StringSetAsync(key, serialized, expiration, When.NotExists, CommandFlags.DemandMaster).ConfigureAwait(false))
            {
                return true;
            }

            var held = await ReadTombstoneAsync(key).ConfigureAwait(false);
            if (held.IsNull)
            {
                // Gone since the NX lost: another attempt; otherwise a value holds the key.
                if (await Database.KeyExistsAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false))
                {
                    return false;
                }

                continue;
            }

            if (await FormatRewriteScripts.ReplaceStringAsync(Database, key, held, serialized, () => expiration, RewriteScriptsOn, _rewriteScriptRefused).ConfigureAwait(false) == true)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Replaces the unreadable bytes the key holds, and only those: a removal or write that landed since has changed the key, which is <see cref="UnreadableReplace.Changed"/> for the fill to decide again. <paramref name="age"/> is how long ago a generated value was read from its origin, which its write stamp is behind the clock.</summary>
    private ValueTask<UnreadableReplace> ReplaceUnreadableAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, DateTimeOffset deadline, TFormat format, CancellationToken token, TimeSpan age = default)
        where TFormat : struct, IValueFormat =>
        NeverFramed<TFormat>()
            ? ReplaceUnreadableAsync(cacheKey, redisKey, value, new PlainWriteDeadline(deadline), format, token, age)
            : ReplaceUnreadableAsync(cacheKey, redisKey, value, new AnchoredWriteDeadline(deadline, format.Frame.Anchor), format, token, age);

    /// <summary>As the overload above, with the deadline whose anchor its replace evaluates after the read.</summary>
    private async ValueTask<UnreadableReplace> ReplaceUnreadableAsync<T, TFormat, TDeadline>(CacheKey cacheKey, RedisKey redisKey, T? value, TDeadline deadline, TFormat format, CancellationToken token, TimeSpan age = default)
        where TFormat : struct, IValueFormat
        where TDeadline : struct, IWriteDeadline
    {
        token.ThrowIfCancellationRequested();
        NoteWritten(redisKey);
        try
        {
            if (BeforeUnreadableReread is { } reread)
            {
                await reread().ConfigureAwait(false);
            }

            // Value and TTL in one transaction, so a frame with a window, expired or not, is told from unreadable bytes.
            var read = new StrongBox<StrongBox<(RedisValue Value, DateTimeOffset? Expiration)>?>();
            await ReadOnceAsync(this, redisKey, read, atomic: true).ConfigureAwait(false);
            var (held, expiration) = read.Value!.Value;
            if (held.IsNull || TombstoneValue.Is(held))
            {
                return UnreadableReplace.Changed;
            }

            var (found, _) = ReadStored<T, TFormat>(redisKey, held, KeyLife.Late(expiration), format, out var frame);
            if (found || frame.ReadAgain || frame.Expired)
            {
                return UnreadableReplace.Changed;
            }

            if (BeforeUnreadableReplace is { } hook)
            {
                await hook().ConfigureAwait(false);
            }

            var isNull = IsDefault(value);
            var (serialized, payload) = isNull ? (RedisValue.EmptyString, default(SerializedPayload)) : SerializeValue(value, format);
            _auditKeySize?.Invoke(Logged(cacheKey, redisKey, typeof(T)), serialized);
            using (payload)
            {
                if (!NeverFramed<TFormat>())
                {
                    serialized = FramedUntil(serialized, deadline.At, format.Frame, payload.HeadRoom, age).Stored;
                }

                return await ReplaceUntilAsync(redisKey, held, serialized, deadline).ConfigureAwait(false) switch
                {
                    true => UnreadableReplace.Stored,
                    false => UnreadableReplace.Changed,
                    null => UnreadableReplace.Refused,
                };
            }
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or OutOfMemoryException))
        {
            LogRedisCacheException(ex);
            return UnreadableReplace.Refused;
        }
        finally
        {
            NoteWritten(redisKey);
        }
    }
    /// <summary>The tombstone the key holds, or null; the value is read in full only when its start is the tombstone's.</summary>
    private async ValueTask<RedisValue> ReadTombstoneAsync(RedisKey key)
    {
        if (!await HoldsTombstoneAsync(key).ConfigureAwait(false))
        {
            return RedisValue.Null;
        }

        var held = await Database.StringGetAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false);
        return TombstoneValue.Is(held) ? held : RedisValue.Null;
    }
}
