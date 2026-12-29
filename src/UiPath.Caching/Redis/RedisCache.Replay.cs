using UiPath.Caching.Negotiation;
using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache : IReplayTier
{
    // ARGV: operation, write stamp, guard (ms), TTL (ms, 0 for none), bytes to store, inner bytes of a set. Answers 1 written, 2 lost, 3 same.
    // The hex stamp is read in two halves: Redis on Windows, which Azure Cache for Redis runs, reads at most 32 bits with a base of 16.
    internal const string ReplayScript = """
        local OFFSET = 140737488355328
        local function stampOf(v)
          local a, b, f = string.byte(v, 1, 3)
          if a == 15 and b and b >= 48 and b <= 57 then
            local colon = string.find(v, ':', 1, true)
            if not colon then return nil end
            local digits = string.sub(v, colon + 1, colon + 12)
            if #digits < 12 or not string.find(digits, '^%x+$') then return nil end
            local n = tonumber(string.sub(digits, 1, 6), 16) * 16777216 + tonumber(string.sub(digits, 7), 16)
            if n < OFFSET then return nil end
            return n - OFFSET, nil
          end
          if a ~= 14 or b ~= 1 or not f or f < 32 or f >= 64 then return nil end
          f = f - 32
          local o = 3
          if bit.band(f, 16) ~= 0 then o = 11
          elseif bit.band(f, 8) ~= 0 then o = 19
          elseif bit.band(f, 1) ~= 0 then o = 15 end
          if bit.band(f, 2) ~= 0 then o = o + 8 end
          if bit.band(f, 4) ~= 0 then
            if #v < o + 2 then return nil end
            o = o + 2 + string.byte(v, o + 1) + 256 * string.byte(v, o + 2)
          end
          if #v < o + 8 then return nil end
          local n = 0
          for i = 8, 1, -1 do n = n * 256 + string.byte(v, o + i) end
          if n <= 0 then return nil end
          return n, o + 8
        end
        local op, stamp, guard, ttl, bytes, inner = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4]), ARGV[5], ARGV[6]
        local function put()
          if ttl > 0 then redis.call('SET', KEYS[1], bytes, 'PX', ttl) else redis.call('SET', KEYS[1], bytes) end
          return 1
        end
        local ok, v = pcall(redis.call, 'GET', KEYS[1])
        if not ok then
          local e = v
          if type(e) == 'table' then e = e.err end
          if string.find(tostring(e), 'WRONGTYPE', 1, true) then return 2 end
          error(v)
        end
        if not v then return put() end
        if v == bytes then return 3 end
        local s, o = stampOf(v)
        if not s then return 2 end
        if op == 'S' then
          if s == stamp and o and string.sub(v, o + 1) == inner then return 3 end
          if stamp > s + guard then return put() end
          return 2
        end
        if s <= stamp then return put() end
        return 2
        """;

    private const string SetOperation = "S";
    private const string RemoveOperation = "R";
    private const long ReplayWritten = 1;
    private const long ReplayLost = 2;
    private const long ReplaySame = 3;

    // Not a script reply: the set's life ran out before an attempt was sent, so nothing was.
    private const long ReplayLapsed = -1;

    private static readonly TimeSpan DefaultCommandTimeout = TimeSpan.FromSeconds(5);

    private TimeSpan? _commandTimeout;

    bool IReplayTier.Replays => _writeStamp;

    WriteStampClock? IReplayTier.StampClock => _writeStamp ? FrameWrites.StampClock : null;

    ReplayView IReplayTier.ReplayView => FrameWrites.ReplayView;

    TimeSpan IReplayTier.Horizon => _writeStamp && ReplayGrace is { } grace ? grace - CommandTimeout : TimeSpan.Zero;

    private TimeSpan CommandTimeout => _commandTimeout ??= ReadCommandTimeout();

    long IReplayTier.NoteStampNow() => _writeStamp ? FrameWrites.NoteStampNow() : 0;

    Task IReplayTier.ReadViewAsync(CancellationToken cancellationToken) => FrameWrites.ReadViewAsync(cancellationToken);

    IDisposable IReplayTier.OnView(Action handler) => FrameWrites.OnView(handler);

    async ValueTask<ReplayAnswer> IReplayTier.ReplaySetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, long stamp, CancellationToken cancellationToken)
        where T : default
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, cancellationToken);
        if (!_writeStamp || WriteStampNow() == 0)
        {
            return ReplayAnswer.Held;
        }

        var frame = FrameFor(policy);
        if (frame.IsNone)
        {
            return ReplayAnswer.Held;
        }

        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        return format.IsDefault
            ? await ReplaySetCoreAsync(cacheKey, redisKey, value, expiration, stamp, new FramedFormat<PlainFormat>(default, frame), cancellationToken).ConfigureAwait(false)
            : await ReplaySetCoreAsync(cacheKey, redisKey, value, expiration, stamp, new FramedFormat<ValueFormat>(format, frame), cancellationToken).ConfigureAwait(false);
    }

    async ValueTask<ReplayAnswer> IReplayTier.ReplayRemoveAsync(CacheKey cacheKey, long stamp, ushort random, CancellationToken cancellationToken)
    {
        var redisKey = ToRedisKey(cacheKey, cancellationToken);
        if (ReplayGrace is not { } grace || !_writeStamp)
        {
            return ReplayAnswer.Skipped;
        }

        var tombstone = TombstoneValue.Create((long)grace.TotalMilliseconds, stamp, random);
        return await ReplayAsync(redisKey, RemoveOperation, stamp, (long)grace.TotalMilliseconds, tombstone, RedisValue.EmptyString, cancellationToken).ConfigureAwait(false);
    }

    // The time a command is given before the client abandons it: a script abandoned then may still land later.
    private TimeSpan ReadCommandTimeout()
    {
        try
        {
            return Database.Multiplexer?.Configuration is { Length: > 0 } rendered && ConfigurationOptions.Parse(rendered).AsyncTimeout is > 0 and var milliseconds
                ? TimeSpan.FromMilliseconds(milliseconds)
                : DefaultCommandTimeout;
        }
        catch (ArgumentException)
        {
            return DefaultCommandTimeout;
        }
    }

    private async ValueTask<ReplayAnswer> ReplaySetCoreAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, DateTimeOffset expiration, long stamp, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var isNull = IsDefault(value);
        if (!CanStore(cacheKey, redisKey, isNull, typeof(T)))
        {
            return ReplayAnswer.Skipped;
        }

        WriteAnchor anchor = default;
        if (expiration != DateTimeOffset.MaxValue && WriteAnchor.Validate(Clock, expiration, out anchor) is null)
        {
            return ReplayAnswer.Skipped;
        }

        var (serialized, payload) = isNull ? (RedisValue.EmptyString, default(SerializedPayload)) : SerializeValue(value, format);
        using (payload)
        {
            var stored = FramedUntil(serialized, expiration, format.Frame, payload.HeadRoom, stamp: stamp).Stored;
            if (new AnchoredWriteDeadline(expiration, anchor).Send(this, stored) is not { } send)
            {
                return ReplayAnswer.Skipped;
            }

            // A gate that closed since the frame was built left no flag 32 in the bytes: nothing is sent.
            if (!EntryFrame.TryReadWriteStamp((ReadOnlyMemory<byte>)send.Bytes, out var sentStamp) || sentStamp != stamp)
            {
                return ReplayAnswer.Held;
            }

            return await ReplayAsync(redisKey, SetOperation, stamp, 0, send.Bytes, serialized, token, (expiration, anchor)).ConfigureAwait(false);
        }
    }

    /// <summary>One replay script; a set's TTL is the life left to <paramref name="deadline"/> at each attempt, so a retry keeps the original deadline, and none is sent once it has passed.</summary>
    private async ValueTask<ReplayAnswer> ReplayAsync(RedisKey redisKey, string operation, long stamp, long ttlMilliseconds, RedisValue bytes, RedisValue inner, CancellationToken token, (DateTimeOffset At, WriteAnchor Anchor)? deadline = null)
    {
        if (!ReplayScriptsOn)
        {
            return ReplayAnswer.Failed;
        }

        NoteWritten(redisKey);
        try
        {
            var reply = await (operation == RemoveOperation ? _remove : _write).ExecuteAsync(static async (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                var ttl = s.Deadline is { } d ? s.Self.ReplayTtlNow(s.Bytes, d.At, d.Anchor) : s.Ttl;
                if (ttl == ReplayLapsed)
                {
                    return ReplayLapsed;
                }

                var arguments = new RedisValue[] { s.Operation, s.Stamp, (long)WriteStampClock.Guard.TotalMilliseconds, ttl, s.Bytes, s.Inner };
                return (long)await s.Self.Database.ScriptEvaluateAsync(ReplayScript, [s.Key], arguments, CommandFlags.DemandMaster).ConfigureAwait(false);
            },
            (Self: this, Key: redisKey, Operation: operation, Stamp: stamp, Ttl: ttlMilliseconds, Bytes: bytes, Inner: inner, Deadline: deadline),
            0L,
            token).ConfigureAwait(false);
            return reply switch
            {
                ReplayWritten => ReplayAnswer.Written,
                ReplayLost => ReplayAnswer.Lost,
                ReplaySame => ReplayAnswer.Same,
                ReplayLapsed => ReplayAnswer.Skipped,
                _ => ReplayAnswer.Failed,
            };
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            ReplayScriptsRefused(ex);
            return ReplayAnswer.Failed;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
        {
            LogRedisCacheException(ex);
            return ReplayAnswer.Failed;
        }
    }

    /// <summary>The TTL in milliseconds a replayed set sends now: the life left to <paramref name="at"/> plus the window of its frame, as the set's send form has it; 0 for no TTL, and <see cref="ReplayLapsed"/> once the life left has run out or the TTL is under 1 ms.</summary>
    private long ReplayTtlNow(RedisValue bytes, DateTimeOffset at, in WriteAnchor anchor)
    {
        var left = anchor.Left(Clock, at);
        if (left <= TimeSpan.Zero)
        {
            return ReplayLapsed;
        }

        // The bytes carry the stamp, so the gate was open for them: the send form is the frame as it is, with its window.
        var ttl = SendFormFor(bytes, left, new SendGate(Frames: true, Stamps: true)).Ttl;
        if (ttl == TimeSpan.MaxValue)
        {
            return 0;
        }

        return RedisUtils.Sendable(ttl) ? (long)Math.Ceiling(ttl.TotalMilliseconds) : ReplayLapsed;
    }

    private void ReplayScriptsRefused(Exception ex)
    {
        ReplayScriptRefused();
        LogRewriteScriptRefused(ex);
    }
}
