using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

/// <summary>The key commands on a node that reads entry frames: a frame with a window is judged by its logical expiration, never by its key's TTL alone.</summary>
internal sealed partial class RedisCache
{
    private enum KeyKind
    {
        Missing,
        Plain,
        Tombstone,
        Windowed,
    }

    private static bool IsWrongType(RedisServerException ex) => ex.Message.StartsWith("WRONGTYPE", StringComparison.OrdinalIgnoreCase);

    private static KeyRead ReadOfKeyReply(RedisResult reply, long sentAt, bool fenced)
    {
        var parts = ((RedisResult[]?)reply)!;
        var timeToLive = (long)parts[2];
        var life = KeyLife.Of(timeToLive < 0 ? null : TimeSpan.FromMilliseconds(timeToLive), sentAt);
        switch ((long)parts[0])
        {
            case 0:
                return new KeyRead(KeyKind.Missing, default, life);
            case 3 when fenced:
                return new KeyRead(KeyKind.Tombstone, default, life);
            case 2:
                // The head holds the flags that follow the window; the frame of its first 15 bytes alone has the window.
                var head = ((byte[]?)parts[1])!;
                head[2] = 1;
                return EntryFrame.TryRead(head, out var frame) ? new KeyRead(KeyKind.Windowed, frame, life) : new KeyRead(KeyKind.Plain, default, life);
            default:
                return new KeyRead(KeyKind.Plain, default, life);
        }
    }

    /// <summary>The read script of the key commands; null when scripts are not available, so the caller reads with commands.</summary>
    private async ValueTask<KeyRead?> TryReadKeyByScriptAsync(RedisKey key)
    {
        if (!IsReadScriptAvailable())
        {
            return null;
        }

        if (BeforeAnchoredRead is { } before)
        {
            await before().ConfigureAwait(false);
        }

        var sentAt = Clock.GetTimestamp();
        if (await TryReadScriptAsync(FrameScripts.KeyRead, [key], _logReadScriptUnavailable).ConfigureAwait(false) is not { } reply)
        {
            return null;
        }

        if (AfterAnchoredRead is { } after)
        {
            await after().ConfigureAwait(false);
        }

        return ReadOfKeyReply(reply, sentAt, _tombstoneGrace is not null);
    }

    /// <summary>
    /// The first step of the logical-life read: one transaction on the master with the first three bytes and the PTTL, taking the timestamp right before it is sent.
    /// A value that may be a frame with a window is read again by the anchored read, which judges it with the full grammar.
    /// </summary>
    private async ValueTask<KeyRead> ReadKeyByTransactionAsync(RedisKey key, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (BeforeAnchoredRead is { } before)
        {
            await before().ConfigureAwait(false);
        }

        var sentAt = Clock.GetTimestamp();
        var transaction = Database.CreateTransaction();
        var head = transaction.StringGetRangeAsync(key, 0, 2, CommandFlags.DemandMaster);
        var ttl = transaction.KeyTimeToLiveAsync(key, CommandFlags.DemandMaster);
        RedisValue first;
        TimeSpan? timeToLive;
        try
        {
            if (!await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false))
            {
                throw new InvalidOperationException("The read transaction was not committed");
            }

            timeToLive = await ttl.ConfigureAwait(false);
            try
            {
                first = await head.ConfigureAwait(false);
            }
            catch (RedisServerException ex) when (IsWrongType(ex))
            {
                return new KeyRead(KeyKind.Plain, default, KeyLife.Of(timeToLive, sentAt));
            }
        }
        catch
        {
            head.Observe();
            ttl.Observe();
            throw;
        }

        var firstBytes = ((ReadOnlyMemory<byte>)first).Span;
        if (_tombstoneGrace is not null && TombstoneValue.IsHead(firstBytes))
        {
            return new KeyRead(KeyKind.Tombstone, default, KeyLife.Of(timeToLive, sentAt));
        }

        if (!EntryFrame.LooksWindowed(firstBytes))
        {
            return new KeyRead(KeyKind.Plain, default, KeyLife.Of(timeToLive, sentAt));
        }

        var (value, life) = await ReadAtomicAsync(key, token).ConfigureAwait(false);
        if (!life.IsAnchored)
        {
            // The pipeline gave the read up, so it says nothing about the key.
            throw new InvalidOperationException("The anchored read of the key was not answered");
        }

        if (value.IsNull)
        {
            return new KeyRead(KeyKind.Missing, default, life);
        }

        return TryReadFrame(value, out var frame) && frame.HasWindow ? new KeyRead(KeyKind.Windowed, frame, life) : new KeyRead(KeyKind.Plain, default, life);
    }

    private async ValueTask<KeyRead> ReadKeyAsync(RedisKey key, CancellationToken token) =>
        await TryReadKeyByScriptAsync(key).ConfigureAwait(false) ?? await ReadKeyByTransactionAsync(key, token).ConfigureAwait(false);

    /// <summary>The key's life at the judgment: the logical expiration of a frame with a window, else the deadline of the key; null when the key has ended or has none.</summary>
    private (TimeSpan Left, DateTimeOffset Deadline)? LogicalLife(in KeyRead read)
    {
        if (read.Kind is KeyKind.Missing or KeyKind.Tombstone || !read.Life.IsAnchored)
        {
            return null;
        }

        var deadline = AnchoredDeadline(read.Life, out var now);
        DateTimeOffset end;
        if (read.Kind == KeyKind.Windowed)
        {
            end = read.WindowedFrame.LogicalExpiration(deadline);
        }
        else if (deadline is { } bound)
        {
            end = bound;
        }
        else
        {
            return null;
        }

        return end > now ? (end - now, end) : null;
    }

    /// <summary>Whether the key holds a value that is alive. A frame with a window ends at its logical expiration; a tombstone is no value when the grace is set.</summary>
    private async Task<bool> ExistsUnlessExpiredAsync(RedisKey key)
    {
        if (await TryReadKeyByScriptAsync(key).ConfigureAwait(false) is { } read)
        {
            return read.Kind switch
            {
                KeyKind.Missing or KeyKind.Tombstone => false,
                KeyKind.Windowed => LogicalLife(read) is not null,
                _ => true,
            };
        }

        var flags = ReadFlagsFor(key);
        var batch = Database.CreateBatch();
        var exists = batch.KeyExistsAsync(key, flags);
        var head = batch.StringGetRangeAsync(key, 0, 2, flags);
        batch.Execute();
        RedisValue first;
        try
        {
            var present = await exists.ConfigureAwait(false);
            try
            {
                first = await head.ConfigureAwait(false);
            }
            catch (RedisServerException ex) when (IsWrongType(ex))
            {
                return present;
            }

            if (!present)
            {
                return false;
            }
        }
        catch
        {
            head.Observe();
            throw;
        }

        var firstBytes = ((ReadOnlyMemory<byte>)first).Span;
        if (_tombstoneGrace is not null && TombstoneValue.IsHead(firstBytes))
        {
            return false;
        }

        return !EntryFrame.LooksWindowed(firstBytes) || !(await ReadJudgedAsync(key, default).ConfigureAwait(false)).IsNull;
    }

    /// <summary>The logical life of the key, from one read taken at the send.</summary>
    private async Task<TimeSpan?> TimeToLiveByFrameAsync(RedisKey key)
    {
        var read = await ReadKeyAsync(key, default).ConfigureAwait(false);
        if (read.Kind == KeyKind.Tombstone)
        {
            await RepairTombstoneAsync(key).ConfigureAwait(false);
            return null;
        }

        return LogicalLife(read) is { } life ? life.Left : null;
    }

    /// <summary>The logical expiration of the key, from one read taken at the send.</summary>
    private async Task<DateTime?> ExpireTimeByFrameAsync(RedisKey key)
    {
        var read = await ReadKeyAsync(key, default).ConfigureAwait(false);
        if (read.Kind == KeyKind.Tombstone)
        {
            await RepairTombstoneAsync(key).ConfigureAwait(false);
            return null;
        }

        return LogicalLife(read) is { } life ? life.Deadline.UtcDateTime : null;
    }

    /// <summary>
    /// The deadline a result call reports for a value its run read without one. A frame with a window has none to report, so a value that was
    /// rewritten into one since is not paired with a deadline of its own; any other value gets the deadline of this read.
    /// </summary>
    private async ValueTask<DateTimeOffset?> ReadDeadlineByFrameAsync<T>(CacheKey cacheKey, CancellationToken token) =>
        await RunAsync(
            _read,
            StartOperation<T>(nameof(GetOrAddResultAsync)),
            static async (s, token) =>
            {
                var read = await s.Self.ReadKeyAsync(s.Self.ToRedisKey(s.Key, token), token).ConfigureAwait(false);
                return read.Kind == KeyKind.Windowed || s.Self.LogicalLife(read) is not { } life ? (DateTimeOffset?)null : life.Deadline;
            },
            (Self: this, Key: cacheKey),
            (DateTimeOffset?)null,
            static deadline => deadline is not null,
            _logFailure,
            token).ConfigureAwait(false);

    /// <summary>The add that lost its <c>NX</c> to an expired frame, or to a tombstone when the grace is set, replaces it; any other value, or a frame that is not expired, refuses it.</summary>
    private async ValueTask<bool> AddOverExpiredFrameAsync<TFormat>(RedisKey key, RedisValue serialized, TimeSpan lifetime, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        // An unframed add sends its pair as given: the send form would strip bytes that only look like a frame.
        var plain = NeverFramed<TFormat>();
        var (until, anchor) = plain ? (default(DateTimeOffset?), default(WriteAnchor)) : (format.Frame.Until, format.Frame.Anchor);
        for (var attempt = 0; attempt < FillAttempts; attempt++)
        {
            if (AddSendForm(plain, serialized, lifetime, until, anchor) is not { } send)
            {
                return false;
            }

            if (await Database.StringSetAsync(key, send.Bytes, send.Ttl, When.NotExists, CommandFlags.DemandMaster).ConfigureAwait(false))
            {
                return true;
            }

            var (held, life) = await ReadAtomicOnceAsync(this, key, true, token).ConfigureAwait(false);
            if (held.IsNull)
            {
                continue;
            }

            if (!CanAddOver(held, life))
            {
                return false;
            }

            var replaced = await FormatRewriteScripts.ReplaceStringAsync(
                Database,
                key,
                held,
                (Self: this, Stored: serialized, Life: lifetime, Until: until, Anchor: anchor, Plain: plain),
                static s => s.Self.AddSendForm(s.Plain, s.Stored, s.Life, s.Until, s.Anchor) ?? (RedisValue.Null, TimeSpan.Zero),
                RewriteScriptsOn,
                _rewriteScriptRefused).ConfigureAwait(false);
            switch (replaced)
            {
                case true:
                    return true;
                case null:
                    return false;
            }
        }

        return false;
    }

    /// <summary>The pair an add sends: as given when unframed, else its send form.</summary>
    private (RedisValue Bytes, TimeSpan Ttl)? AddSendForm(bool plain, RedisValue serialized, TimeSpan lifetime, DateTimeOffset? until, in WriteAnchor anchor) =>
        plain ? (serialized, lifetime) : SendFormOf(serialized, lifetime, until, anchor);

    private bool CanAddOver(in RedisValue held, KeyLife life) =>
        (_tombstoneGrace is not null && TombstoneValue.Is(held))
        || (TryReadFrame(held, out var frame) && frame.HasWindow && !IsAlive(held, life));

    /// <summary>What one read of a key learned: its class, the frame when it holds one with a window, and the life of the key from that read.</summary>
    private readonly record struct KeyRead(KeyKind Kind, EntryFrame WindowedFrame, KeyLife Life);
}
