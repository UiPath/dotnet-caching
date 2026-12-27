using UiPath.Caching.Negotiation;
using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

/// <summary>What the router's library path asks of the Redis-only cache: frames and stamps for the groups that write the library's format, and a note for a write that did not reach Redis.</summary>
internal sealed partial class RedisCache : IWriteNotes
{
    private readonly int _replayLimit;

    private readonly TimeSpan? _libraryGrace;

    private WriteReplayEngine? _replayEngine;

    /// <summary>Whether this cache keeps the writes it could not send.</summary>
    internal bool KeepsNotes => _replayEngine is not null;

    /// <summary>How many keys wait to be written again.</summary>
    internal int ReplayQueued => _replayEngine?.Store.Count ?? 0;

    /// <summary>The pass that replays the queue, or a finished task when none runs; tests wait on it.</summary>
    internal Task ReplayDrain => _replayEngine?.Drain ?? Task.CompletedTask;

    /// <summary>The router frames the writes of its cut-over groups on this cache.</summary>
    internal bool FramesLibraryWrites => _libraryFrames is not null;

    private TimeSpan? ReplayGrace => _tombstoneGrace ?? _libraryGrace;

    /// <summary>The delete of the migration seam under a group's policy: a group that writes the library's format leaves a stamped tombstone, any other delete is the seam's own.</summary>
    public async ValueTask<StoreOutcome> DeleteAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token)
    {
        _replayEngine?.Store.Forget(cacheKey.Name);
        if (!TombstonesUnder(policy))
        {
            return await DeleteAsync<T>(cacheKey, token).ConfigureAwait(false);
        }

        RedisKey redisKey;
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            if (token.IsCancellationRequested || !IsConnected || !TryToRedisKey(cacheKey, token, out redisKey))
            {
                return StoreOutcome.NotSent;
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogRedisCacheException(ex);
            return StoreOutcome.NotSent;
        }

        var trace = new SendTrace();
        try
        {
            await SendTombstoneAsync<T>(redisKey, trace, token).ConfigureAwait(false);
            return trace.Outcome();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return trace.Outcome();
        }
    }

    TimeSpan? IWriteNotes.NoteWrite<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, Func<WriteHold> current, Func<ValueTask>? landed, CancellationToken token)
        where T : default
    {
        if (_replayEngine is not { } engine)
        {
            return null;
        }

        // The key's older note goes first, so a call that gets no ticket still replaces it.
        engine.Store.Forget(cacheKey.Name);
        if (!FramesUnder(policy))
        {
            return null;
        }

        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            var ticket = engine.TakeTicket();
            return ticket.Stamp != 0 && engine.Note(cacheKey.Name, ticket, 0, (note, cancel) => ReplayNotedSetAsync(cacheKey, value, expiration, current, landed, note, cancel), out _) ? ReplayGrace : null;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogRedisCacheException(ex);
            return null;
        }
    }

    TimeSpan? IWriteNotes.NoteRemoval<T>(CacheKey cacheKey, CachePolicy? policy, Func<WriteHold> current, Func<ValueTask>? landed, CancellationToken token)
    {
        if (_replayEngine is not { } engine)
        {
            return null;
        }

        engine.Store.Forget(cacheKey.Name);
        if (!FramesUnder(policy))
        {
            return null;
        }

        var ticket = engine.TakeTicket();
        var random = (ushort)Random.Shared.Next(ushort.MaxValue + 1);
        return ticket.Stamp != 0 && engine.Note(cacheKey.Name, ticket, random, (note, cancel) => ReplayNotedRemovalAsync(cacheKey, current, landed, note, cancel), out _) ? ReplayGrace : null;
    }

    /// <summary>The removal of several keys under a group's policy: a tombstone for each while the group's removals leave one, the plain removal otherwise. The notes of the keys go first.</summary>
    internal ValueTask<bool> RemoveAsync<T>(CacheKey[] cacheKeys, CachePolicy? policy, CancellationToken token)
    {
        ForgetNotes(cacheKeys);
        return TombstonesUnder(policy) ? RemoveAsync<T>(Array.ConvertAll(cacheKeys, key => ToRedisKey(key, token)), _libraryGrace, token) : RemoveAsync<T>(cacheKeys, token);
    }

    /// <summary>Forgets the notes of keys that a batch writes or removes, so an older note cannot land over the batch.</summary>
    internal void ForgetNotes(IEnumerable<CacheKey> cacheKeys)
    {
        if (_replayEngine is not { } engine)
        {
            return;
        }

        foreach (var key in cacheKeys)
        {
            engine.Store.Forget(key.Name);
        }
    }

    /// <summary>The replay of the writes the router noted; started once the frame writes are set, since it listens to the node list through them.</summary>
    internal void StartReplay()
    {
        if (_replayLimit > 0 && _replayEngine is null)
        {
            _replayEngine = new WriteReplayEngine(_replayLimit, this, this, () => !IsConnected, Clock, () => false, _logger);
        }
    }

    /// <summary>The write of the migration seam under a group that writes the library's format: framed, stamped and acknowledged through its trace. Any other write is the seam's own.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<StoreOutcome> WriteLibraryAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
    {
        _replayEngine?.Store.Forget(cacheKey.Name);
        var frame = FrameFor(policy);
        if (frame.IsNone)
        {
            return await WritePlainAsync(cacheKey, value, expiration, policy, token).ConfigureAwait(false);
        }

        RedisKey redisKey;
        ValueFormat format;
        WriteAnchor anchor;
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            if (token.IsCancellationRequested || !IsConnected || !TryToRedisKey(cacheKey, token, out redisKey))
            {
                return StoreOutcome.NotSent;
            }

            format = FormatFor(policy, forWrite: true);
            _ = CallerDurationAnchored(expiration, out anchor);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogRedisCacheException(ex);
            return StoreOutcome.NotSent;
        }

        frame = frame with { Until = expiration, Anchor = anchor };
        var trace = new SendTrace();
        try
        {
            if (format.IsDefault)
            {
                await SendFramedSetAsync(cacheKey, redisKey, value, expiration, anchor, new FramedFormat<PlainFormat>(default, frame), trace, token).ConfigureAwait(false);
            }
            else
            {
                await SendFramedSetAsync(cacheKey, redisKey, value, expiration, anchor, new FramedFormat<ValueFormat>(format, frame), trace, token).ConfigureAwait(false);
            }

            return trace.Outcome();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return trace.Outcome();
        }
    }

    private async ValueTask SendFramedSetAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, DateTimeOffset until, WriteAnchor anchor, TFormat format, SendTrace trace, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        NoteWritten(redisKey);
        var operation = StartOperation<T>(nameof(WriteAsync));
        var ret = false;
        try
        {
            var (serialized, payload) = IsDefault(value) ? (RedisValue.EmptyString, default(SerializedPayload)) : SerializeValue(value, format);
            _auditKeySize?.Invoke(Logged(cacheKey, redisKey, typeof(T)), serialized);
            using (payload)
            {
                var stored = FramedUntil(serialized, until, format.Frame, payload.HeadRoom).Stored;
                ret = await _write.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    if (s.Self.SendFormLeft(s.Stored, s.Until, s.Anchor) is not { } send)
                    {
                        return new ValueTask<bool>(false);
                    }

                    s.Trace.MarkSent();
                    return s.Trace.AcknowledgeAsync((s.Self, s.Key, send.Bytes, send.Ttl), static c => c.Self.Database.StringSetAsync(c.Key, c.Bytes, c.Ttl, When.Always, CommandFlags.DemandMaster));
                },
                (Self: this, Key: redisKey, Stored: stored, Until: until, Anchor: anchor, Trace: trace),
                default,
                token).ConfigureAwait(false);
            }

            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }
    }

    private bool FramesUnder(CachePolicy? policy) => _libraryFrames is { } rule && rule.When(policy);

    // A removal under the limit leaves its tombstone unless the view says the limit is off, so a held view or a closed frame gate cannot turn it into a plain delete that a replayed set then beats.
    private bool TombstonesUnder(CachePolicy? policy) => FramesUnder(policy) && FrameWrites.ReplayView.Verdict != ReplayVerdict.Drop;

    private async ValueTask SendTombstoneAsync<T>(RedisKey redisKey, SendTrace trace, CancellationToken token)
    {
        var ret = false;
        token.ThrowIfCancellationRequested();
        NoteWritten(redisKey);
        var operation = StartOperation<T>();
        try
        {
            ret = await _remove.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                s.Trace.MarkSent();
                return s.Trace.AcknowledgeAsync((s.Self, s.Key, Grace: s.Self._libraryGrace!.Value), static c => c.Self.Database.StringSetAsync(c.Key, c.Self.NewTombstone(c.Grace), c.Grace, When.Always, CommandFlags.DemandMaster));
            },
            (Self: this, Key: redisKey, Trace: trace),
            default,
            token).ConfigureAwait(false);
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }
    }

    private async ValueTask<ReplayAnswer> ReplayNotedSetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, Func<WriteHold> current, Func<ValueTask>? landed, WriteReplay.Note note, CancellationToken token)
    {
        var held = current();
        using (held.Hold)
        {
            // The group may have left the library's format since the note: its writes would then be read by the source again.
            if (!FramesUnder(held.Policy))
            {
                return ReplayAnswer.Skipped;
            }

            try
            {
                return await AnnounceAsync(await ((IReplayTier)this).ReplaySetAsync(cacheKey, value, expiration, held.Policy, note.Stamp, token).ConfigureAwait(false), landed).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
            {
                LogRedisCacheException(ex);
                return ReplayAnswer.Skipped;
            }
        }
    }

    private async ValueTask<ReplayAnswer> ReplayNotedRemovalAsync(CacheKey cacheKey, Func<WriteHold> current, Func<ValueTask>? landed, WriteReplay.Note note, CancellationToken token)
    {
        var held = current();
        using (held.Hold)
        {
            if (!FramesUnder(held.Policy))
            {
                return ReplayAnswer.Skipped;
            }

            try
            {
                return await AnnounceAsync(await ((IReplayTier)this).ReplayRemoveAsync(cacheKey, note.Stamp, note.Random, token).ConfigureAwait(false), landed).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
            {
                LogRedisCacheException(ex);
                return ReplayAnswer.Skipped;
            }
        }
    }

    private async ValueTask<ReplayAnswer> AnnounceAsync(ReplayAnswer answer, Func<ValueTask>? landed)
    {
        if (landed is not null && answer is ReplayAnswer.Written or ReplayAnswer.Same)
        {
            try
            {
                await landed().ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
            {
                LogRedisCacheException(ex);
            }
        }

        return answer;
    }
}
