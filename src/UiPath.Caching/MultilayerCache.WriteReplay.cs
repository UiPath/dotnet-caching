using UiPath.Caching.Negotiation;

namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    private const string ReplayNeedsStampMessage = "DisconnectedWriteReplayLimit needs RedisCacheOptions.WriteStamp and a RemoveTombstone grace longer than the connection's command timeout.";

    private WriteReplay? _replay;
    private IReplayTier? _replayTier;
    private IDisposable? _replayViewHandle;
    private EventHandler? _replayRestoredHandler;
    private int _replaying;
    private int _replayAgain;
    private int _replayRead;
    private int _horizonWarned;
    private long _restoredAt;
    private long _restoreGeneration;
    private Task _drain = Task.CompletedTask;

    /// <summary>How many keys wait to be written to the shared tier again.</summary>
    internal int ReplayQueued => _replay?.Count ?? 0;

    /// <summary>The pass that replays the queue, or a finished task when none runs; tests wait on it.</summary>
    internal Task ReplayDrain => Volatile.Read(ref _drain);

    /// <summary>How many writes of new keys were not queued because the limit was reached.</summary>
    internal long ReplayRefused => _replay?.Refused ?? 0;

    /// <summary>How many notes were dropped for waiting longer than the horizon.</summary>
    internal long ReplayExpired => _replay?.Expired ?? 0;

    /// <summary>How many notes were dropped because the clock stepped after they were taken.</summary>
    internal long ReplaySkewed => _replay?.Skewed ?? 0;

    /// <summary>How many notes were dropped because a node joined that leaves no stamped tombstone.</summary>
    internal long ReplayUnsure => _replay?.Unsure ?? 0;

    /// <summary>The place of a write that is about to be made, taken at the call: a failed write is noted with it, though it fails later. None, and no cost, with the limit at zero or while the last view or the clock does not allow a replay.</summary>
    internal WriteReplay.Ticket TakeTicket()
    {
        if (_replay is not { } replay || _replayTier is not { } tier || tier.ReplayView.Verdict != ReplayVerdict.Open)
        {
            return default;
        }

        return tier.NoteStampNow() is > 0 and var stamp ? replay.Take(stamp, _clock.GetTimestamp()) : default;
    }

    // A set or removal that did not reach the shared tier is kept with the stamp of its call; a fill and a rehydration make no note. The closure is made in its own method, because a closure over parameters is allocated at entry, and a write with no ticket must not allocate.
    internal bool NoteSet<T>(CacheEntryOptions options, T? value, CachePolicy policy, WriteReplay.Ticket ticket) =>
        ticket.Stamp != 0 && NoteSetCore(options, value, policy, ticket);

    internal bool NoteRemoval<T>(CacheEntryOptions options, WriteReplay.Ticket ticket) =>
        ticket.Stamp != 0 && NoteRemovalCore<T>(options, ticket);

    private bool NoteSetCore<T>(CacheEntryOptions options, T? value, CachePolicy policy, WriteReplay.Ticket ticket) =>
        Note(options, ticket, 0, (note, token) => ReplaySetAsync(options, value, policy, note, token));

    private bool NoteRemovalCore<T>(CacheEntryOptions options, WriteReplay.Ticket ticket)
    {
        var random = (ushort)Random.Shared.Next(ushort.MaxValue + 1);
        return Note(options, ticket, random, (note, token) => ReplayRemovalAsync<T>(options, note, token));
    }

    private void StartReplay(int limit)
    {
        if (limit <= 0 || !_sharedInner)
        {
            return;
        }

        // The horizon is read at the first pass, not here: it needs the connection, which a cache built while the shared tier is down has not got.
        if (_innerCache is not IReplayTier { Replays: true } tier)
        {
            throw new InvalidOperationException(ReplayNeedsStampMessage);
        }

        _replayTier = tier;
        _replay = new WriteReplay(limit);
        _replayRestoredHandler = (_, _) => ReplayRestored();
        _connectionState.OnConnectionRestored += _replayRestoredHandler;
        _replayViewHandle = tier.OnView(ReplayViewTaken);
    }

    private void StopReplay()
    {
        if (_replayRestoredHandler is { } handler)
        {
            _connectionState.OnConnectionRestored -= handler;
        }

        _replayViewHandle?.Dispose();
    }

    // A batch takes its stamp as it notes: the keys of a batch have no call of their own.
    private void NoteSets<T>(List<CacheEntryValue<T>> entries, CachePolicy policy, bool noted)
    {
        foreach (var entry in entries)
        {
            _replay?.Forget(entry.CacheEntry.CacheKey.Name);
            if (noted)
            {
                NoteSet(entry.CacheEntry, entry.Value, policy, TakeTicket());
            }
        }
    }

    // A key whose write is not reported written is noted; with no results every key is.
    private void NoteChunk<T>(CacheEntryValue<T>[] entries, int count, CachePolicy policy, bool[]? written)
    {
        if (_replay is null)
        {
            return;
        }

        for (var i = 0; i < count; i++)
        {
            _replay.Forget(entries[i].CacheEntry.CacheKey.Name);
            if (written is null || !written[i])
            {
                NoteSet(entries[i].CacheEntry, entries[i].Value, policy, TakeTicket());
            }
        }
    }

    /// <summary>Notes a write of the library path that was not sent, so the tier gets it once it is back. A write that carries a policy, a group's write format, is not kept: its replay would come after the group's lease ended. The local copy goes, since the write is no longer a plain miss.</summary>
    private bool NoteSeamWrite<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, WriteReplay.Ticket ticket, CancellationToken token)
    {
        if (ticket.Stamp == 0 || policy is not null)
        {
            return false;
        }

        try
        {
            return NoteSeamCore(_entryBuilder.BuildEntryOptions<T>(cacheKey, GetExpiration(expiration), token), value, ticket);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogInnerCacheSetError(ex, Logged(cacheKey, typeof(T)));
            return false;
        }
    }

    // The tier is down: the key's older note goes before the ticket is taken, so a call that gets no ticket still replaces it.
    private bool NoteDownWrite<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
    {
        try
        {
            var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, GetExpiration(expiration), token);
            _replay?.Forget(options.CacheKey.Name);
            var ticket = TakeTicket();
            return ticket.Stamp != 0 && policy is null && NoteSeamCore(options, value, ticket);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogInnerCacheSetError(ex, Logged(cacheKey, typeof(T)));
            return false;
        }
    }

    private bool NoteSeamCore<T>(CacheEntryOptions options, T? value, WriteReplay.Ticket ticket)
    {
        var noted = value is null && !_multiLayerCacheOptions.CacheNullValues
            ? NoteRemoval<T>(options, ticket)
            : NoteSet(options, value, _defaultPolicy, ticket);
        return DropLocalOf(options.CacheKey.Name, noted);
    }

    private bool NoteSeamRemoval<T>(CacheKey cacheKey, WriteReplay.Ticket ticket, CancellationToken token)
    {
        if (ticket.Stamp == 0)
        {
            return false;
        }

        try
        {
            var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, default, token);
            return DropLocalOf(options.CacheKey.Name, NoteRemoval<T>(options, ticket));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogInnerCacheRemoveError(ex, Logged(cacheKey, typeof(T)));
            return false;
        }
    }

    private bool NoteDownRemoval<T>(CacheKey cacheKey, CancellationToken token)
    {
        try
        {
            var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, default, token);
            _replay?.Forget(options.CacheKey.Name);
            var ticket = TakeTicket();
            return ticket.Stamp != 0 && DropLocalOf(options.CacheKey.Name, NoteRemoval<T>(options, ticket));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogInnerCacheRemoveError(ex, Logged(cacheKey, typeof(T)));
            return false;
        }
    }

    private bool DropLocalOf(string name, bool noted)
    {
        if (noted)
        {
            RemoveLocal(name);
        }

        return noted;
    }

    // Nothing is kept unless the last view is open, whatever it was at the call: a write in flight across a drop view must not leave a note behind it.
    private bool Note(CacheEntryOptions options, WriteReplay.Ticket ticket, ushort random, WriteReplay.Replayer replayer)
    {
        if (_replay is not { } replay || _replayTier?.ReplayView.Verdict != ReplayVerdict.Open)
        {
            return false;
        }

        if (!replay.TryNote(options.CacheKey.Name, ticket, random, replayer))
        {
            LogReplayQueueFull(Logged(options));
            return false;
        }

        // A restore that came between the read of the connection and the note found nothing to replay.
        if (!GetInnerCacheDisconnected())
        {
            ReplayAgain(replay);
        }

        return true;
    }

    private async ValueTask<ReplayAnswer> ReplaySetAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, WriteReplay.Note note, CancellationToken token)
    {
        try
        {
            var answer = await _replayTier!.ReplaySetAsync(options.CacheKey, value, options.Expiration, policy, note.Stamp, token).ConfigureAwait(false);
            switch (answer)
            {
                case ReplayAnswer.Written or ReplayAnswer.Same:
                    _ = await Layered<T>().PublishSetAsync(options.WithToken(token)).ConfigureAwait(false);
                    break;
                case ReplayAnswer.Lost when _replay?.IsCurrent(options.CacheKey.Name, note) == true:
                    RemoveLocal(options.CacheKey.Name);
                    break;
            }

            return answer;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
        {
            // The tier answers a failed send, so an exception is a write that could not be built: a value the serializer refuses, a type that is not cacheable. It would fail the same on every try, so the note ends.
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return ReplayAnswer.Skipped;
        }
    }

    private async ValueTask<ReplayAnswer> ReplayRemovalAsync<T>(CacheEntryOptions options, WriteReplay.Note note, CancellationToken token)
    {
        try
        {
            var answer = await _replayTier!.ReplayRemoveAsync(options.CacheKey, note.Stamp, note.Random, token).ConfigureAwait(false);
            if (answer is ReplayAnswer.Written or ReplayAnswer.Same)
            {
                _ = await _eventPublisher.CacheRemovedAsync(options.WithToken(token), typeof(T)).ConfigureAwait(false);
            }

            return answer;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
        {
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
            return ReplayAnswer.Skipped;
        }
    }

    // The marks are set at every restore, with notes or not, so a note that comes just after one drains on a view and a sample taken since. The node list is read once for the drain: nothing else reads it after a restore.
    private void ReplayRestored()
    {
        if (_replay is not { } replay || _replayTier is not { } tier)
        {
            return;
        }

        Volatile.Write(ref _restoreGeneration, tier.ReplayView.Generation);
        Volatile.Write(ref _restoredAt, _clock.GetTimestamp());
        Volatile.Write(ref _replayRead, 1);
        if (replay.Count > 0)
        {
            ReplayAgain(replay);
        }
    }

    // Each view is the other trigger: it covers a list that was held, a script that failed and a tier that never went down. A view that drops the notes does so at once, whatever the connection reads, so a node that leaves no stamped tombstone cannot lose its removal to a replay by leaving before the next view.
    private void ReplayViewTaken()
    {
        if (_replay is not { Count: > 0 } replay || _replayTier is not { } tier)
        {
            return;
        }

        if (tier.ReplayView.Verdict == ReplayVerdict.Drop)
        {
            replay.DropAll();
        }
        else if (!GetInnerCacheDisconnected())
        {
            ReplayAgain(replay);
        }
    }

    private void ReplayAgain(WriteReplay replay)
    {
        Volatile.Write(ref _replayAgain, 1);
        StartDrain(replay);
    }

    private void StartDrain(WriteReplay replay)
    {
        if (Interlocked.CompareExchange(ref _replaying, 1, 0) == 0)
        {
            // No token: the drain stops at shutdown by its own check of Disposed, and a start the token cancelled would leave the replaying flag set, since only the drain's finally clears it.
            Volatile.Write(ref _drain, Task.Run(() => DrainReplayAsync(replay), CancellationToken.None));
        }
    }

    private async Task DrainReplayAsync(WriteReplay replay)
    {
        try
        {
            while (!Disposed && Interlocked.Exchange(ref _replayAgain, 0) == 1)
            {
                if (GetInnerCacheDisconnected())
                {
                    return;
                }

                // Cleared after the read: a restore during it asks for no second read, and its own marks decide whether this view serves.
                if (Volatile.Read(ref _replayRead) == 1)
                {
                    await _replayTier!.ReadViewAsync(CancellationToken.None).ConfigureAwait(false);
                    Volatile.Write(ref _replayRead, 0);
                }

                await ReplayPassAsync(replay, _replayTier!).ConfigureAwait(false);
            }
        }
        finally
        {
            Volatile.Write(ref _replaying, 0);

            // A trigger that came after the last pass, before the flag was cleared, is run now.
            if (Volatile.Read(ref _replayAgain) == 1 && !Disposed)
            {
                StartDrain(replay);
            }
        }
    }

    private async Task ReplayPassAsync(WriteReplay replay, IReplayTier tier)
    {
        var view = tier.ReplayView;
        if (view.Verdict == ReplayVerdict.Drop)
        {
            replay.DropAll();
            return;
        }

        if (view.Generation <= Volatile.Read(ref _restoreGeneration) || view.Verdict != ReplayVerdict.Open || tier.StampClock is not { Usable: true } stamps || !stamps.SampledSince(Volatile.Read(ref _restoredAt)))
        {
            return;
        }

        TimeSpan horizon;
        try
        {
            horizon = tier.Horizon;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogReplayHorizonUnread(ex);
            return;
        }

        if (horizon <= TimeSpan.Zero && Interlocked.Exchange(ref _horizonWarned, 1) == 0)
        {
            LogReplayHorizonNone(horizon);
        }

        foreach (var (key, note) in replay.Snapshot())
        {
            if (Disposed || GetInnerCacheDisconnected() || !await ReplayNoteAsync(replay, tier, stamps, horizon, key, note).ConfigureAwait(false))
            {
                return;
            }
        }
    }

    // False ends the pass: the tier is not open for a replay any more, or it did not take this one and the rest would wait as long.
    private async Task<bool> ReplayNoteAsync(WriteReplay replay, IReplayTier tier, WriteStampClock stamps, TimeSpan horizon, string key, WriteReplay.Note note)
    {
        // The verdict is read again before each send: a view that came during the pass may have dropped or held the replay.
        switch (tier.ReplayView.Verdict)
        {
            case ReplayVerdict.Drop:
                replay.DropAll();
                return false;
            case not ReplayVerdict.Open:
                return false;
        }

        if (!replay.IsCurrent(key, note))
        {
            return true;
        }

        // The age is the monotonic time since the note, not the distance of its stamp from the clock, which a step moves.
        var age = _clock.GetElapsedTime(note.Born);
        if (age >= horizon)
        {
            replay.Expire(key, note);
            return true;
        }

        // The server's time at the note less its stamp: a clock that stepped between the note and a sample says so here. The offset is the newest one.
        if (stamps.OffsetMilliseconds is not { } offset || Math.Abs(offset - (note.Stamp - (stamps.Now() - (long)age.TotalMilliseconds))) > (long)WriteStampClock.Cut.TotalMilliseconds)
        {
            replay.Skew(key, note);
            return true;
        }

        if (await note.Replay(note, CancellationToken.None).ConfigureAwait(false) is ReplayAnswer.Failed or ReplayAnswer.Held)
        {
            return false;
        }

        replay.Complete(key, note);
        return true;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Every write kept for replay is dropped at its first pass: the longest a note may wait is {Horizon}. The RemoveTombstone grace must be longer than the connection's command timeout.")]
    private partial void LogReplayHorizonNone(TimeSpan horizon);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The replay of writes made while the shared tier was down waits: the longest a note may wait could not be read.")]
    private partial void LogReplayHorizonUnread(Exception exception);

    [LoggerMessage(Level = LogLevel.Debug, Message = "The write of {CacheKey} made while the shared tier was down is not queued for replay: the queue is full.")]
    private partial void LogReplayQueueFull(LoggedKey cacheKey);
}
