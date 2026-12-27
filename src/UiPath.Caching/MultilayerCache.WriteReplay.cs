namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    private const string ReplayNeedsStampMessage = "DisconnectedWriteReplayLimit needs RedisCacheOptions.WriteStamp and a RemoveTombstone grace longer than the connection's command timeout.";

    private WriteReplay? _replay;
    private WriteReplayEngine? _replayEngine;

    /// <summary>How many keys wait to be written to the shared tier again.</summary>
    internal int ReplayQueued => _replay?.Count ?? 0;

    /// <summary>The pass that replays the queue, or a finished task when none runs; tests wait on it.</summary>
    internal Task ReplayDrain => _replayEngine?.Drain ?? Task.CompletedTask;

    /// <summary>How many writes of new keys were not queued because the limit was reached.</summary>
    internal long ReplayRefused => _replay?.Refused ?? 0;

    /// <summary>How many notes were dropped for waiting longer than the horizon.</summary>
    internal long ReplayExpired => _replay?.Expired ?? 0;

    /// <summary>How many notes were dropped because the clock stepped after they were taken.</summary>
    internal long ReplaySkewed => _replay?.Skewed ?? 0;

    /// <summary>How many notes were dropped because a node joined that leaves no stamped tombstone.</summary>
    internal long ReplayUnsure => _replay?.Unsure ?? 0;

    /// <summary>The place of a write that is about to be made, taken at the call: a failed write is noted with it, though it fails later. None, and no cost, with the limit at zero or while the last view or the clock does not allow a replay.</summary>
    internal WriteReplay.Ticket TakeTicket() => _replayEngine?.TakeTicket() ?? default;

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

        _replayEngine = new WriteReplayEngine(limit, tier, _connectionState, GetInnerCacheDisconnected, _clock, () => Disposed, _logger);
        _replay = _replayEngine.Store;
    }

    private void StopReplay() => _replayEngine?.Detach();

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

    private bool Note(CacheEntryOptions options, WriteReplay.Ticket ticket, ushort random, WriteReplay.Replayer replayer)
    {
        if (_replayEngine is not { } engine)
        {
            return false;
        }

        var noted = engine.Note(options.CacheKey.Name, ticket, random, replayer, out var full);
        if (full)
        {
            LogReplayQueueFull(Logged(options));
        }

        return noted;
    }

    private async ValueTask<ReplayAnswer> ReplaySetAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, WriteReplay.Note note, CancellationToken token)
    {
        try
        {
            var stored = StoredFill(options.CacheKey.Name);
            var answer = await ((IReplayTier)_innerCache).ReplaySetAsync(options.CacheKey, value, options.Expiration, policy, note.Stamp, token).ConfigureAwait(false);
            FillReplaced(options.CacheKey.Name, stored, answer is ReplayAnswer.Written or ReplayAnswer.Same);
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
            var stored = StoredFill(options.CacheKey.Name);
            var answer = await ((IReplayTier)_innerCache).ReplayRemoveAsync(options.CacheKey, note.Stamp, note.Random, token).ConfigureAwait(false);
            FillReplaced(options.CacheKey.Name, stored, answer is ReplayAnswer.Written or ReplayAnswer.Same);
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

    [LoggerMessage(Level = LogLevel.Debug, Message = "The write of {CacheKey} made while the shared tier was down is not queued for replay: the queue is full.")]
    private partial void LogReplayQueueFull(LoggedKey cacheKey);
}
