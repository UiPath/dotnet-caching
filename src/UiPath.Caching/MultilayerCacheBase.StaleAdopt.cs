using System.Collections.Concurrent;

namespace UiPath.Caching;

/// <summary>Adopting the expired copy a stale miss of the shared tier carries, so a cold node can fall back to it when its generator fails.</summary>
public abstract partial class MultilayerCacheBase
{
    private const int StaleMissStripes = 1024;
    private const int OwedStaleDropCap = 1024;
    private int _staleCopyIgnoredWarned;
    private int _staleCopySizeWarned;

    // Per stripe of keys, the UTC ticks until which a peer may still hold a copy from a stale miss this cache read; made at the first one.
    private long[]? _staleMissUntil;

    // Keys whose generated value could not remove the expired copy Redis holds, as UTC ticks: the value's time, and the time after which no copy older than it can be served.
    private ConcurrentDictionary<string, (long Barrier, long Until)>? _staleDropOwed;
    private int _staleDropNotes;
    private int _staleDropCapWarned;

    // UTC ticks until which a key that found no room for a note is refused every stale copy: the cap is full, so no copy of an unnoted key can be told from one that is owed.
    private long _staleDropOverflowUntil;
    private long _staleDropEarliestEnd = long.MaxValue;

    /// <summary>How many keys hold a note of a copy they could not remove.</summary>
    internal int StaleDropNoteCount => Volatile.Read(ref _staleDropNotes);

    /// <summary>How many keys the table of notes holds, which is <see cref="StaleDropNoteCount"/> when the count is exact.</summary>
    internal int StaleDropEntries => Volatile.Read(ref _staleDropOwed)?.Count ?? 0;

    internal long StaleDropEarliestEnd => Volatile.Read(ref _staleDropEarliestEnd);

    /// <summary>Called with the key each time a note is made or renewed, for a test that waits for a run that outlives its caller.</summary>
    internal Action<string>? StaleDropNoted { get; set; }

    private protected bool HearsPeers => _topicProvider is not NullTopicProvider;

    /// <summary>Whether the cache receives peer events and its shared tier can return an expired copy.</summary>
    private protected bool StaleEligible => HearsPeers && _innerTier.GivesStaleCopies;

    private protected virtual string StaleCopyIgnoredReason =>
        HearsPeers ? "its shared tier does not hand back expired copies (RedisCacheOptions.EntryMetadataEnabled is off, or the tier is not Redis)" : "it hears no peer events";

    /// <summary>
    /// Notes that a generated value for <paramref name="name"/> could not remove the expired copy Redis holds, as the tier reads as down or the removal failed. While the note lasts,
    /// <see cref="RefusesStale"/> keeps this node from adopting or serving a copy that is not newer than the value. The note is made for the policy's stale age, however long, and is removed
    /// when a removal of the key is confirmed, when a newer copy or a fresh value is read, at the cap when its time has passed, or when the tier is back and its time has passed.
    /// A key already noted is always updated. A new key is noted only while fewer than <see cref="OwedStaleDropCap"/> keys are; past that the cache fails closed, and the first key
    /// that is not noted is logged: every stale copy is refused until the longest such key's stale age has passed.
    /// </summary>
    internal void OweStaleDrop(string name, CachePolicy policy)
    {
        // A cache that adopts no copy reads no note.
        if (!StaleEligible)
        {
            return;
        }

        var now = _clock.GetUtcNow().UtcTicks;
        var owed = Volatile.Read(ref _staleDropOwed);
        if (owed is null)
        {
            var created = new ConcurrentDictionary<string, (long, long)>(StringComparer.Ordinal);
            owed = Interlocked.CompareExchange(ref _staleDropOwed, created, null) ?? created;
        }

        var life = Math.Max(StaleCopy.MaxAge(policy).Ticks, 0);
        var note = (Barrier: now, Until: life > long.MaxValue - now ? long.MaxValue : now + life);
        // Every change of the table is a compare of the pair it saw, so the counter holds exactly the entries that exist.
        while (true)
        {
            if (owed.TryGetValue(name, out var held))
            {
                if (owed.TryUpdate(name, note, held))
                {
                    break;
                }

                continue;
            }

            if (!TryReserveOwedStaleDropNote(owed, now))
            {
                RefuseUnnotedStale(note.Until);
                return;
            }

            if (owed.TryAdd(name, note))
            {
                break;
            }

            // Another caller noted the key first: its slot is the one that counts.
            Interlocked.Decrement(ref _staleDropNotes);
        }

        // After the note is in the table, so a prune that resets the gate from the table cannot leave it above this note's end.
        LowerEarliestEnd(note.Until);
        StaleDropNoted?.Invoke(name);
    }

    /// <summary>The instant a note of this cache is stamped with, for <see cref="ClearStaleDrop"/> to leave a note made after it.</summary>
    internal long StaleDropNow() => _clock.GetUtcNow().UtcTicks;

    /// <summary>Ends the note of a key whose expired copy is gone, unless the note was made after <paramref name="before"/>, the instant the removal or read began.</summary>
    internal void ClearStaleDrop(string name, long before)
    {
        if (Volatile.Read(ref _staleDropOwed) is { } owed && owed.TryGetValue(name, out var note) && note.Barrier <= before)
        {
            RemoveOwedStaleDrop(owed, new KeyValuePair<string, (long Barrier, long Until)>(name, note));
        }
    }

    /// <summary>Warns once when a policy requests a copy this cache cannot adopt.</summary>
    private protected void WarnStaleCopyIgnored()
    {
        if (Volatile.Read(ref _staleCopyIgnoredWarned) == 0 && Interlocked.Exchange(ref _staleCopyIgnoredWarned, 1) == 0)
        {
            LogStaleCopyIgnored(Name, StaleCopyIgnoredReason);
        }
    }

    /// <summary>Notes that peers may hold the copy of <paramref name="miss"/> until it ends, so a fill that replaces it is announced.</summary>
    private protected void NoteStaleMiss(string name, IStaleMiss miss)
    {
        var stripes = Volatile.Read(ref _staleMissUntil);
        if (stripes is null)
        {
            Interlocked.CompareExchange(ref _staleMissUntil, new long[StaleMissStripes], null);
            stripes = Volatile.Read(ref _staleMissUntil)!;
        }

        ref var slot = ref stripes[StaleMissStripe(name)];
        var until = miss.Until.UtcTicks;
        var seen = Volatile.Read(ref slot);
        while (seen < until)
        {
            var prior = Interlocked.CompareExchange(ref slot, until, seen);
            if (prior == seen)
            {
                return;
            }

            seen = prior;
        }
    }

    /// <summary>Whether the copy of <paramref name="miss"/> is no newer than a generated value that could not remove it: it is then no answer, and a copy written after that value ends the note.</summary>
    private protected bool RefusesStale(string name, IStaleMiss miss)
    {
        if (Volatile.Read(ref _staleDropOwed) is not { } owed || !owed.TryGetValue(name, out var note))
        {
            // A key past the cap has no note: the copy is refused as long as any such key may have left one.
            return _clock.GetUtcNow().UtcTicks < Volatile.Read(ref _staleDropOverflowUntil);
        }

        if (miss.LogicalExpiration.UtcTicks <= note.Barrier)
        {
            return true;
        }

        RemoveOwedStaleDrop(owed, new KeyValuePair<string, (long Barrier, long Until)>(name, note));
        return false;
    }

    /// <summary>Whether a peer may still hold a copy of the key from a stale miss this cache read.</summary>
    private protected bool MayHoldStaleCopy(string name) =>
        Volatile.Read(ref _staleMissUntil) is { } stripes && _clock.GetUtcNow().UtcTicks < Volatile.Read(ref stripes[StaleMissStripe(name)]);

    /// <summary>Keeps the copy of <paramref name="miss"/> as the key's fail-safe value, unless a peer change or lost events since <paramref name="epoch"/> and <paramref name="change"/>, or a newer kept value, refuse it.</summary>
    private protected void AdoptStale(string name, TopicKey topic, IStaleMiss miss, long epoch, long change, CachePolicy policy)
    {
        // Bounds measured on another clock than the cache's cannot be served by it.
        if (policy.FailSafeEnabled != true || !Keeps(miss.Kept))
        {
            return;
        }

        long size;
        try
        {
            size = LocalSize(miss.Kept);
        }
        catch (Exception ex)
        {
            // As a local write the size provider fails: the copy is not kept, and the read goes on.
            if (Volatile.Read(ref _staleCopySizeWarned) == 0 && Interlocked.Exchange(ref _staleCopySizeWarned, 1) == 0)
            {
                LogStaleCopySizeFailed(ex, Name);
            }
            else
            {
                LogStaleCopySizeFailedAgain(ex, Name);
            }

            return;
        }

        var stale = Volatile.Read(ref _stale) ?? CreateStale();
        InLocalTurn(
            name,
            (Stale: stale, Name: name, Topic: topic, Miss: miss, Size: size, Epoch: epoch, Change: change),
            static s => s.Stale.KeepExpired(s.Name, s.Topic, s.Miss.Kept, s.Miss.LogicalExpiration, s.Miss.Until, s.Size, s.Epoch, s.Change) is not null);
    }

    private protected virtual long LocalSize(ICacheEntry entry) => 0;

    private static int StaleMissStripe(string name) => (int)((uint)StringComparer.Ordinal.GetHashCode(name) % StaleMissStripes);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cache {Cache} ignores FailSafeDistributedEnabled: {Reason}, so it never falls back to the expired copy in Redis.")]
    private partial void LogStaleCopyIgnored(string cache, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cache {Cache} could not size the expired copy from Redis, so it does not keep it.")]
    private partial void LogStaleCopySizeFailed(Exception ex, string cache);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Cache {Cache} could not size the expired copy from Redis, so it does not keep it.")]
    private partial void LogStaleCopySizeFailedAgain(Exception ex, string cache);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cache {Cache} holds {Cap} notes of expired copies it could not remove, so it refuses every expired copy from Redis until the oldest of them could no longer be served.")]
    private partial void LogStaleDropNotesFull(string cache, int cap);

    private void RefuseUnnotedStale(long until)
    {
        var seen = Volatile.Read(ref _staleDropOverflowUntil);
        while (seen < until)
        {
            var prior = Interlocked.CompareExchange(ref _staleDropOverflowUntil, until, seen);
            if (prior == seen)
            {
                break;
            }

            seen = prior;
        }

        if (Volatile.Read(ref _staleDropCapWarned) == 0 && Interlocked.Exchange(ref _staleDropCapWarned, 1) == 0)
        {
            LogStaleDropNotesFull(Name, OwedStaleDropCap);
        }
    }

    /// <summary>Takes a slot for a new note, a hard cap the count never passes; at the cap, notes that ended are removed first, whenever one has ended.</summary>
    private bool TryReserveOwedStaleDropNote(ConcurrentDictionary<string, (long Barrier, long Until)> owed, long now)
    {
        if (TryTakeStaleDropSlot())
        {
            return true;
        }

        // The earliest end of any note says whether a scan can free a slot, so a burst of new keys scans once for the ended notes and not once per key.
        if (Volatile.Read(ref _staleDropEarliestEnd) <= now)
        {
            PruneOwedStaleDrops(owed, now);
        }

        return TryTakeStaleDropSlot();
    }

    private void LowerEarliestEnd(long until)
    {
        var seen = Volatile.Read(ref _staleDropEarliestEnd);
        while (until < seen)
        {
            var prior = Interlocked.CompareExchange(ref _staleDropEarliestEnd, until, seen);
            if (prior == seen)
            {
                return;
            }

            seen = prior;
        }
    }

    private bool TryTakeStaleDropSlot()
    {
        var count = Volatile.Read(ref _staleDropNotes);
        while (count < OwedStaleDropCap)
        {
            var prior = Interlocked.CompareExchange(ref _staleDropNotes, count + 1, count);
            if (prior == count)
            {
                return true;
            }

            count = prior;
        }

        return false;
    }

    private void PruneOwedStaleDrops(ConcurrentDictionary<string, (long Barrier, long Until)> owed, long now)
    {
        // Reset before the scan, so a note made during it lowers the gate and the result of the scan, which only lowers it, cannot hide that note.
        Interlocked.Exchange(ref _staleDropEarliestEnd, long.MaxValue);
        var earliest = long.MaxValue;
        foreach (var entry in owed)
        {
            if (now >= entry.Value.Until)
            {
                RemoveOwedStaleDrop(owed, entry);
            }
            else if (entry.Value.Until < earliest)
            {
                earliest = entry.Value.Until;
            }
        }

        LowerEarliestEnd(earliest);
    }

    private void RemoveOwedStaleDrop(ConcurrentDictionary<string, (long Barrier, long Until)> owed, KeyValuePair<string, (long Barrier, long Until)> note)
    {
        if (owed.TryRemove(note))
        {
            Interlocked.Decrement(ref _staleDropNotes);
        }
    }

    /// <summary>Removes the notes that ended when the tier is back, so they do not wait for the cap. A note that has not ended stays: the copy it refuses is still in Redis.</summary>
    private void PruneEndedStaleDropNotes()
    {
        if (Volatile.Read(ref _staleDropOwed) is { } owed)
        {
            PruneOwedStaleDrops(owed, _clock.GetUtcNow().UtcTicks);
        }
    }
}
