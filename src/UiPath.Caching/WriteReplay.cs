using System.Collections.Concurrent;

namespace UiPath.Caching;

/// <summary>The latest explicit write or removal of each key that did not reach the shared tier, up to a limit, with the stamp it was made at.</summary>
internal sealed class WriteReplay(int limit)
{
    private readonly ConcurrentDictionary<string, Note> _notes = new(StringComparer.Ordinal);
    private long _sequence;
    private int _count;
    private long _refused;
    private long _expired;
    private long _skewed;
    private long _unsure;

    /// <summary>Sends the note's write again.</summary>
    internal delegate ValueTask<ReplayAnswer> Replayer(Note note, CancellationToken token);

    internal int Count => Volatile.Read(ref _count);

    /// <summary>How many writes of new keys were left out because the limit was reached.</summary>
    internal long Refused => Volatile.Read(ref _refused);

    /// <summary>How many notes were dropped because they waited longer than the horizon.</summary>
    internal long Expired => Volatile.Read(ref _expired);

    /// <summary>How many notes were dropped because the clock stepped between the note and the drain.</summary>
    internal long Skewed => Volatile.Read(ref _skewed);

    /// <summary>How many notes were dropped because a node that leaves no stamped tombstone joined.</summary>
    internal long Unsure => Volatile.Read(ref _unsure);

    internal Ticket Take(long stamp, long born) => new(stamp, Interlocked.Increment(ref _sequence), born);

    /// <summary>Keeps the write as the key's latest unless a later call already left a note; false when the key is new and the limit is reached.</summary>
    internal bool TryNote(string key, Ticket ticket, ushort random, Replayer replay)
    {
        var note = new Note(ticket.Sequence, ticket.Stamp, ticket.Born, random, replay);
        while (true)
        {
            if (_notes.TryGetValue(key, out var held))
            {
                if (held.Sequence > note.Sequence)
                {
                    return true;
                }

                if (_notes.TryUpdate(key, note, held))
                {
                    return true;
                }

                continue;
            }

            if (Interlocked.Increment(ref _count) > limit)
            {
                Interlocked.Decrement(ref _count);
                Interlocked.Increment(ref _refused);
                return false;
            }

            if (_notes.TryAdd(key, note))
            {
                return true;
            }

            // Another write noted the key first: its slot is the one that counts.
            Interlocked.Decrement(ref _count);
        }
    }

    /// <summary>Drops the key's note, as a later write or removal of the key goes through the cache.</summary>
    internal void Forget(string key)
    {
        if (Volatile.Read(ref _count) > 0 && _notes.TryRemove(key, out _))
        {
            Interlocked.Decrement(ref _count);
        }
    }

    internal bool IsCurrent(string key, Note note) => _notes.TryGetValue(key, out var held) && held.Sequence == note.Sequence;

    internal void Complete(string key, Note note)
    {
        if (_notes.TryRemove(new KeyValuePair<string, Note>(key, note)))
        {
            Interlocked.Decrement(ref _count);
        }
    }

    internal void Expire(string key, Note note)
    {
        Complete(key, note);
        Interlocked.Increment(ref _expired);
    }

    internal void Skew(string key, Note note)
    {
        Complete(key, note);
        Interlocked.Increment(ref _skewed);
    }

    /// <summary>Drops every note: a node joined that does not leave a stamped tombstone, so a replay could write over its removal.</summary>
    internal void DropAll()
    {
        foreach (var (key, note) in _notes.ToArray())
        {
            if (_notes.TryRemove(new KeyValuePair<string, Note>(key, note)))
            {
                Interlocked.Decrement(ref _count);
                Interlocked.Increment(ref _unsure);
            }
        }
    }

    /// <summary>The notes in the order their writes were made.</summary>
    internal KeyValuePair<string, Note>[] Snapshot()
    {
        var all = _notes.ToArray();
        Array.Sort(all, static (a, b) => a.Value.Sequence.CompareTo(b.Value.Sequence));
        return all;
    }

    /// <param name="Born">The monotonic timestamp of the note, which its age is read from.</param>
    /// <param name="Random">The random bits of the tombstone a removal note writes, so a second try writes the same bytes.</param>
    internal readonly record struct Note(long Sequence, long Stamp, long Born, ushort Random, Replayer Replay);

    /// <summary>A write's place in the order of the calls, taken when it is made: its stamp, a sequence number and the monotonic timestamp its age is read from. A zero stamp is no ticket.</summary>
    internal readonly record struct Ticket(long Stamp, long Sequence, long Born);
}
