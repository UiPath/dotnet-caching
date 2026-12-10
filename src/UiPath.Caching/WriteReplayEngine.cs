using Microsoft.Extensions.Logging;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching;

/// <summary>Keeps the writes a shared tier did not take and sends them again once it is back: the ticket, the note, the verdict, the restore marks and the drain, for any cache that holds a <see cref="IReplayTier"/>.</summary>
internal sealed partial class WriteReplayEngine
{
    private readonly IReplayTier _tier;
    private readonly IConnectionState _connection;
    private readonly Func<bool> _disconnected;
    private readonly Func<bool> _disposed;
    private readonly TimeProvider _clock;
    private readonly ILogger _logger;
    private readonly EventHandler _restored;
    private readonly IDisposable _viewHandle;
    private int _replaying;
    private int _replayAgain;
    private int _replayRead;
    private int _horizonWarned;
    private long _restoredAt;
    private long _restoreGeneration;
    private Task _drain = Task.CompletedTask;

    internal WriteReplayEngine(int limit, IReplayTier tier, IConnectionState connection, Func<bool> disconnected, TimeProvider clock, Func<bool> disposed, ILogger logger)
    {
        Store = new WriteReplay(limit);
        _tier = tier;
        _connection = connection;
        _disconnected = disconnected;
        _clock = clock;
        _disposed = disposed;
        _logger = logger;
        _restored = (_, _) => Restored();
        _connection.OnConnectionRestored += _restored;
        _viewHandle = tier.OnView(ViewTaken);
    }

    internal WriteReplay Store { get; }

    /// <summary>The pass that replays the queue, or a finished task when none runs; tests wait on it.</summary>
    internal Task Drain => Volatile.Read(ref _drain);

    /// <summary>The place of a write that is about to be made, taken at the call: a failed write is noted with it, though it fails later. None, and no cost, while the last view or the clock does not allow a replay.</summary>
    internal WriteReplay.Ticket TakeTicket()
    {
        if (_tier.ReplayView.Verdict != ReplayVerdict.Open)
        {
            return default;
        }

        return _tier.NoteStampNow() is > 0 and var stamp ? Store.Take(stamp, _clock.GetTimestamp()) : default;
    }

    // Nothing is kept unless the last view is open, whatever it was at the call: a write in flight across a drop view must not leave a note behind it. False with <paramref name="full"/> set when the limit was reached.
    internal bool Note(string name, WriteReplay.Ticket ticket, ushort random, WriteReplay.Replayer replayer, out bool full)
    {
        full = false;
        if (_tier.ReplayView.Verdict != ReplayVerdict.Open)
        {
            return false;
        }

        if (!Store.TryNote(name, ticket, random, replayer))
        {
            full = true;
            return false;
        }

        // A restore that came between the read of the connection and the note found nothing to replay.
        if (!_disconnected())
        {
            ReplayAgain();
        }

        return true;
    }

    /// <summary>Stops listening for restores and views.</summary>
    internal void Detach()
    {
        _connection.OnConnectionRestored -= _restored;
        _viewHandle.Dispose();
    }

    // The marks are set at every restore, with notes or not, so a note that comes just after one drains on a view and a sample taken since. The node list is read once for the drain: nothing else reads it after a restore.
    private void Restored()
    {
        Volatile.Write(ref _restoreGeneration, _tier.ReplayView.Generation);
        Volatile.Write(ref _restoredAt, _clock.GetTimestamp());
        Volatile.Write(ref _replayRead, 1);
        if (Store.Count > 0)
        {
            ReplayAgain();
        }
    }

    // Each view is the other trigger: it covers a list that was held, a script that failed and a tier that never went down. A view that drops the notes does so at once, whatever the connection reads, so a node that leaves no stamped tombstone cannot have its removal written over.
    private void ViewTaken()
    {
        if (Store.Count <= 0)
        {
            return;
        }

        if (_tier.ReplayView.Verdict == ReplayVerdict.Drop)
        {
            Store.DropAll();
        }
        else if (!_disconnected())
        {
            ReplayAgain();
        }
    }

    private void ReplayAgain()
    {
        Volatile.Write(ref _replayAgain, 1);
        StartDrain();
    }

    private void StartDrain()
    {
        if (Interlocked.CompareExchange(ref _replaying, 1, 0) == 0)
        {
            // No token: the drain stops at shutdown by its own check of Disposed, and a start the token cancelled would leave the replaying flag set, since only the drain's finally clears it.
            Volatile.Write(ref _drain, Task.Run(DrainAsync, CancellationToken.None));
        }
    }

    private async Task DrainAsync()
    {
        try
        {
            while (!_disposed() && Interlocked.Exchange(ref _replayAgain, 0) == 1)
            {
                if (_disconnected())
                {
                    return;
                }

                // Cleared after the read: a restore during it asks for no second read, and its own marks decide whether this view serves.
                if (Volatile.Read(ref _replayRead) == 1)
                {
                    await _tier.ReadViewAsync(CancellationToken.None).ConfigureAwait(false);
                    Volatile.Write(ref _replayRead, 0);
                }

                await PassAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            Volatile.Write(ref _replaying, 0);

            // A trigger that came after the last pass, before the flag was cleared, is run now.
            if (Volatile.Read(ref _replayAgain) == 1 && !_disposed())
            {
                StartDrain();
            }
        }
    }

    private async Task PassAsync()
    {
        var view = _tier.ReplayView;
        if (view.Verdict == ReplayVerdict.Drop)
        {
            Store.DropAll();
            return;
        }

        if (view.Generation <= Volatile.Read(ref _restoreGeneration) || view.Verdict != ReplayVerdict.Open || _tier.StampClock is not { Usable: true } stamps || !stamps.SampledSince(Volatile.Read(ref _restoredAt)))
        {
            return;
        }

        TimeSpan horizon;
        try
        {
            horizon = _tier.Horizon;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogHorizonUnread(ex);
            return;
        }

        if (horizon <= TimeSpan.Zero && Interlocked.Exchange(ref _horizonWarned, 1) == 0)
        {
            LogHorizonNone(horizon);
        }

        foreach (var (key, note) in Store.Snapshot())
        {
            if (_disposed() || _disconnected() || !await NoteAsync(stamps, horizon, key, note).ConfigureAwait(false))
            {
                return;
            }
        }
    }

    // False ends the pass: the tier is not open for a replay any more, or it did not take this one and the rest would wait as long.
    private async Task<bool> NoteAsync(WriteStampClock stamps, TimeSpan horizon, string key, WriteReplay.Note note)
    {
        // The verdict is read again before each send: a view that came during the pass may have dropped or held the replay.
        switch (_tier.ReplayView.Verdict)
        {
            case ReplayVerdict.Drop:
                Store.DropAll();
                return false;
            case not ReplayVerdict.Open:
                return false;
        }

        if (!Store.IsCurrent(key, note))
        {
            return true;
        }

        // The age is the monotonic time since the note, not the distance of its stamp from the clock, which a step moves.
        var age = _clock.GetElapsedTime(note.Born);
        if (age >= horizon)
        {
            Store.Expire(key, note);
            return true;
        }

        // The server's time at the note less its stamp: a clock that stepped between the note and a sample says so here. The offset is the newest one.
        if (stamps.OffsetMilliseconds is not { } offset || Math.Abs(offset - (note.Stamp - (stamps.Now() - (long)age.TotalMilliseconds))) > (long)WriteStampClock.Cut.TotalMilliseconds)
        {
            Store.Skew(key, note);
            return true;
        }

        if (await note.Replay(note, CancellationToken.None).ConfigureAwait(false) is ReplayAnswer.Failed or ReplayAnswer.Held)
        {
            return false;
        }

        Store.Complete(key, note);
        return true;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Every write kept for replay is dropped at its first pass: the longest a note may wait is {Horizon}. The RemoveTombstone grace must be longer than the connection's command timeout.")]
    private partial void LogHorizonNone(TimeSpan horizon);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The replay of writes made while the shared tier was down waits: the longest a note may wait could not be read.")]
    private partial void LogHorizonUnread(Exception exception);
}
