using System.Collections.Concurrent;
using System.Runtime.CompilerServices;

namespace UiPath.Caching.KeyMove;

/// <summary>The standard inventory of the start gate and X3, run off the step one at a time per group; the step reads the last one finished and never waits for a scan.</summary>
/// <remarks>A result counts only for the state it began under and only when no purge of the group came after its start. Each group's loop calls it alone.</remarks>
internal sealed class StandardInventoryFlights(IGroupDataOps data, TimeProvider time)
{
    private readonly ConcurrentDictionary<string, Entry> _groups = new(StringComparer.Ordinal);

    /// <summary>The last finished inventory that counts for <paramref name="stateId"/>, or null while none does.</summary>
    /// <param name="hold">Keeps the last count usable past its reuse window and starts none, while the start round carries it on.</param>
    public async Task<StandardCount?> ReadAsync(string group, string stateId, CancellationToken cancellationToken, bool hold = false)
    {
        var entry = _groups.GetOrAdd(group, _ => new Entry());
        if (entry.Flight is { } running && running.StateId != stateId)
        {
            running.Stop();
        }

        await TakeFinishedAsync(entry, cancellationToken).ConfigureAwait(false);
        if (entry.Flight is null && !(hold && Counted(entry, stateId) is { Count.Stopped: false }) && IsDue(entry, stateId))
        {
            entry.Flight = Start(group, stateId, entry, cancellationToken);
            await TakeFinishedAsync(entry, cancellationToken).ConfigureAwait(false);
        }

        // A count older than the reuse window is no evidence, even while its replacement runs.
        return Counted(entry, stateId) is { } held && (time.GetElapsedTime(held.Done) < InventoryMoverStatus.ReuseFor || (hold && !held.Count.Stopped)) ? held.Count : null;
    }

    /// <summary>The span of the count running for <paramref name="stateId"/>, else of the last one that counts for it.</summary>
    public ScanSpan? Span(string group, string stateId)
    {
        if (!_groups.TryGetValue(group, out var entry))
        {
            return null;
        }

        if (entry.Flight is { } running)
        {
            return running.StateId == stateId && running.Purges == entry.Purges ? running.Span : null;
        }

        return Counted(entry, stateId) is { } held ? new ScanSpan(held.Began, held.Done) : null;
    }

    /// <summary>Voids every result begun before now, after a purge of the group under <paramref name="stateId"/>.</summary>
    public void Purged(string group, string stateId)
    {
        var entry = _groups.GetOrAdd(group, _ => new Entry());
        entry.Purges++;
        entry.PurgedIn = stateId;
        entry.Held = null;
        entry.Flight?.Stop();
    }

    /// <summary>The inventory in flight for the group, finished or not, for tests.</summary>
    internal Task InFlight(string group) => _groups.TryGetValue(group, out var entry) && entry.Flight is { } flight ? flight.Read : Task.CompletedTask;

    /// <summary>Whether an inventory of the group runs or finished unread, for tests.</summary>
    internal bool Unread(string group) => _groups.TryGetValue(group, out var entry) && entry.Flight is not null;

    private static Held? Counted(Entry entry, string stateId) => entry.Held is { } held && held.StateId == stateId && held.Purges == entry.Purges ? held : null;

    private static async Task TakeFinishedAsync(Entry entry, CancellationToken cancellationToken)
    {
        if (entry.Flight is not { Read.IsCompleted: true } flight)
        {
            return;
        }

        entry.Flight = null;
        entry.Held = null;
        if (flight.Read.IsCanceled && !cancellationToken.IsCancellationRequested)
        {
            // A flight that a stopped run, a state change or a purge canceled is no result.
            return;
        }

        var (owned, blocked, stopped) = await flight.Read.ConfigureAwait(false);
        entry.Held = new Held(flight.StateId, flight.Purges, new StandardCount(owned, blocked, stopped, flight.AfterPurge), flight.Began, flight.Ended.Value);
    }

    private Flight Start(string group, string stateId, Entry entry, CancellationToken cancellationToken)
    {
        var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var ended = new StrongBox<long>();
        return new Flight(stateId, entry.Purges, entry.PurgedIn == stateId, time.GetTimestamp(), InspectAsync(group, ended, stop), ended, stop);
    }

    // The end is stamped before the count's task completes, so a finished count always has it.
    private async Task<(long Owned, bool Blocked, bool Stopped)> InspectAsync(string group, StrongBox<long> ended, CancellationTokenSource stop)
    {
        try
        {
            return await data.InspectStandardAsync(group, stop.Token).ConfigureAwait(false);
        }
        finally
        {
            ended.Value = time.GetTimestamp();
            stop.Dispose();
        }
    }

    // A walk that stopped is read again at once; any other result lasts the reuse window from its end.
    private bool IsDue(Entry entry, string stateId) =>
        Counted(entry, stateId) is not { } held || held.Count.Stopped || time.GetElapsedTime(held.Done) >= InventoryMoverStatus.ReuseFor;

    private sealed class Entry
    {
        public Flight? Flight { get; set; }

        public Held? Held { get; set; }

        public long Purges { get; set; }

        public string? PurgedIn { get; set; }
    }

    private sealed record Flight(string StateId, long Purges, bool AfterPurge, long Began, Task<(long Owned, bool Blocked, bool Stopped)> Read, StrongBox<long> Ended, CancellationTokenSource Cancellation)
    {
        public ScanSpan Span => new(Began, Read.IsCompleted ? Ended.Value : null);

        // A count for another state, or begun before a purge, is no evidence any more.
        public void Stop()
        {
            try
            {
                Cancellation.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // It finished meanwhile.
            }
        }
    }

    private sealed record Held(string StateId, long Purges, StandardCount Count, long Began, long Done);
}
