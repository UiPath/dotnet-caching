using System.Collections.Concurrent;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>What the leader reads from the inventory: the residue and the canary, with a successful drain requiring a finished mover pass.</summary>
/// <remarks>The inventory runs off the step, one at a time per group, and the step reads the last one finished; a new one starts <see cref="ReuseFor"/> after the end of the last, or once a pending confirmation can be taken. A failed inventory is no evidence.</remarks>
/// <param name="moverEvidence">When given, it replaces <paramref name="moverFinishedPass"/>: null for no finished pass, else the evidence the passes rest on (the identity and the unit topology), which the confirmation window is bound to.</param>
/// <param name="confirmAfter">How long after it first saw the mover's passes clean the leader waits before it takes the primary inventory that proves them (the replica lag bound); null takes it at once.</param>
/// <param name="moverFinishedPass">Whether the mover's own pass for the group finished after the acknowledgement of copying; null when there is no mover.</param>
internal sealed class InventoryMoverStatus(KeyInventory inventory, TimeProvider time, Func<string, string, CancellationToken, Task<bool>>? moverFinishedPass = null, TimeSpan? confirmAfter = null, Func<string, string, CancellationToken, Task<string?>>? moverEvidence = null) : IMoverStatus
{
    public static readonly TimeSpan ReuseFor = TimeSpan.FromSeconds(30);

    private readonly ConcurrentDictionary<string, InventoryScan> _recent = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ScanFlight> _flights = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string Group, string Direction, string StateId), (string Evidence, long At)> _cleanSince = new();

    public async Task<DrainReport?> DrainAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        var direction = state.Direction;

        // Before the copying acknowledgement a forward inventory has no canary count, so it cannot report. A reverse scan begun before its state's acknowledgement is no evidence once T3 is stamped.
        if (BeforeAcknowledgement(state))
        {
            return null;
        }

        // The cheap check first: the mover's own answer costs no scan.
        string? evidence = null;
        bool moverPassed;
        if (moverEvidence is not null)
        {
            evidence = await moverEvidence(group, direction, cancellationToken).ConfigureAwait(false);
            moverPassed = evidence is not null;
        }
        else
        {
            moverPassed = moverFinishedPass is not null && await moverFinishedPass(group, direction, cancellationToken).ConfigureAwait(false);
        }

        var confirmAt = ConfirmationTime(group, state, moverPassed, evidence);

        InventoryScan? scan;
        try
        {
            scan = await LatestAsync(group, state, confirmAt, drain: true, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }

        // A key two caches own is not attributable, so the inventory proves nothing about any of them.
        if (scan?.Result is not { Ambiguous: 0 } result)
        {
            return null;
        }

        // Forward drain evidence requires a canary count. Reverse drain evidence uses the inventory without a canary count.
        if (direction != "rev" && result.Canary is null)
        {
            return null;
        }

        // A key the registration maps to an invalid destination is no accepted skip class: the drain remains blocked while one exists.
        var confirmed = confirmAt is null || scan.Value.At >= confirmAt;
        return new DrainReport(moverPassed && confirmed && result.Movable == 0 && result.InvalidMapping == 0 && result.Blocking == 0, result.Residue, result.Canary ?? 0, result.ExpectedUnmapped);
    }

    public async Task<IReadOnlyDictionary<string, long>?> ResidueInventoryAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        try
        {
            return (await LatestAsync(group, state, null, drain: false, cancellationToken).ConfigureAwait(false))?.Result?.Residue;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    /// <summary>The inventory in flight for the group, finished or not, for tests.</summary>
    internal Task Flight(string group) => _flights.TryGetValue(group, out var flight) ? flight.Scan : Task.CompletedTask;

    /// <summary>Whether an inventory of the group runs or finished unread, for tests.</summary>
    internal bool Unread(string group) => _flights.ContainsKey(group);

    private static bool BeforeAcknowledgement(StateRecord state) => (state.State, state.Direction) switch
    {
        (KeyMoveStates.Copied, "rev") => state.AllAck != state.Id,
        (KeyMoveStates.Copying, "rev") => state.S3AckedAt is null,
        (_, "rev") => false,
        _ => state.S3AckedAt is null,
    };

    private static bool SameState((string Direction, string StateId, long? S3AckedAt) a, (string Direction, string StateId, long? S3AckedAt) b) =>
        a.Direction == b.Direction && a.StateId == b.StateId;

    private long? ConfirmationTime(string group, StateRecord state, bool moverPassed, string? evidence)
    {
        // Confirmation uses a primary inventory begun after the replica lag window.
        var key = (group, state.Direction, state.Id);
        long? confirmAt = null;
        if (!moverPassed)
        {
            _cleanSince.TryRemove(key, out _);
        }
        else if (confirmAfter is { } wait)
        {
            // The window belongs to the evidence it was opened for: another identity or topology (a primary added or removed, a run id changed) opens it again.
            var (_, sinceAt) = _cleanSince.AddOrUpdate(key, _ => (evidence ?? string.Empty, time.GetTimestamp()), (_, held) => held.Evidence == (evidence ?? string.Empty) ? held : (evidence ?? string.Empty, time.GetTimestamp()));
            confirmAt = sinceAt + (long)(wait.TotalSeconds * time.TimestampFrequency);
        }

        return confirmAt;
    }

    // The last finished inventory of this state, never waiting for one in flight; a new one starts when the held one is due.
    private async Task<InventoryScan?> LatestAsync(string group, StateRecord state, long? confirmAt, bool drain, CancellationToken cancellationToken)
    {
        var key = (state.Direction, state.Id, state.S3AckedAt);
        if (_flights.TryGetValue(group, out var running) && !SameState(running.Key, key))
        {
            // A scan for another state or direction is no evidence any more.
            running.Stop();
        }

        var taken = await TakeFinishedAsync(group, cancellationToken).ConfigureAwait(false);
        var held = await HeldAsync(group, key, drain, taken, cancellationToken).ConfigureAwait(false);
        if (!_flights.ContainsKey(group) && IsDue(held, confirmAt))
        {
            _flights[group] = Start(group, state, key, cancellationToken);
            taken = await TakeFinishedAsync(group, cancellationToken).ConfigureAwait(false);
            held = await HeldAsync(group, key, drain, taken, cancellationToken).ConfigureAwait(false);
        }

        return held;
    }

    // The drain needs the acknowledgement its canary counts from and unchanged version evidence, though a scan read as it finishes counts once, as one the step ran itself did.
    // The residue is a count per cache of the state.
    private async Task<InventoryScan?> HeldAsync(string group, (string, string, long?) key, bool drain, bool justFinished, CancellationToken cancellationToken)
    {
        if (!_recent.TryGetValue(group, out var held) || !(drain ? held.Key == key : SameState(held.Key, key)))
        {
            return null;
        }

        return !drain || justFinished || await inventory.CanReuseAsync(group, held.Result, cancellationToken).ConfigureAwait(false) ? held : null;
    }

    private async Task<bool> TakeFinishedAsync(string group, CancellationToken cancellationToken)
    {
        if (!_flights.TryGetValue(group, out var flight) || !flight.Scan.IsCompleted)
        {
            return false;
        }

        _flights.TryRemove(new KeyValuePair<string, ScanFlight>(group, flight));
        try
        {
            _recent[group] = await flight.Scan.ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            _recent.TryRemove(group, out _);
            throw;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // A flight a stopped run or a changed key canceled is no result.
            _recent.TryRemove(group, out _);
            return false;
        }
    }

    // While a confirmation is pending, the held inventory stays until a scan begun now can confirm; otherwise it lasts ReuseFor from its end.
    private bool IsDue(InventoryScan? held, long? confirmAt) => held is not { } scan
        || (confirmAt is { } at && scan.At < at ? time.GetTimestamp() >= at : time.GetElapsedTime(scan.Done) >= ReuseFor);

    private ScanFlight Start(string group, StateRecord state, (string, string, long?) key, CancellationToken cancellationToken)
    {
        var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var scan = ScanAsync(group, state, key, stop.Token);
        _ = scan.ContinueWith(_ => stop.Dispose(), CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
        return new ScanFlight(key, scan, stop);
    }

    private async Task<InventoryScan> ScanAsync(string group, StateRecord state, (string, string, long?) key, CancellationToken cancellationToken)
    {
        var at = time.GetTimestamp();
        var result = await inventory.RunAsync(group, state, cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        return new InventoryScan(key, at, time.GetTimestamp(), result);
    }

    private readonly record struct InventoryScan((string Direction, string StateId, long? S3AckedAt) Key, long At, long Done, InventoryResult? Result);

    private sealed record ScanFlight((string Direction, string StateId, long? S3AckedAt) Key, Task<InventoryScan> Scan, CancellationTokenSource Cancellation)
    {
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
}
