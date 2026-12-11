using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The drained side of a group's set caches: what it still holds, read from the masters, and its approved discard through SDELD.</summary>
/// <remarks>Within one identity the drained side only shrinks, so a residue is fresh for <see cref="ReuseFor"/> from the end of its count, then recounted on its own keys; only an empty recount scans the masters again. Counts run off the step, one at a time per group and side.</remarks>
/// <param name="control">The database under the connector prefix, where the set keys and control records are.</param>
/// <param name="sidesOnInstances">The two sides are two instances, so a cache whose key is the same on both still has an old side to drain.</param>
internal sealed class SetDrainGate(MasterScanner scanner, IDatabase control, MoveScripts scripts, MoveKeyNames names, IReadOnlyList<KeyMoveCache> caches, TimeProvider time, bool sidesOnInstances = false) : ISetDrain
{
    public static readonly TimeSpan ReuseFor = TimeSpan.FromSeconds(30);

    private const int Batch = 256;

    private readonly ConcurrentDictionary<(string Group, string Side), Held> _recent = new();
    private readonly ConcurrentDictionary<(string Group, string Side), SetFlight> _flights = new();

    /// <summary>The side a step out of <paramref name="state"/> leaves behind: the old side at X5, the new side at X6 and X10; null elsewhere.</summary>
    public static string? DrainedSide(StateRecord state) => (state.State, state.Direction) switch
    {
        (KeyMoveStates.Copied, MoverPasses.Forward) => DrainSides.Old,
        (KeyMoveStates.Copied, _) => DrainSides.New,
        (KeyMoveStates.Preparing or KeyMoveStates.Switching, MoverPasses.Forward) => DrainSides.New,
        _ => null,
    };

    public bool Holds(string group) => SetCaches(group).Length > 0;

    /// <summary>Waits for a fresh count, for an operator's command.</summary>
    public async Task<SetResidue> ResidueAsync(string group, string stateId, string side, CancellationToken cancellationToken)
    {
        if (await LatestResidueAsync(group, stateId, side, cancellationToken).ConfigureAwait(false) is { } residue)
        {
            return residue;
        }

        return _flights.TryGetValue((group, side), out var flight)
            ? await flight.Count.WaitAsync(cancellationToken).ConfigureAwait(false)
            : await LatestResidueAsync(group, stateId, side, cancellationToken).ConfigureAwait(false) ?? SetResidue.None;
    }

    public async Task<SetResidue?> LatestResidueAsync(string group, string stateId, string side, CancellationToken cancellationToken, bool hold = false)
    {
        var sets = SetCaches(group);
        if (sets.Length == 0)
        {
            return SetResidue.None;
        }

        var key = (group, side);
        if (_flights.TryGetValue(key, out var running) && running.StateId != stateId)
        {
            // A count for another identity is no evidence any more.
            running.Stop();
        }

        await TakeFinishedAsync(key, cancellationToken).ConfigureAwait(false);
        var held = _recent.TryGetValue(key, out var last) && last.StateId == stateId ? last : null;
        if (held is not null && (hold || time.GetElapsedTime(held.Done) < ReuseFor))
        {
            return held.Residue;
        }

        if (!_flights.ContainsKey(key))
        {
            _flights[key] = Start(stateId, side, sets, held?.Residue, cancellationToken);
            await TakeFinishedAsync(key, cancellationToken).ConfigureAwait(false);
        }

        return _recent.TryGetValue(key, out var counted) && counted.StateId == stateId && time.GetElapsedTime(counted.Done) < ReuseFor ? counted.Residue : null;
    }

    public ScanSpan? Span(string group, string stateId, string side)
    {
        if (_flights.TryGetValue((group, side), out var running))
        {
            return running.StateId == stateId ? running.Span : null;
        }

        return _recent.TryGetValue((group, side), out var held) && held.StateId == stateId ? new ScanSpan(held.Began, held.Done) : null;
    }

    /// <summary>The counts in flight for the group, finished or not, for tests.</summary>
    public Task Flights(string group) => Task.WhenAll(_flights.Where(f => f.Key.Group == group).Select(f => f.Value.Count));

    /// <summary>Whether a count of the group runs or finished unread, for tests.</summary>
    public bool Unread(string group) => _flights.Keys.Any(k => k.Group == group);

    /// <summary>Deletes each set of <paramref name="approved"/> through SDELD, which refuses a set whose member count changed.</summary>
    /// <returns>The sets deleted, and whether a set's count changed, which voids the approval.</returns>
    public async Task<(int Deleted, bool Void)> DiscardAsync(string group, StateRecord state, string side, SetResidue approved)
    {
        _recent.TryRemove((group, side), out _);
        if (_flights.TryRemove((group, side), out var running))
        {
            // A count begun before the discard would report the sets it deletes.
            running.Stop();
        }

        var deleted = 0;
        var isVoid = false;
        foreach (var chunk in approved.Sets.Chunk(Batch))
        {
            var codes = await Task.WhenAll(chunk.Select(s => scripts.SetDiscardAsync(s.Key, names.ControlFor(group, s.Key), state.Id, side, s.Members))).ConfigureAwait(false);
            deleted += codes.Count(c => c == 1);
            isVoid |= codes.Contains(MoveScripts.DrainCountChanged);
        }

        return (deleted, isVoid);
    }

    private static bool Owns(KeyMoveCache cache, string side, string key) => side == DrainSides.Old
        ? cache.ParseInPlace(key) is not null && cache.OwnsInPlace?.Invoke(key) != false
        : cache.ParseStandard(key) is not null && cache.OwnsStandard?.Invoke(key) != false;

    // A cache that already keys the new side has no old side: its live sets are never counted, so a discard can never reach them.
    private KeyMoveCache[] SetCaches(string group) => [.. caches.Where(c => c.Group == group && c.Kind == KeyMoveKind.Set && (sidesOnInstances || !c.KeysOnNewSide))];

    private async Task TakeFinishedAsync((string Group, string Side) key, CancellationToken cancellationToken)
    {
        if (!_flights.TryGetValue(key, out var flight) || !flight.Count.IsCompleted)
        {
            return;
        }

        _flights.TryRemove(new KeyValuePair<(string Group, string Side), SetFlight>(key, flight));
        try
        {
            _recent[key] = new Held(flight.StateId, await flight.Count.ConfigureAwait(false), flight.Began, flight.Ended.Value);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // A count that a stopped run, another identity or a discard canceled is no result.
        }
    }

    private SetFlight Start(string stateId, string side, KeyMoveCache[] sets, SetResidue? known, CancellationToken cancellationToken)
    {
        var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var ended = new StrongBox<long>();
        return new SetFlight(stateId, time.GetTimestamp(), CountResidueAsync(side, sets, known, ended, stop), ended, stop);
    }

    // The end is stamped before the count's task completes, so a finished count always has it.
    private async Task<SetResidue> CountResidueAsync(string side, KeyMoveCache[] sets, SetResidue? known, StrongBox<long> ended, CancellationTokenSource stop)
    {
        try
        {
            var residue = known is { IsEmpty: false } ? await RecountAsync(known).ConfigureAwait(false) : SetResidue.None;
            if (residue.IsEmpty)
            {
                var patterns = sets.Select(c => side == DrainSides.Old ? c.InPlacePattern : c.StandardPattern).Distinct(StringComparer.Ordinal).ToArray();
                residue = await scanner.RunAsync(patterns, keys => ReadAsync(keys, sets, side), stop.Token).ConfigureAwait(false);
            }

            stop.Token.ThrowIfCancellationRequested();
            return residue;
        }
        finally
        {
            ended.Value = time.GetTimestamp();
            stop.Dispose();
        }
    }

    private async Task<SetResidue> RecountAsync(SetResidue known)
    {
        var found = new List<(string Key, long Members)>();
        foreach (var chunk in known.Sets.Chunk(Batch))
        {
            await CountAsync([.. chunk.Select(s => s.Key)], found).ConfigureAwait(false);
        }

        return new SetResidue(found);
    }

    private async Task<SetResidue> ReadAsync(IAsyncEnumerable<string> keys, KeyMoveCache[] sets, string side)
    {
        var found = new List<(string Key, long Members)>();
        var batch = new List<string>(Batch);
        await foreach (var key in keys.ConfigureAwait(false))
        {
            if (sets.Any(c => Owns(c, side, key)))
            {
                batch.Add(key);
            }

            if (batch.Count == Batch)
            {
                await CountAsync(batch, found).ConfigureAwait(false);
                batch.Clear();
            }
        }

        await CountAsync(batch, found).ConfigureAwait(false);
        return new SetResidue(found);
    }

    // A key of another type under the pattern is not a set of the cache; a set that vanished between the reads holds nothing.
    private async Task CountAsync(List<string> keys, List<(string Key, long Members)> found)
    {
        if (keys.Count == 0)
        {
            return;
        }

        var types = await Task.WhenAll(keys.Select(k => control.KeyTypeAsync(k, CommandFlags.DemandMaster))).ConfigureAwait(false);
        var setKeys = keys.Where((_, n) => types[n] == RedisType.Set).ToArray();
        var counts = await Task.WhenAll(setKeys.Select(k => control.SetLengthAsync(k, CommandFlags.DemandMaster))).ConfigureAwait(false);
        found.AddRange(setKeys.Zip(counts).Where(s => s.Second > 0));
    }

    private sealed record Held(string StateId, SetResidue Residue, long Began, long Done);

    private sealed record SetFlight(string StateId, long Began, Task<SetResidue> Count, StrongBox<long> Ended, CancellationTokenSource Cancellation)
    {
        public ScanSpan Span => new(Began, Count.IsCompleted ? Ended.Value : null);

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
