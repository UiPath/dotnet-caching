using System.Collections.Concurrent;
using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

// The pause runs every leader pass with the state read in that pass. A new lease gets a fresh pause and fresh probes, seeded with the
// generations the last pause stored in the state, or else with the admission generations, so a failover that caused the leader change still raises a hold.
/// <summary>The leader's durability probe, automatic hold, lost replica mode restore and watch for lost replicas of each instance move group, once per pass.</summary>
internal sealed class InstanceMovePass(InstanceMovePassParts parts) : IAsyncDisposable
{
    private const char Separator = '|';
    private static readonly RecordSide[] Sides = [RecordSide.Src, RecordSide.Dst];
    private readonly ConcurrentDictionary<string, Leadership> _groups = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ProbePair> _starts = new(StringComparer.Ordinal);

    // Set under the lock of _starts once nothing would close a pair opened here.
    private bool _retired;

    /// <summary>The groups whose pause and probes this pass keeps.</summary>
    internal int Kept => _groups.Count;

    /// <summary>Probes, evaluates and applies the group's hold; a group that is not moving and holds no own hold is forgotten.</summary>
    public async Task<InstancePassOutcome> RunAsync(string group, StateRecord state, LeaseFence fence, CancellationToken cancellationToken)
    {
        if (!InstanceWritePrograms.Moving(state) && !InstanceMovePause.IsOwn(state.HoldAuto))
        {
            return await RunAtEndAsync(group, state, cancellationToken).ConfigureAwait(false);
        }

        if (await LeadershipAsync(group, state, fence, cancellationToken).ConfigureAwait(false) is not { } lead)
        {
            return InstancePassOutcome.Unseeded;
        }

        lead.Moving = InstanceWritePrograms.Moving(state);

        // A group with no durable cache leads with no probes, so the pair its start opened would stay for the whole move.
        if (lead.Probes is null)
        {
            await CloseUnaskedStartAsync(group).ConfigureAwait(false);
        }

        var (srcReading, dstReading) = await ProbeAsync(lead, state, cancellationToken).ConfigureAwait(false);
        var lowered = false;
        if (lead.Moving)
        {
            await RestoreModesAsync(lead, group, state.Claim, srcReading, dstReading, cancellationToken).ConfigureAwait(false);
            lowered = await WatchReplicasAsync(group, state, srcReading, dstReading, cancellationToken).ConfigureAwait(false);
        }

        var src = await GenerationAsync(RecordSide.Src, cancellationToken).ConfigureAwait(false);
        var dst = await GenerationAsync(RecordSide.Dst, cancellationToken).ConfigureAwait(false);
        var input = new InstancePauseInput(state, src, dst, lead.Rolled(parts.Rolls, group), parts.RepairPending(group), srcReading, dstReading);
        var decision = lead.Pause.Evaluate(input);
        foreach (var alert in decision.Alerts)
        {
            parts.Alert?.Invoke(new KeyMoveAlert(group, alert.Code, alert.Detail));
        }

        var key = parts.Placement.State(group).Key;
        var outcome = lowered ? InstancePassOutcome.Written : InstancePassOutcome.Unchanged;
        if (decision.Set is not null || decision.Clear)
        {
            if (!await InstanceMovePause.ApplyAsync(decision, parts.Scripts, key, fence).ConfigureAwait(false))
            {
                return InstancePassOutcome.Refused;
            }

            outcome = InstancePassOutcome.Written;
        }

        var hold = decision.Set ?? (decision.Clear ? string.Empty : state.HoldAuto);
        return await StoreAsync(lead.Pause, state, key, hold, fence).ConfigureAwait(false) ? outcome : InstancePassOutcome.Refused;
    }

    /// <summary>Drops the group's pause and closes its probes once this node no longer leads it.</summary>
    public async ValueTask ForgetAsync(string group)
    {
        await DropLeadershipAsync(group).ConfigureAwait(false);
        if (_starts.TryRemove(group, out var start))
        {
            await start.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>The replica wait proof of the group's side: the last pass's while the group moves, else from a reading for its start.</summary>
    public async Task<InstanceWaitProof?> ReadWaitProofAsync(string group, RecordSide side, CancellationToken cancellationToken)
    {
        if (_groups.TryGetValue(group, out var lead) && lead.Moving)
        {
            return lead.Probes is { } probes ? await probes.On(side).ReadWaitProofAsync(cancellationToken).ConfigureAwait(false) : null;
        }

        return (await ReadStartAsync(group, side, null, cancellationToken).ConfigureAwait(false))?.Proof;
    }

    /// <summary>A probe reading of the side, of <paramref name="generation"/> when given: a recent one for the group's start, and a new one once the group moves; null when this node does not hold the lease.</summary>
    public Task<InstanceDurabilityReading?> ReadStartAsync(string group, RecordSide side, ServerGeneration? generation, CancellationToken cancellationToken) =>
        ReadAsync(group, side, generation, _groups.TryGetValue(group, out var lead) && lead.Moving ? TimeSpan.Zero : parts.StartReadingLife, cancellationToken);

    /// <summary>Moves the pause and probes of every group from the pass this one replaces on a new connection.</summary>
    public void TakeOver(InstanceMovePass previous)
    {
        ArgumentNullException.ThrowIfNull(previous);
        lock (previous._starts)
        {
            previous._retired = true;
            foreach (var group in previous._starts.Keys)
            {
                if (previous._starts.TryRemove(group, out var start))
                {
                    _starts[group] = start;
                }
            }
        }

        lock (_starts)
        {
            _retired = false;
        }

        foreach (var group in previous._groups.Keys)
        {
            if (previous._groups.TryRemove(group, out var lead))
            {
                _groups[group] = lead;
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        lock (_starts)
        {
            _retired = true;
        }

        foreach (var group in _groups.Keys.Union(_starts.Keys, StringComparer.Ordinal))
        {
            await ForgetAsync(group).ConfigureAwait(false);
        }
    }

    private static bool IsUnreadable(Exception ex) =>
        ex is RedisException or RedisCommandException or InvalidOperationException or TimeoutException or IOException;

    private static string Field(RecordSide side) => side == RecordSide.Src ? StateFields.PauseSrcGeneration : StateFields.PauseDstGeneration;

    // A generation stored in another move says nothing about this one.
    private static ServerGeneration? Stored(StateRecord state, RecordSide side)
    {
        var fields = state.Field(Field(side)).Split(Separator);
        return state.MoveId is { } move && fields.Length == 3 && fields[0] == move.ToString(CultureInfo.InvariantCulture) && fields[1].Length > 0 && fields[2].Length > 0
            ? new ServerGeneration(fields[1], fields[2])
            : null;
    }

    // A reading younger than the given life is taken again, unless the clock went back since.
    private async Task<InstanceDurabilityReading?> ReadAsync(string group, RecordSide side, ServerGeneration? generation, TimeSpan life, CancellationToken cancellationToken)
    {
        if (!parts.HoldsLease(group))
        {
            return null;
        }

        if (StartProbes(group) is not { } probes)
        {
            return new InstanceDurabilityReading(side, parts.Time.GetUtcNow(), false, false, InstanceDurabilityProbe.Closed, null);
        }

        var now = parts.Time.GetUtcNow();
        probes.AskedAt = now;
        if (probes.Last(side) is { } last && now - last.At is var age && age >= TimeSpan.Zero && age < life && (generation is null || last.Generation == generation))
        {
            return last;
        }

        var reading = await ProbeAndHandOverAsync(probes.On(side), cancellationToken).ConfigureAwait(false);
        if (reading.Reason != InstanceDurabilityProbe.Closed)
        {
            probes.Keep(side, reading);
        }

        return reading;
    }

    // A moving group of a durable cache is probed on every pass, any other one only when it is asked for.
    private async Task<(InstanceDurabilityReading? Src, InstanceDurabilityReading? Dst)> ProbeAsync(Leadership lead, StateRecord state, CancellationToken cancellationToken)
    {
        if (lead.Probes is not { } probes || !InstanceWritePrograms.Moving(state))
        {
            return (null, null);
        }

        var src = ProbeAndHandOverAsync(probes.On(RecordSide.Src), cancellationToken);
        var dst = ProbeAndHandOverAsync(probes.On(RecordSide.Dst), cancellationToken);
        await Task.WhenAll(src, dst).ConfigureAwait(false);
        return (await src.ConfigureAwait(false), await dst.ConfigureAwait(false));
    }

    // Each reading is handed over when its own probe ends: one that waited for the other side could reopen a side the writer stopped meanwhile.
    private async Task<InstanceDurabilityReading> ProbeAndHandOverAsync(InstanceDurabilityProbe probe, CancellationToken cancellationToken)
    {
        var reading = await probe.ProbeAsync(cancellationToken).ConfigureAwait(false);
        if (reading.WaitConfirmed)
        {
            // Whoever asked for it: a replica of every primary of the side answered.
            parts.Absence?.Invoke(reading.Side).Answered();
        }

        parts.ReadingTaken?.Invoke(reading);
        return reading;
    }

    // A failover of the destination can lose a mode, and each node then follows its own probe. Its new primary may have no replica yet,
    // so only a confirmed one is stored here; a side on which no replica answers for long is lowered by the watch below.
    private async Task RestoreModesAsync(
        Leadership lead, string group, string token, InstanceDurabilityReading? srcReading, InstanceDurabilityReading? dstReading, CancellationToken cancellationToken)
    {
        if (parts.Modes is not { } modes)
        {
            return;
        }

        var claim = new ReplicaModeClaim(group, ClaimGrammar.Open, token);

        // Both sides are asked before either is stored, so the probe of one does not wait for the other.
        var src = ReadingForLostModeAsync(modes, lead, group, RecordSide.Src, srcReading, cancellationToken);
        var dst = ReadingForLostModeAsync(modes, lead, group, RecordSide.Dst, dstReading, cancellationToken);
        await RestoreModeAsync(modes, lead, claim, RecordSide.Src, src, cancellationToken).ConfigureAwait(false);
        await RestoreModeAsync(modes, lead, claim, RecordSide.Dst, dst, cancellationToken).ConfigureAwait(false);
    }

    // Null while the side has its mode: a reading is asked for only while the mode is missing.
    private async Task<InstanceDurabilityReading?> ReadingForLostModeAsync(
        IReplicaModes modes, Leadership lead, string group, RecordSide side, InstanceDurabilityReading? passReading, CancellationToken cancellationToken)
    {
        if (await modes.ReadAsync(side, cancellationToken).ConfigureAwait(false) is not null)
        {
            lead.ModeFound(side);
            return null;
        }

        if (passReading is not null)
        {
            return passReading;
        }

        // A kept reading of a server that was replaced says nothing about this one; without a generation the next pass tries again.
        return await GenerationAsync(side, cancellationToken).ConfigureAwait(false) is { } generation
            ? await ReadAsync(group, side, generation, parts.StartReadingLife, cancellationToken).ConfigureAwait(false)
            : null;
    }

    private async Task RestoreModeAsync(
        IReplicaModes modes, Leadership lead, ReplicaModeClaim claim, RecordSide side, Task<InstanceDurabilityReading?> lost, CancellationToken cancellationToken)
    {
        var group = claim.Group;
        try
        {
            if (await lost.ConfigureAwait(false) is not { } reading)
            {
                return;
            }

            if (reading.WaitConfirmed)
            {
                if (parts.HoldsLease(group))
                {
                    await modes.SwapAsync(side, ReplicaMode.Confirmed, null, claim, cancellationToken).ConfigureAwait(false);
                }
            }
            else if (InstanceDurabilityProbe.SaysWaitFails(reading.Reason) && lead.FirstUnconfirmed(side))
            {
                AlertLostMode(group, side, "the stored replica mode is lost and no replica confirmed a write");
            }
        }
        catch (Exception ex) when (IsUnreadable(ex))
        {
            // The next pass tries again; an identity that cannot reach the key fails every time.
            if (lead.FirstUnrestored(side))
            {
                AlertLostMode(group, side, $"the stored replica mode could not be checked or restored: {ex.GetType().Name}");
            }
        }
    }

    // The move is still open while its exit is pending and while the sweep of its end runs, and both wait for a replica as well.
    private async Task<InstancePassOutcome> RunAtEndAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        await DropLeadershipAsync(group).ConfigureAwait(false);
        await CloseUnaskedStartAsync(group).ConfigureAwait(false);
        var open = state is { State: KeyMoveStates.Done, MoveFinished: false } or { State: KeyMoveStates.Off, Durable: false };
        return open && await WatchReplicasAsync(group, state, null, null, cancellationToken).ConfigureAwait(false)
            ? InstancePassOutcome.Written
            : InstancePassOutcome.Unchanged;
    }

    // Whether a side was lowered, which also writes the state.
    private async Task<bool> WatchReplicasAsync(
        string group, StateRecord state, InstanceDurabilityReading? srcReading, InstanceDurabilityReading? dstReading, CancellationToken cancellationToken)
    {
        if (parts.Absence is not { } absence)
        {
            return false;
        }

        var lowered = await Task.WhenAll(
            WatchSideAsync(absence(RecordSide.Src), group, RecordSide.Src, state, srcReading, cancellationToken),
            WatchSideAsync(absence(RecordSide.Dst), group, RecordSide.Dst, state, dstReading, cancellationToken)).ConfigureAwait(false);
        return lowered.Contains(true);
    }

    // A side that answers is asked again after a while, and on every pass once it did not or while writes may be closed. A reading that says nothing about WAIT changes nothing.
    private async Task<bool> WatchSideAsync(
        ReplicaAbsence absence, string group, RecordSide side, StateRecord state, InstanceDurabilityReading? passReading, CancellationToken cancellationToken)
    {
        try
        {
            if (!await parts.Waits(side, cancellationToken).ConfigureAwait(false))
            {
                absence.Answered();
                return false;
            }

            var hurry = absence.Counting || !state.Durable || state.State == KeyMoveStates.Switching || state is { State: KeyMoveStates.Preparing, Direction: MoverPasses.Reverse };
            var began = absence.Begin();
            var reading = passReading;
            if (reading is null && await GenerationAsync(side, cancellationToken).ConfigureAwait(false) is { } generation)
            {
                reading = await ReadAsync(group, side, generation, hurry ? TimeSpan.Zero : parts.StartReadingLife, cancellationToken).ConfigureAwait(false);
            }

            return reading is { WaitConfirmed: false } && InstanceDurabilityProbe.SaysWaitFails(reading.Reason) && await absence.UnansweredAsync(began, null, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsUnreadable(ex))
        {
            return false;
        }
    }

    private void AlertLostMode(string group, RecordSide side, string detail) =>
        parts.Alert?.Invoke(new KeyMoveAlert(group, InstanceWitness.ReplicaUnconfirmed, $"{SideCapabilities.Label(side)}: {detail}"));

    // While a failure the state does not show is open, the generation stays unstored, so a new leader still counts that failover.
    private async Task<bool> StoreAsync(InstanceMovePause pause, StateRecord state, RedisKey key, string hold, LeaseFence fence)
    {
        if (state.MoveId is not { } move || (!pause.Settled && !InstanceMovePause.IsOwn(hold)))
        {
            return true;
        }

        foreach (var side in Sides)
        {
            if (pause.Known(side) is not { } known)
            {
                continue;
            }

            var text = string.Join(Separator, move.ToString(CultureInfo.InvariantCulture), known.RunId, known.ReplicationId);
            if (state.Field(Field(side)) != text && await parts.Scripts.HoldSetAsync(key, Field(side), text, fence).ConfigureAwait(false) != MoveScripts.Written)
            {
                return false;
            }
        }

        return true;
    }

    private async Task<Leadership?> LeadershipAsync(string group, StateRecord state, LeaseFence fence, CancellationToken cancellationToken)
    {
        if (_groups.TryGetValue(group, out var held) && held.Fence == fence)
        {
            return held;
        }

        await DropLeadershipAsync(group).ConfigureAwait(false);
        var (srcRead, src) = await SeedAsync(state, RecordSide.Src, cancellationToken).ConfigureAwait(false);
        var (dstRead, dst) = await SeedAsync(state, RecordSide.Dst, cancellationToken).ConfigureAwait(false);
        if (!srcRead || !dstRead)
        {
            return null;
        }

        var pause = new InstanceMovePause(() => parts.Settings(group), parts.Time);
        pause.Seed(src, dst);
        ProbePair? probes = null;
        if (parts.Durable(group))
        {
            probes = _starts.TryRemove(group, out var start) ? start : Probe(group);
        }

        var lead = new Leadership(fence, pause, [parts.Rolls.Count(group, RecordSide.Src), parts.Rolls.Count(group, RecordSide.Dst)], probes);
        _groups[group] = lead;
        return lead;
    }

    private ProbePair Probe(string group)
    {
        InstanceDurabilityProbe On(RecordSide side) =>
            new(side, group, parts.Placement.Names(side), parts.Topology(side), parts.Generations, () => parts.HoldsLease(group), parts.ProbeOptions, parts.Time, parts.Placement.Marks?.Key);
        return new ProbePair(On(RecordSide.Src), On(RecordSide.Dst));
    }

    // A group has one pair: the one its leadership holds, or else the one kept while its start or a later step asks.
    private ProbePair? StartProbes(string group)
    {
        if (_groups.TryGetValue(group, out var lead) && lead.Probes is { } held)
        {
            return held;
        }

        lock (_starts)
        {
            return _retired ? null : _starts.GetOrAdd(group, Probe);
        }
    }

    private async ValueTask DropLeadershipAsync(string group)
    {
        if (_groups.TryRemove(group, out var lead))
        {
            await lead.DisposeAsync().ConfigureAwait(false);
        }
    }

    // A step that is being asked for keeps its connections across the passes that do not take it yet.
    private async ValueTask CloseUnaskedStartAsync(string group)
    {
        if (_starts.TryGetValue(group, out var start) && parts.Time.GetUtcNow() - start.AskedAt > parts.StartReadingLife * 2 &&
            _starts.TryRemove(new KeyValuePair<string, ProbePair>(group, start)))
        {
            await start.DisposeAsync().ConfigureAwait(false);
        }
    }

    // An unreadable generation leaves the pass not quiet, which the pause reads as a side that may be failing.
    private async Task<ServerGeneration?> GenerationAsync(RecordSide side, CancellationToken cancellationToken)
    {
        try
        {
            return await parts.Generations.ReadAsync(side, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsUnreadable(ex))
        {
            return null;
        }
    }

    private async Task<(bool Read, ServerGeneration? Generation)> SeedAsync(StateRecord state, RecordSide side, CancellationToken cancellationToken) =>
        Stored(state, side) is { } stored ? (true, stored) : await BaselineAsync(side, cancellationToken).ConfigureAwait(false);

    // An absent or malformed baseline seeds nothing; one that could not be read is not known yet.
    private async Task<(bool Read, ServerGeneration? Generation)> BaselineAsync(RecordSide side, CancellationToken cancellationToken)
    {
        try
        {
            var app = parts.Placement.App;
            var baseline = side == RecordSide.Src
                ? await parts.Baselines.ReadSrcAsync(app, cancellationToken).ConfigureAwait(false)
                : await parts.Baselines.ReadDstAsync(app, cancellationToken).ConfigureAwait(false);
            return (true, baseline?.Generation);
        }
        catch (FormatException)
        {
            return (true, null);
        }
        catch (Exception ex) when (IsUnreadable(ex))
        {
            return (false, null);
        }
    }

    private sealed class ProbePair(InstanceDurabilityProbe src, InstanceDurabilityProbe dst) : IAsyncDisposable
    {
        private readonly InstanceDurabilityReading?[] _last = new InstanceDurabilityReading?[2];

        public DateTimeOffset AskedAt { get; set; }

        public InstanceDurabilityProbe On(RecordSide side) => side == RecordSide.Src ? src : dst;

        public InstanceDurabilityReading? Last(RecordSide side) => Volatile.Read(ref _last[(int)side]);

        public void Keep(RecordSide side, InstanceDurabilityReading reading) => Volatile.Write(ref _last[(int)side], reading);

        public async ValueTask DisposeAsync()
        {
            await src.DisposeAsync().ConfigureAwait(false);
            await dst.DisposeAsync().ConfigureAwait(false);
        }
    }

    private sealed class Leadership(LeaseFence fence, InstanceMovePause pause, long[] rolls, ProbePair? probes) : IAsyncDisposable
    {
        private readonly bool[] _unconfirmed = new bool[2];
        private readonly bool[] _unrestored = new bool[2];

        public LeaseFence Fence { get; } = fence;

        public InstanceMovePause Pause { get; } = pause;

        public ProbePair? Probes { get; } = probes;

        public bool Moving { get; set; }

        // The sides with keys reported rolled since the last pass; the pause counts each side's episode once.
        public List<RecordSide> Rolled(InstanceRollWatch watch, string group)
        {
            var rolled = new List<RecordSide>(2);
            foreach (var side in (ReadOnlySpan<RecordSide>)[RecordSide.Src, RecordSide.Dst])
            {
                var count = watch.Count(group, side);
                if (count > rolls[(int)side])
                {
                    rolls[(int)side] = count;
                    rolled.Add(side);
                }
            }

            return rolled;
        }

        public bool FirstUnconfirmed(RecordSide side) => First(_unconfirmed, side);

        public bool FirstUnrestored(RecordSide side) => First(_unrestored, side);

        // A mode that is lost again is reported again.
        public void ModeFound(RecordSide side) => _unconfirmed[(int)side] = _unrestored[(int)side] = false;

        public ValueTask DisposeAsync() => Probes?.DisposeAsync() ?? ValueTask.CompletedTask;

        private static bool First(bool[] reported, RecordSide side)
        {
            var first = !reported[(int)side];
            reported[(int)side] = true;
            return first;
        }
    }
}
