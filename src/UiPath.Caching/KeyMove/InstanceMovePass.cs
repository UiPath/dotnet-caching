using System.Collections.Concurrent;
using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

// The pause runs every leader pass with the state read in that pass. A new lease gets a fresh pause and fresh probes, seeded with the
// generations the last pause stored in the state, or else with the admission generations, so a failover that caused the leader change still raises a hold.
/// <summary>The leader's durability probe and automatic hold of each instance move group, once per pass.</summary>
internal sealed class InstanceMovePass(InstanceMovePassParts parts) : IAsyncDisposable
{
    private const char Separator = '|';
    private static readonly RecordSide[] Sides = [RecordSide.Src, RecordSide.Dst];
    private readonly ConcurrentDictionary<string, Leadership> _groups = new(StringComparer.Ordinal);

    /// <summary>The groups whose pause and probes this pass keeps.</summary>
    internal int Kept => _groups.Count;

    /// <summary>Probes, evaluates and applies the group's hold; a group that is not moving and holds no own hold is forgotten.</summary>
    public async Task<InstancePassOutcome> RunAsync(string group, StateRecord state, LeaseFence fence, CancellationToken cancellationToken)
    {
        if (!InstanceWritePrograms.Moving(state) && !InstanceMovePause.IsOwn(state.HoldAuto))
        {
            await ForgetAsync(group).ConfigureAwait(false);
            return InstancePassOutcome.Unchanged;
        }

        if (await LeadershipAsync(group, state, fence, cancellationToken).ConfigureAwait(false) is not { } lead)
        {
            return InstancePassOutcome.Unseeded;
        }

        var (srcReading, dstReading) = await ProbeAsync(lead, state, cancellationToken).ConfigureAwait(false);
        var src = await GenerationAsync(RecordSide.Src, cancellationToken).ConfigureAwait(false);
        var dst = await GenerationAsync(RecordSide.Dst, cancellationToken).ConfigureAwait(false);
        var input = new InstancePauseInput(state, src, dst, lead.Rolled(parts.Rolls, group), parts.RepairPending(group), srcReading, dstReading);
        var decision = lead.Pause.Evaluate(input);
        foreach (var alert in decision.Alerts)
        {
            parts.Alert?.Invoke(new KeyMoveAlert(group, alert.Code, alert.Detail));
        }

        var key = parts.Placement.State(group).Key;
        var outcome = InstancePassOutcome.Unchanged;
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
        if (_groups.TryRemove(group, out var lead))
        {
            await lead.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>The replica wait proof of the group's side, from the probe this node runs while it leads a durable group.</summary>
    public Task<InstanceWaitProof?> ReadWaitProofAsync(string group, RecordSide side, CancellationToken cancellationToken)
    {
        if (!_groups.TryGetValue(group, out var lead) || lead.Probes is not { } probes)
        {
            return Task.FromResult<InstanceWaitProof?>(null);
        }

        var probe = side == RecordSide.Src ? probes.Src : probes.Dst;
        return probe.ReadWaitProofAsync(cancellationToken);
    }

    /// <summary>Moves the pause and probes of every group from the pass this one replaces on a new connection.</summary>
    public void TakeOver(InstanceMovePass previous)
    {
        ArgumentNullException.ThrowIfNull(previous);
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
        foreach (var group in _groups.Keys)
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

    // Only a moving group of a durable cache is probed: outside a move nothing waits for replicas.
    private static async Task<(InstanceDurabilityReading? Src, InstanceDurabilityReading? Dst)> ProbeAsync(Leadership lead, StateRecord state, CancellationToken cancellationToken)
    {
        if (lead.Probes is not { } probes || !InstanceWritePrograms.Moving(state))
        {
            return (null, null);
        }

        var src = probes.Src.ProbeAsync(cancellationToken);
        var dst = probes.Dst.ProbeAsync(cancellationToken);
        await Task.WhenAll(src, dst).ConfigureAwait(false);
        return (await src.ConfigureAwait(false), await dst.ConfigureAwait(false));
    }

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

        await ForgetAsync(group).ConfigureAwait(false);
        var (srcRead, src) = await SeedAsync(state, RecordSide.Src, cancellationToken).ConfigureAwait(false);
        var (dstRead, dst) = await SeedAsync(state, RecordSide.Dst, cancellationToken).ConfigureAwait(false);
        if (!srcRead || !dstRead)
        {
            return null;
        }

        var pause = new InstanceMovePause(() => parts.Settings(group), parts.Time);
        pause.Seed(src, dst);
        var lead = new Leadership(fence, pause, [parts.Rolls.Count(group, RecordSide.Src), parts.Rolls.Count(group, RecordSide.Dst)], parts.Durable(group) ? Probe(group) : null);
        _groups[group] = lead;
        return lead;
    }

    private (InstanceDurabilityProbe Src, InstanceDurabilityProbe Dst) Probe(string group)
    {
        InstanceDurabilityProbe On(RecordSide side) =>
            new(side, group, parts.Placement.Names(side), parts.Topology(side), parts.Generations, () => parts.HoldsLease(group), parts.ProbeOptions, parts.Time);
        return (On(RecordSide.Src), On(RecordSide.Dst));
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

    private sealed class Leadership(LeaseFence fence, InstanceMovePause pause, long[] rolls, (InstanceDurabilityProbe Src, InstanceDurabilityProbe Dst)? probes) : IAsyncDisposable
    {
        public LeaseFence Fence { get; } = fence;

        public InstanceMovePause Pause { get; } = pause;

        public (InstanceDurabilityProbe Src, InstanceDurabilityProbe Dst)? Probes { get; } = probes;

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

        public async ValueTask DisposeAsync()
        {
            if (Probes is { } held)
            {
                await held.Src.DisposeAsync().ConfigureAwait(false);
                await held.Dst.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
