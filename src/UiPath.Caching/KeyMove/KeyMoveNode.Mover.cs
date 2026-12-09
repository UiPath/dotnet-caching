namespace UiPath.Caching.KeyMove;

internal sealed partial class KeyMoveNode
{
    // The longest capture-to-snapshot time of one promotion, as in place.
    private static readonly TimeSpan CaptureToSnapshotMax = TimeSpan.FromMilliseconds(500);

    private InstanceRun? _instanceRun;

    /// <summary>The drain the driver reads for an instance group, from its mover's certificate; null when the node runs no mover.</summary>
    internal IMoverStatus? MoverDrain => _instanceRun?.Status;

    /// <summary>The close canary of an instance group, for the close gate's input; null when the node runs no mover.</summary>
    internal Func<string, CancellationToken, Task<InstanceCanaryEvidence?>>? ReadCanary => _instanceRun?.Canary is { } canary ? canary.ReadAsync : null;

    /// <summary>One mover step of an instance group: null when the node runs no mover for it or does not lead it.</summary>
    internal Task<InstanceMoverStep?> StepMoverAsync(string group, CancellationToken cancellationToken) =>
        _instanceRun?.Movers.GetValueOrDefault(group) is { } mover ? mover.StepAsync(HoldsLease(group), cancellationToken) : Task.FromResult<InstanceMoverStep?>(null);

    private static async Task<IReadOnlyList<PrimaryMemory>> HeadroomAsync(SideConnections connections, RecordSide side, CancellationToken cancellationToken)
    {
        var readings = new List<PrimaryMemory>();
        foreach (var server in connections.Barrier(side).Multiplexer.GetServers().Where(server => !server.IsReplica))
        {
            readings.Add(await PreflightChecker.ReadMemoryAsync(server, cancellationToken).ConfigureAwait(false));
        }

        return readings;
    }

    // Built once per start, after the leases: the movers keep their passes across a rewire, since they run on the host's connections.
    private InstanceRun? InstanceRunOf()
    {
        if (InstanceParts is not { } parts)
        {
            return null;
        }

        var movers = new Dictionary<string, InstanceGroupMover>(StringComparer.Ordinal);
        if (parts.Movers is { } moving)
        {
            // A group with no string cache walks an empty plan, so its certificate and sweep still come.
            foreach (var group in _setup.Groups.Where(group => group.InstanceMove).Select(group => group.Name))
            {
                movers[group] = new InstanceGroupMover(group, () => BuildMover(group, parts, moving), (kind, detail) => Alert(group, kind, detail));
            }
        }

        var streams = parts.Streams is { } held
            ? new InstanceStreamDrain(new StreamDrainGate(parts.Placement, _time, (kind, detail) => Alert(string.Empty, kind, detail), departedNodes: held.DepartedNodes, hold: held.Hold), held.StreamsOf)
            : null;
        var status = parts.Movers is null ? null : new InstanceMoverStatus(movers.GetValueOrDefault, parts.Generations);
        var canary = parts.Movers is null ? null : new InstanceCanary(parts.Movers.Sides, ScansOf, ReadStateAsync, _time, _setup.Driver.AdvertFresh / 2);
        return new InstanceRun(movers, status, streams, canary);
    }

    private (InstanceMover Mover, InstanceSweeper Sweeper) BuildMover(string group, InstanceNodeParts parts, InstanceMoverParts moving)
    {
        void Report(string kind, string detail) => Alert(group, kind, detail);
        Task<StateRecord?> ReadAsync(CancellationToken cancellationToken) => ReadStateAsync(group, cancellationToken);
        var options = new InstanceMoverOptions(new InstancePromotionOptions(InstanceWriter.FenceLife, CaptureToSnapshotMax, moving.EffectChanges)) { Report = Report };
        var guard = new InstanceHeadroomGuard((side, cancellationToken) => HeadroomAsync(parts.Connections, side, cancellationToken), options, _time);
        var mover = new InstanceMover(group, moving.Witness, moving.Sides, ScansOf(group), ReadAsync, guard, options);
        var store = new InstanceSweepStore(parts.Placement.WitnessScripts(RecordSide.Dst), parts.Placement.State(group).Key, FenceOf(group), () => HoldsLease(group), Report);
        return (mover, new InstanceSweeper(group, mover, moving.Witness, parts.Generations, ReadAsync, store));
    }

    private IReadOnlyList<MoveScan> ScansOf(string group) => MoveScan.For(_setup.KeySpace, group, MoveSide.Standard);

    private IEnumerable<Task> MoverLoops(CancellationToken cancellationToken) =>
        _instanceRun is { } run
            ? run.Movers.Select(pair => Task.Run(() => pair.Value.LoopAsync(() => HoldsLease(pair.Key), _setup.State.PollInterval, _time, cancellationToken), CancellationToken.None))
            : [];

    private void StopInstanceRun()
    {
        if (_instanceRun is not { } run)
        {
            return;
        }

        _instanceRun = null;
        foreach (var mover in run.Movers.Values)
        {
            mover.Dispose();
        }
    }

    /// <param name="Status">The drain the driver reads, from each group's certificate; null when the node runs no mover.</param>
    /// <param name="Canary">The close canary over the source; null when the node runs no mover.</param>
    private sealed record InstanceRun(Dictionary<string, InstanceGroupMover> Movers, InstanceMoverStatus? Status, InstanceStreamDrain? Streams, InstanceCanary? Canary);
}
