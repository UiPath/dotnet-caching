namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class KeyMoveNode
{
    // The longest capture-to-snapshot time of one promotion, as in place.
    private static readonly TimeSpan CaptureToSnapshotMax = InstancePromotionOptions.DefaultCaptureToSnapshotMax;

    private InstanceRun? _instanceRun;

    /// <summary>The wait between two scan pages of an instance dry run, as the in-place dry run waits; read when the node starts.</summary>
    internal TimeSpan DryRunPace { get; init; } = TimeSpan.FromMilliseconds(50);

    /// <summary>The drain the driver reads for an instance group, from its mover's certificate; null when the node runs no mover.</summary>
    internal IMoverStatus? MoverDrain => _instanceRun?.Status;

    /// <summary>The drain of the instance groups' streams; null without one.</summary>
    internal InstanceStreamDrain? StreamDrain => _instanceRun?.Streams;

    /// <summary>The close canary of an instance group, for the close gate's input; null when the node runs no mover.</summary>
    internal Func<string, StateRecord, CancellationToken, Task<InstanceCanaryEvidence?>>? ReadCanary => _instanceRun?.Canary is { } canary ? canary.ReadAsync : null;

    /// <summary>The leader's dry run before a start: an instance group's own pass over its source, the router's for any other group.</summary>
    internal Func<StateStore, string, string, LeaseFence, CancellationToken, Task<bool>>? LeaderDryRun =>
        _instanceRun is not { DryRun: { } instance } run ? StartDryRun : (store, group, id, fence, cancellationToken) =>
            run.Movers.ContainsKey(group) ? instance.RunBeforeStartAsync(store, group, id, fence, cancellationToken)
            : StartDryRun?.Invoke(store, group, id, fence, cancellationToken) ?? Task.FromResult(false);

    /// <summary>One mover step of an instance group: null when the node runs no mover for it or does not lead it.</summary>
    internal Task<InstanceMoverStep?> StepMoverAsync(string group, CancellationToken cancellationToken) =>
        _instanceRun?.Movers.GetValueOrDefault(group) is { } mover ? mover.StepAsync(HoldsLease(group) && AllowsEvidence(group), cancellationToken) : Task.FromResult<InstanceMoverStep?>(null);

    private static async Task<IReadOnlyList<PrimaryMemory>> HeadroomAsync(SideConnections connections, RecordSide side, CancellationToken cancellationToken)
    {
        var readings = new List<PrimaryMemory>();
        foreach (var server in ClusterServers.Nodes(connections.Barrier(side).Multiplexer.GetServers()).Where(server => !server.IsReplica))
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
        var markers = new Dictionary<string, InstanceMarkerSweeper>(StringComparer.Ordinal);
        if (parts.Movers is { } moving)
        {
            // A group with no string cache walks an empty plan, so its certificate and sweep still come.
            foreach (var group in Setup.Groups.Where(group => group.InstanceMove).Select(group => group.Name))
            {
                movers[group] = new InstanceGroupMover(group, () => BuildMover(group, parts, moving), (kind, detail) => Alert(group, kind, detail));
                if (ScansOf(group).Count > 0)
                {
                    markers[group] = BuildMarkerSweeper(group, parts, moving);
                }
            }
        }

        InstanceStreamDrain? streams = null;
        if (parts.Streams is { } held)
        {
            var gate = new StreamDrainGate(parts.Placement, _time, (kind, detail) => Alert(string.Empty, kind, detail), nodeList: held.NodeList, hold: held.Hold, leaderTerm: group => _leases[group] is { HoldsLease: true } lease ? lease.Term : null);
            held.OnLeftCopied?.Invoke(gate.Forget);
            streams = new InstanceStreamDrain(gate, held.StreamsOf);
        }

        var status = parts.Movers is null ? null : new InstanceMoverStatus(movers.GetValueOrDefault, parts.Generations);
        var canary = parts.Movers is null ? null : new InstanceCanary(parts.Movers.Sides, ScansOf, _time, Setup.Driver.AdvertFresh / 2, ownership: OwnershipOf, records: new InstanceAllowedKeyRecords(parts.Placement));
        var dryRun = parts.Movers is null ? null : new InstanceDryRun(parts.Movers.Sides, ScansOf, OwnershipOf, HoldsLease, _time, Setup.Driver.DryRunMaxAge, DryRunPace, maxHashFields: HashCap(), cacheOf: CacheOf, allowedKeys: AllowedKeysBeforeStart);
        return new InstanceRun(movers, markers, status, streams, canary, dryRun);
    }

    private InstanceMarkerSweeper BuildMarkerSweeper(string group, InstanceNodeParts parts, InstanceMoverParts moving) => new(
        group,
        moving.Witness,
        moving.Sides,
        OwnershipOf(group),
        cancellationToken => ReadMovableStateAsync(group, cancellationToken),
        moving.EffectChanges,
        Setup.State.MarkerOrphanAfter,
        _time,
        (kind, detail) => Alert(group, kind, detail),
        Setup.MarkerSweepScheduled,
        hashFields: InstanceKeyOwners.HashFieldsOf(Setup.KeySpace, group, HashCap(group)),
        records: new InstanceAllowedKeyRecords(parts.Placement));

    private (InstanceMover Mover, InstanceSweeper Sweeper) BuildMover(string group, InstanceNodeParts parts, InstanceMoverParts moving)
    {
        void Report(string kind, string detail) => Alert(group, kind, detail);
        Task<StateRecord?> ReadAsync(CancellationToken cancellationToken) => ReadMovableStateAsync(group, cancellationToken);
        var options = new InstanceMoverOptions(new InstancePromotionOptions(InstanceWriter.FenceLife, CaptureToSnapshotMax, moving.EffectChanges) { MaxHashFields = HashCap(group) })
        {
            Report = Report,
            KeyConcurrency = InstanceKeyConcurrency ?? InstanceMoverOptions.DefaultKeyConcurrency,
            Ownership = OwnershipOf(group),
            CacheOf = CacheOf(group),
            Moved = cache => CountMoved?.Invoke(cache, group),
            Pace = InstancePace is { } pace ? new InstanceMoverPace(pace, _time, Setup.State.PollInterval, () => HoldsLease(group)) : null,
        };
        var guard = new InstanceHeadroomGuard((side, cancellationToken) => HeadroomAsync(parts.Connections, side, cancellationToken), options, _time)
        {
            CapacityBytes = Setup.Driver.MemoryCapacityOf,
        };
        var mover = new InstanceMover(group, moving.Witness, moving.Sides, ScansOf(group), ReadAsync, guard, options, new InstanceAllowedKeyRecords(parts.Placement));
        var store = new InstanceSweepStore(parts.Placement.WitnessScripts(RecordSide.Dst), parts.Placement.State(group).Key, FenceOf(group), () => HoldsLease(group), Report);
        return (mover, new InstanceSweeper(group, mover, moving.Witness, parts.Generations, ReadAsync, store));
    }

    private Func<string, InstanceKeyOwnership> OwnershipOf(string group) => InstanceKeyOwners.Of(Setup.KeySpace, group);

    // No record holds the allowed keys before the start, so the dry run, which only counts, takes this node's settings, and only when the start gate would admit them: a list it would refuse leaves nothing out of the estimate; every step after the start reads the record.
    private InstanceAllowedKeys? AllowedKeysBeforeStart() =>
        InstanceParts?.Gates is { } gates ? InstanceGateInputs.AllowedKeysForDryRun(gates) : null;

    private int HashCap(string? group = null) => Setup.Caches.Where(cache => cache.Kind == KeyMoveKind.Hash && (group is null || cache.Group == group)).Select(cache => cache.MaxHashFields ?? InstancePromotionOptions.DefaultMaxHashFields).DefaultIfEmpty(InstancePromotionOptions.DefaultMaxHashFields).Max();

    private Func<string, string> CacheOf(string group) => InstanceKeyOwners.CacheOf(Setup.KeySpace, group);

    private IReadOnlyList<MoveScan> ScansOf(string group) => MoveScan.For(Setup.KeySpace, group, MoveSide.Standard);

    // A marker sweep pass runs once per upkeep interval, so an orphan marker can stand up to one interval past the orphan time.
    private IEnumerable<Task> MoverLoops(CancellationToken cancellationToken) =>
        _instanceRun is { } run
            ? run.Movers.Select(pair => Task.Run(() => pair.Value.LoopAsync(() => HoldsLease(pair.Key) && AllowsEvidence(pair.Key), Setup.State.PollInterval, _time, cancellationToken), CancellationToken.None))
                .Concat(run.Markers.Select(pair => Task.Run(
                    () => pair.Value.LoopAsync(() => HoldsLease(pair.Key), Setup.State.PollInterval, Setup.State.UpkeepInterval, cancellationToken), CancellationToken.None)))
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

    private sealed record InstanceRun(Dictionary<string, InstanceGroupMover> Movers, Dictionary<string, InstanceMarkerSweeper> Markers, InstanceMoverStatus? Status, InstanceStreamDrain? Streams, InstanceCanary? Canary, InstanceDryRun? DryRun);
}
