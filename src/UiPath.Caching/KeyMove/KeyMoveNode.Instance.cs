using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class KeyMoveNode
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    /// <summary>The parts of an instance move, set by its host before the node starts; null runs the node on the router's own connection only.</summary>
    internal InstanceNodeParts? InstanceParts { get; set; }

    /// <summary>The gate inputs of an instance move; null before the node is started, outside an instance move or without adverts.</summary>
    internal InstanceGateInputs? GateInputs => _wiring?.Gates;

    private static InstanceMovePauseSettings DefaultPause { get; } = new();

    private static async Task<bool> HoldsFenceAsync(IDatabase database, LeaseFence fence) =>
        await database.StringGetAsync(fence.Key, Master).ConfigureAwait(false) == fence.Token;

    // The state lives on the Dst, the router's own connection, and the claim is the instance move's on both instances: im on the Src and its imd mirror on the Dst.
    // Every Dst key and record is named through the Dst view, which carries the connection prefix.
    private ModeWiring WireInstance(InstanceNodeParts parts, ControlSampler sampler, Action<string, string> report)
    {
        var (placement, views, connections, generations, srcCaps, dstCaps, rolls, srcTopology, dstTopology) = parts;
        var database = views.Destination;
        var state = _setup.State;
        var app = placement.App;
        var srcNames = placement.Names(RecordSide.Src);
        var dstNames = placement.Names(RecordSide.Dst);
        var dst = connections.Barrier(RecordSide.Dst);
        var dstControl = Writer(dst, placement.Claim(RecordSide.Dst).Key, dstCaps, RecordSide.Dst, null);
        var sequence = new InstanceTransitionSequence(
            placement,
            connections,
            Writer(dst, placement.Claim(RecordSide.Dst).Key, dstCaps, RecordSide.Dst, fence => HoldsFenceAsync(dst, fence)),
            Writer(connections.Barrier(RecordSide.Src), placement.Claim(RecordSide.Src).Key, srcCaps, RecordSide.Src, null),

            // The host refuses a clustered destination whose prefix has no hash tag, so the master of the prefix's slot takes every record.
            _ => dstControl,
            views,
            generations,
            state,
            _time,
            report,
            _setup.ContractJournal,
            _setup.Groups,
            nodeLease: group => _leases.GetValueOrDefault(group),
            groups: _groups);
        var stateScripts = dstCaps.MoveScriptsOn(database, SideCapabilities.Label(RecordSide.Dst));
        var store = new StateStore(database, dstNames, stateScripts, sampler, _time, _setup.ContractJournal, sequence);
        var srcClaim = connections.Claim(RecordSide.Src, placement, srcCaps);
        var dstClaim = connections.Claim(RecordSide.Dst, placement, dstCaps);
        _claims = new InstanceMirrorCommands(srcClaim.ReadAsync, dstClaim);
        var tokens = new StateAcquisitionTokens(stateScripts, database, group => dstNames.State(group));
        var claim = new InstanceMoveClaim(srcClaim, dstClaim, generations, _time, state, HoldsLease, Alert, tokens);
        var baselines = new RedisAdmissionBaselines(database, dstNames, stateScripts);
        var steps = new AdmissionRecordingClaim(claim, app, generations, baselines, _ => srcClaim.ReadAsync(), Alert, tokens);
        var reader = new InstanceClaimReader(srcClaim, dstClaim);
        var records = new InstanceRecordReader(
            new ControlRecordReader(() => views.SourcePrefixed, srcNames),
            new ControlRecordReader(() => views.Destination, dstNames),
            views.Changes);
        var recovery = new InstanceClaimRecovery(
            steps,
            new InstanceMirrorRepair(dstClaim, HoldsLease, Alert),
            reader,
            new ClaimReleaseEvidence(records, store.ReadAsync),
            state,
            _time,
            Alert,
            baselines,
            app,
            tokens,
            generations,
            tokens,
            group => _leases.TryGetValue(group, out var lease) ? lease.Fence : null);
        var samples = new TwoServerStateReader(store, sampler, new SrcRecordReader(() => views.SourcePrefixed, srcNames));
        var pause = new InstanceMovePass(new InstanceMovePassParts(
            placement,
            stateScripts,
            generations,
            rolls,
            baselines,
            side => side == RecordSide.Src ? srcTopology : dstTopology,
            group => _setup.Caches.Any(cache => cache.Group == group && cache.Durable),
            HoldsLease,
            PauseSettings,
            _time)
        {
            Alert = _setup.Alert,
        });
        return new ModeWiring(
            store,
            stateScripts,
            sequence,
            new InstanceControlUpkeep(records, sequence, store, recovery, state, _time, report),
            new StateRecovery(store, samples, records, sequence, _time, reader, recovery),
            steps,
            new InstanceMonitorReader(store, samples),
            pause,
            new InstanceSetDrain(SetGate(parts, RecordSide.Src), SetGate(parts, RecordSide.Dst)),
            WireGates(parts, sampler, srcClaim, dstClaim, store, pause));
    }

    // Each instance's set gate scans and drains on the host's barrier connection, under that instance's prefix.
    private SetDrainGate SetGate(InstanceNodeParts parts, RecordSide side)
    {
        var barrier = parts.Connections.Barrier(side);
        var (prefix, topology, caps) = side == RecordSide.Src
            ? (parts.Views.SourcePrefix, parts.SourceTopology, parts.Source)
            : (parts.Views.DestinationPrefix, parts.DestinationTopology, parts.Destination);
        var scanner = new MasterScanner(() => barrier.Multiplexer.GetServers(), topology, barrier.Database, prefix, _time, ScanRetryDelay);
        return new SetDrainGate(scanner, barrier, caps.MoveScriptsOn(barrier, SideCapabilities.Label(side)), parts.Placement.Names(side), _setup.Caches, _time, sidesOnInstances: true);
    }

    private ModeWiring InPlace(IDatabase database, MoveKeyNames names, MoveScripts stateScripts, ControlSampler sampler, MultiplexerTopology topology, ControlRecordReader records, IMoveClaim? claim, Action<string, string> report)
    {
        var store = new StateStore(database, names, stateScripts, sampler, _time, _setup.ContractJournal);
        var sequence = new TransitionSequence(topology, names, _setup.State, _time, report);
        _claims = claim is RouterMoveClaim router ? new RouterClaimCommands(new ClaimOperator(router.Store, new RouterClaimEvidence(records, store.ReadAsync)), router.Store) : null;
        return new ModeWiring(store, stateScripts, sequence, new ControlUpkeep(records, sequence, store, _setup.State, _time, report), new StateRecovery(store, store, records, sequence, _time), claim, store, null);
    }

    // Limit: one ExpectedReplicasPerMaster sets replicaFree for both writers, so a pair with replicas on one side only keeps the other side's barrier stuck, which fails closed.
    private ServerRecordWriter Writer(IDatabase database, RedisKey owner, SideCapabilities caps, RecordSide side, Func<LeaseFence, Task<bool>>? holdsFence)
    {
        var state = _setup.State;
        var barrier = new ServerBarrier(database, owner, _time, replicaFree: state.ExpectedReplicasPerMaster == 0)
        {
            Retries = state.BarrierRetries,
            Timeout = state.BarrierWait,
        };
        return new ServerRecordWriter(barrier, caps, SideCapabilities.Label(side), key => database.HashGetAllAsync(key, Master), holdsFence);
    }

    // The gates read the source's own states, which earlier moves of other groups may have left there.
    private InstanceGateInputs? WireGates(InstanceNodeParts parts, ControlSampler sampler, ClaimStore srcClaim, ClaimStore dstClaim, StateStore store, InstanceMovePass pause)
    {
        if (parts.Gates is not { } gates || _adverts is not { } adverts)
        {
            return null;
        }

        // The source view is resolved per read, as the rest of the wiring does, so a reconnect of the source connector is followed.
        var views = parts.Views;
        var srcNames = parts.Placement.Names(RecordSide.Src);
        IStateReader SrcState() => new StateStore(views.SourcePrefixed, srcNames, parts.Source.MoveScriptsOn(views.SourcePrefixed, SideCapabilities.Label(RecordSide.Src)), sampler, _time);
        var readers = new InstanceGateReaders(srcClaim, dstClaim, SrcState, store, adverts, _setup.Caches, pause.ReadWaitProofAsync) { ReadCanary = CanaryAsync };
        return new InstanceGateInputs(gates, parts, readers, _setup.Driver, _setup.State, _time);
    }

    // The mover starts after the wiring, so the close canary is read at call time; a node without a mover has none, and the close gate refuses.
    private Task<InstanceCanaryEvidence?> CanaryAsync(string group, CancellationToken cancellationToken) =>
        ReadCanary is { } read ? read(group, cancellationToken) : Task.FromResult<InstanceCanaryEvidence?>(null);

    private InstanceMovePauseSettings PauseSettings(string group) => _setup.PauseSettings?.Invoke() ?? DefaultPause;

    private bool HoldsLease(string group) => _leases.TryGetValue(group, out var lease) && lease.HoldsLease;

    private void Alert(string group, string code, string detail) => _setup.Alert?.Invoke(new KeyMoveAlert(group, code, detail));

    // The parts that differ between a key move on the router's connection and an instance move over two instances.
    private sealed record ModeWiring(StateStore Store, MoveScripts StateScripts, ITransitionSequence Sequence, IControlUpkeep Upkeep, StateRecovery Recovery, IMoveClaim? Claim, IStateReader Monitored, InstanceMovePass? Pause, ISetDrain? Sets = null, InstanceGateInputs? Gates = null);
}
