namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class KeyMoveNode
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    /// <summary>The parts of an instance move, set by its host before the node starts; null runs the node on the router's own connection only.</summary>
    internal InstanceNodeParts? InstanceParts { get; set; }

    /// <summary>The rate the instance movers keep, set by the router before the node starts; null moves at the speed of the server.</summary>
    internal IMovePace? InstancePace { get; set; }

    /// <summary>How many keys of a scan page the instance movers promote at once; null keeps the default of the mover's options.</summary>
    internal int? InstanceKeyConcurrency { get; set; }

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
        var state = Setup.State;
        var app = placement.App;
        var srcNames = placement.Names(RecordSide.Src);
        var dstNames = placement.Names(RecordSide.Dst);
        var dst = connections.Barrier(RecordSide.Dst);
        var stateScripts = dstCaps.MoveScriptsOn(database, SideCapabilities.Label(RecordSide.Dst));
        IReplicaModes modes = new RedisReplicaModes(database, dstNames, app, stateScripts);
        modes = parts.Modes?.Invoke(modes) ?? modes;
        var rules = new ReplicaRules(modes, side => side == RecordSide.Src ? srcCaps.Wait : dstCaps.Wait);

        // Set below, once the services it reads with exist; nothing is written before.
        StageCommands? commands = null;
        var srcAbsence = AbsenceOf(RecordSide.Src);
        var dstAbsence = AbsenceOf(RecordSide.Dst);
        var dstControl = Writer(dst, placement.Claim(RecordSide.Dst).Key, dstCaps, RecordSide.Dst, rules, dstAbsence, placement.Marks, null);
        var sequence = new InstanceTransitionSequence(
            placement,
            connections,
            Writer(dst, placement.Claim(RecordSide.Dst).Key, dstCaps, RecordSide.Dst, rules, dstAbsence, placement.Marks, fence => HoldsFenceAsync(dst, fence)),
            Writer(connections.Barrier(RecordSide.Src), placement.Claim(RecordSide.Src).Key, srcCaps, RecordSide.Src, rules, srcAbsence, placement.Marks, null),

            // The host refuses a clustered destination whose prefix has no hash tag, so the master of the prefix's slot takes every record.
            _ => dstControl,
            views,
            generations,
            state,
            _time,
            report,
            Setup.ContractJournal,
            Setup.Groups,
            FencedEpochFloorAsync,
            nodeLease: group => _leases.GetValueOrDefault(group),
            groups: Groups);
        var store = new StateStore(database, dstNames, stateScripts, sampler, _time, Setup.ContractJournal, sequence);
        var srcClaim = connections.Claim(RecordSide.Src, placement, srcCaps);
        var dstClaim = connections.Claim(RecordSide.Dst, placement, dstCaps);
        _claims = new InstanceMirrorCommands(srcClaim.ReadAsync, dstClaim);
        var tokens = new StateAcquisitionTokens(stateScripts, database, group => dstNames.State(group));
        var claim = new InstanceMoveClaim(srcClaim, dstClaim, generations, _time, state, HoldsLease, Alert, tokens);
        var baselines = new RedisAdmissionBaselines(database, dstNames, stateScripts);
        var steps = new AdmissionRecordingClaim(claim, app, generations, baselines, _ => srcClaim.ReadAsync(), Alert, tokens, rules) { Marks = placement.Marks?.Records ?? [] };
        var reader = new InstanceClaimReader(srcClaim, dstClaim);
        commands = new StageCommands(store, stateScripts, dstNames, replicas: ReplicaCommandsOf(rules, reader.ReadMirrorAsync));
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
        var finishedFormat = new FinishedFormatMoveReader(views, connections, placement);
        var samples = new TwoServerStateReader(store, sampler, new SrcRecordReader(() => views.SourcePrefixed, srcNames), finishedFormat);
        var pause = new InstanceMovePass(new InstanceMovePassParts(
            placement,
            stateScripts,
            generations,
            rolls,
            baselines,
            side => side == RecordSide.Src ? srcTopology : dstTopology,
            group => Setup.Caches.Any(cache => cache.Group == group && cache.Durable),
            HoldsLease,
            PauseSettings,
            _time)
        {
            Alert = Setup.Alert,
            Modes = rules,
            Absence = side => side == RecordSide.Src ? srcAbsence : dstAbsence,
            Waits = rules.WaitsAsync,
            ReadingTaken = parts.ReadingTaken,
            StartReadingLife = Setup.Driver.AdvertFresh / 2,
            ProbeOptions = Setup.ReplicaProbeWait is { } wait ? new() { Wait = wait } : new(),
        });
        return new ModeWiring(
            store,
            stateScripts,
            sequence,
            new InstanceControlUpkeep(records, sequence, store, recovery, state, _time, report, finishedFormat, Alert),
            new StateRecovery(store, samples, records, sequence, _time, reader, recovery, new InstanceAllowedKeyRecords(parts.Placement)) { Evidence = EvidenceOf(placement.Marks, dstNames), WithoutRefill = Setup.Facts.CachesWithoutRefill },
            steps,
            new InstanceMonitorReader(store, samples),
            pause,
            new InstanceSetDrain(SetGate(parts, RecordSide.Src), SetGate(parts, RecordSide.Dst)),
            WireGates(parts, sampler, srcClaim, dstClaim, store, pause, rules),
            rules,
            reader.ReadMirrorAsync);

        ReplicaAbsence AbsenceOf(RecordSide side) =>
            new(_absences.GetOrAdd(side, _ => new ReplicaAbsenceCount(_time, LeaseTerms)), (unanswered, term, cancellationToken) =>
                commands?.GoOnWithPrimaryOnlyAsync(side, unanswered, group => HoldsLease(group) && LeaseTerms() == term ? FenceOf(group) : null, cancellationToken) ?? Task.FromResult(false));

        // One count serves every group of a side, so a lease of any group that was taken again starts it again.
        long LeaseTerms() => _leases.Values.Sum(static lease => lease.Term);
    }

    // Each instance's set gate scans and drains on the host's barrier connection, under that instance's prefix.
    private SetDrainGate SetGate(InstanceNodeParts parts, RecordSide side)
    {
        var barrier = parts.Connections.Barrier(side);
        var (prefix, topology, caps) = side == RecordSide.Src
            ? (parts.Views.SourcePrefix, parts.SourceTopology, parts.Source)
            : (parts.Views.DestinationPrefix, parts.DestinationTopology, parts.Destination);
        var scanner = new MasterScanner(() => barrier.Multiplexer.GetServers(), topology, barrier.Database, prefix, _time, ScanRetryDelay, pace: Setup.ScanPace);
        return new SetDrainGate(scanner, barrier, caps.MoveScriptsOn(barrier, SideCapabilities.Label(side)), parts.Placement.Names(side), Setup.Caches, _time, sidesOnInstances: true);
    }

    private ModeWiring InPlace(IDatabase database, MoveKeyNames names, MoveScripts stateScripts, ControlSampler sampler, MultiplexerTopology topology, ControlRecordReader records, IMoveClaim? claim, MoveMarks? marks, Action<string, string> report)
    {
        var store = new StateStore(database, names, stateScripts, sampler, _time, Setup.ContractJournal);
        var sequence = new TransitionSequence(topology, names, Setup.State, _time, report, marks);
        _claims = claim is RouterMoveClaim router ? new RouterClaimCommands(new ClaimOperator(router.Store, new RouterClaimEvidence(records, store.ReadAsync)), router.Store) : null;
        var recovery = new StateRecovery(store, store, records, sequence, _time) { ReadRouterClaim = claim is RouterMoveClaim held ? held.ReadAsync : null, Evidence = EvidenceOf(marks, names), WithoutRefill = Setup.Facts.CachesWithoutRefill };
        return new ModeWiring(store, stateScripts, sequence, new ControlUpkeep(records, sequence, store, Setup.State, _time, report), recovery, claim, store, null);
    }

    private ServerRecordWriter Writer(IDatabase database, RedisKey owner, SideCapabilities caps, RecordSide side, ReplicaRules rules, ReplicaAbsence absence, MoveMarks? marks, Func<LeaseFence, Task<bool>>? holdsFence)
    {
        var state = Setup.State;
        var barrier = new ServerBarrier(database, owner, _time, () => rules.OfAsync(side), marks?.Key)
        {
            Retries = state.BarrierRetries,
            Timeout = state.BarrierWait,
            Absence = absence,
        };
        return new ServerRecordWriter(barrier, caps, SideCapabilities.Label(side), key => database.HashGetAllAsync(key, Master), holdsFence);
    }

    // The gates read the source's own states, which earlier moves of other groups may have left there.
    private InstanceGateInputs? WireGates(InstanceNodeParts parts, ControlSampler sampler, ClaimStore srcClaim, ClaimStore dstClaim, StateStore store, InstanceMovePass pause, ReplicaRules modes)
    {
        if (parts.Gates is not { } gates || _adverts is not { } adverts)
        {
            return null;
        }

        // The source view is resolved per read, as the rest of the wiring does, so a reconnect of the source connector is followed.
        var views = parts.Views;
        var srcNames = parts.Placement.Names(RecordSide.Src);
        IStateReader SrcState() => new StateStore(views.SourcePrefixed, srcNames, parts.Source.MoveScriptsOn(views.SourcePrefixed, SideCapabilities.Label(RecordSide.Src)), sampler, _time);
        var readers = new InstanceGateReaders(srcClaim, dstClaim, SrcState, store, adverts, Setup.Caches, pause.ReadWaitProofAsync)
        {
            ReadCanary = CanaryAsync,
            StartWait = pause.ReadStartAsync,
            ReplicaModes = modes,
        };
        return new InstanceGateInputs(gates, parts, readers, Setup.Driver, Setup.State, _time, Setup.ScanPace);
    }

    // The mover starts after the wiring, so the close canary is read at call time; a node without a mover has none, and the close gate refuses.
    private Task<InstanceCanaryEvidence?> CanaryAsync(string group, StateRecord bound, CancellationToken cancellationToken) =>
        ReadCanary is { } read ? read(group, bound, cancellationToken) : Task.FromResult<InstanceCanaryEvidence?>(null);

    private InstanceMovePauseSettings PauseSettings(string group) => Setup.PauseSettings?.Invoke() ?? DefaultPause;

    // A force init's floor: the highest epoch this node acts on or any node of a stable, fresh node list acknowledges for the group; 0 when every node that lists the group has never known a state of it.
    // Null, with the reason in an alert, while the list is unreadable, empty, stale or changing, or a node that lists the group holds a snapshot, knew a state and acknowledges no identity.
    private async Task<long?> FencedEpochFloorAsync(string group, CancellationToken cancellationToken)
    {
        var (floor, reason) = await ReadEpochFloorAsync(group, cancellationToken).ConfigureAwait(false);
        if (reason is not null)
        {
            Alert(group, InstanceTransitionSequence.ForceInitRefusedAlert, reason);
        }

        return floor;
    }

    // The lease loop samples the node list for the instance groups with no state, so a node that joins and leaves between two force init sends still restarts the window.
    // A group with a state starts its window over, so a window from before its first enable never counts after a loss.
    private async Task SampleNodeListAsync(CancellationToken cancellationToken)
    {
        if (_adverts is not { } adverts)
        {
            return;
        }

        var instance = Setup.Groups.Where(group => group.InstanceMove).Select(group => group.Name).ToArray();
        foreach (var held in instance.Where(group => Monitor.CurrentState(group) is not null))
        {
            _forceStability.Reset(held);
        }

        var groups = instance.Where(group => Monitor.CurrentState(group) is null).ToArray();
        if (groups.Length == 0)
        {
            return;
        }

        try
        {
            var nodes = await adverts.ReadAsync(cancellationToken).ConfigureAwait(false);
            foreach (var group in groups)
            {
                _forceStability.Observe(group, nodes, Setup.Driver.AdvertFresh);
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            ResetForceWindows();
        }
    }

    private void ResetForceWindows()
    {
        foreach (var group in Setup.Groups)
        {
            _forceStability.Reset(group.Name);
        }
    }

    private async Task<(long? Floor, string? Reason)> ReadEpochFloorAsync(string group, CancellationToken cancellationToken)
    {
        if (_adverts is not { } adverts)
        {
            return (null, "no_node_list");
        }

        IReadOnlyList<NodeAdvert> nodes;
        try
        {
            nodes = await adverts.ReadAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            _forceStability.Reset(group);
            return (null, "node_list_unreadable");
        }

        var stable = _forceStability.Observe(group, nodes, Setup.Driver.AdvertFresh);
        if (StartGates.NodeListReason(nodes, stable, Setup.Driver) is { } unstable)
        {
            return (null, unstable);
        }

        var listing = nodes.Where(node => node.Lists(group)).ToArray();
        var silent = string.Join(',', listing.Where(node => node.SnapshotSeconds is not null && node.IdentityOf(group) is null && !node.KnowsNoState(group)).Select(node => node.Node));
        if (silent.Length > 0)
        {
            return (null, $"no_identity:{silent}");
        }

        var floor = Math.Max(nodes.Max(node => node.IdentityOf(group)?.Ep ?? 0), Monitor.RulesFor(group).Acting?.Ep ?? 0);
        var fresh = listing.Length > 0 && listing.All(node => node.KnowsNoState(group)) && Monitor.KnowsNoState(group);
        return floor > 0 || fresh ? (floor, null) : (null, "no_epoch");
    }

    private bool HoldsLease(string group) => _leases.TryGetValue(group, out var lease) && lease.HoldsLease;

    private void Alert(string group, string code, string detail) => Setup.Alert?.Invoke(new KeyMoveAlert(group, code, detail));

    // The parts that differ between a key move on the router's connection and an instance move over two instances.
    private sealed record ModeWiring(StateStore Store, MoveScripts StateScripts, ITransitionSequence Sequence, IControlUpkeep Upkeep, StateRecovery Recovery, IMoveClaim? Claim, IStateReader Monitored, InstanceMovePass? Pause, ISetDrain? Sets = null, InstanceGateInputs? Gates = null, ReplicaRules? Replicas = null, Func<string, CancellationToken, Task<ClaimValue?>>? MirrorClaim = null);
}
