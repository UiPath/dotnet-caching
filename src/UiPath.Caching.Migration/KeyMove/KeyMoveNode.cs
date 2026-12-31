using System.Collections.Concurrent;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The key move parts of one node: snapshot loop, flag poller, acknowledgements, leases, leader driver and control upkeep.</summary>
internal sealed partial class KeyMoveNode
{
    internal const string UnmirroredPrefixMessage = "The connector's database applies a key prefix that RedisCacheOptions.KeyPrefix does not mirror; set KeyPrefix to the same prefix.";

    private static readonly TimeSpan ScanRetryDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan RewireCheckInterval = TimeSpan.FromMilliseconds(500);

    // Kept when the services are built again over a new connection.
    private readonly ConcurrentDictionary<RecordSide, ReplicaAbsenceCount> _absences = new();
    private readonly TimeProvider _time;
    private readonly SemaphoreSlim _rewiring = new(1, 1);
    private readonly DeferredStateReader _reader = new();
    private readonly BarrierLedger _ledger;
    private readonly ThrottledAlerts _ambiguity;
    private readonly ClockSkewCheck? _skew;
    private readonly ConcurrentDictionary<string, long> _recycled = new(StringComparer.Ordinal);
    private readonly ViewStability _forceStability;
    private Action _recycle = () => { };
    private CancellationTokenSource? _stop;
    private Task[] _loops = [];
    private CancellationTokenSource? _leaseStop;
    private Task _leaseLoop = Task.CompletedTask;
    private StageDriver? _driver;
    private IRedisConnector? _connector;
    private string _connectorPrefix = string.Empty;
    private IAdvertSource? _adverts;
    private string? _ownScope;
    private Dictionary<string, LeaderLease> _leases = [];
    private volatile Wiring? _wiring;

    public KeyMoveNode(KeyMoveSetup setup, TimeProvider time)
    {
        Setup = setup ?? throw new ArgumentNullException(nameof(setup));
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _ledger = new BarrierLedger(setup.State, time);
        _forceStability = new ViewStability(time);
        _skew = setup.State.ClockSkewChecked
            ? new ClockSkewCheck(setup.State.ClockSkewBound, setup.State.ClockSkewReadTimeout, time, (code, detail) => setup.Alert?.Invoke(new KeyMoveAlert(string.Empty, code, detail)))
            : null;
        _ambiguity = new ThrottledAlerts(setup.Alert, time, setup.State.PollInterval);
        Monitor = new GroupStateMonitor(_reader, setup.State, time, (group, code) => setup.Alert?.Invoke(new KeyMoveAlert(group, code, string.Empty)))
        {
            PollScheduled = setup.SnapshotPollScheduled,
            DetailedAlert = (group, code, detail) => setup.Alert?.Invoke(new KeyMoveAlert(group, code, detail)),
        };
        Evidence = new EvidenceMode(setup.State.FailoverEvidence, [.. setup.Groups.Select(g => g.Name)], Monitor.CurrentState, setup.Alert, time);
        Stages = new StageFlagPoller(setup.Stages, IsActive, setup.State, time) { PollScheduled = setup.StagePollScheduled };
        Versions = new VersionRegistry(setup.Caches, time, _ambiguity.Raise);
        (setup.KeySpace as RegisteredKeySpace)?.UseVersions(Versions.Of, Versions.LiveMemberOf, Versions.HasAnchor, ReadVersionEvidenceAsync);
        Tokens = new KeyMoveAdvertTokens(
            setup.Groups,
            group => setup.Groups.FirstOrDefault(g => g.Name == group)?.CacheIds ?? [],
            Stages,
            Monitor,
            Gate,
            Monitor,
            group => _recycled.TryGetValue(group, out var ep) ? ep : null,
            Versions.Own,
            setup.Facts.SourcelessCaches,
            NewSideSets(setup.Caches, setup.Groups),
            NodeAdvert.FactoryCachePrefixId(setup.FactoryCachePrefixes),
            setup.LeftoverCaps,
            simpleEvidence: true);
    }

    public KeyMoveAdvertTokens Tokens { get; }

    public GroupStateMonitor Monitor { get; }

    public EpochGate Gate { get; } = new();

    /// <summary>The durable version sets as this node last read them.</summary>
    public VersionRegistry Versions { get; }

    /// <summary>Set once the node is started.</summary>
    public KeyMoveRuntime? Runtime { get; private set; }

    /// <summary>True when the setup names a group, so the node has anything to run.</summary>
    public bool HasGroups => Setup.Groups.Count > 0;

    internal IConnectionMultiplexer? ClaimConnection => _wiring?.ClaimConnection;

    /// <summary>The move claim the driver takes; null before the node is started.</summary>
    internal IMoveClaim? Claim => _wiring?.Claim;

    internal ITransitionSequence? Sequence => _wiring?.Sequence;

    internal Func<StateStore, string, string, LeaseFence, CancellationToken, Task<bool>>? StartDryRun { get; set; }

    /// <summary>Counts a key the instance mover moved, by cache and group, on the same counter as the in-place mover.</summary>
    internal Action<string, string>? CountMoved { get; set; }

    /// <summary>The stage of each group's move as the router's cutover reads it, on its own and before the node starts.</summary>
    internal MoveRoutes? Routes
    {
        get;
        init
        {
            field = value;
            value?.ReadByNode = Monitor.LastDurable;
        }
    }

    internal KeyMoveSetup Setup { get; }

    internal GroupGate Groups { get; } = new();

    internal StageFlagPoller Stages { get; }

    /// <summary>The scan units of the current connection, for the mover; null before the node is started.</summary>
    internal IScanUnits? ScanUnits => _wiring?.Units;

    /// <summary>The codec's verdict on stored values, as the inventory is told it.</summary>
    internal IValueClassifier? Values => Setup.Values;

    /// <summary>The data view, scripts and key names of the current connection, for the router's data path; null before the node is started.</summary>
    internal KeyMoveDataAccess? DataAccess
    {
        get
        {
            if (_wiring is not { } w)
            {
                return null;
            }

            var held = field;
            if (held is not null && ReferenceEquals(held.Scripts, w.ControlScripts))
            {
                return held;
            }

            field = new KeyMoveDataAccess(w.Control, w.ControlScripts, w.Names, w.Mux);
            return field;
        }
    }

    public async Task StartAsync(IRedisConnector connector, string connectorPrefix, IAdvertSource? adverts, string? ownScope, CancellationToken cancellationToken)
    {
        if (_stop is not null)
        {
            throw new InvalidOperationException("The key move node is already running; stop it before it is started again.");
        }

        if (!HasGroups)
        {
            return;
        }

        _connector = connector;
        _connectorPrefix = connectorPrefix;
        _adverts = adverts;
        _ownScope = ownScope;
        _recycle = Setup.RecycleConnections ?? connector.ForceReconnect;
        await connector.ConnectAsync(cancellationToken).ConfigureAwait(false);
        if (InstanceParts is null && ConnectorKeyPrefix.TryRead(connector.Database, out var applied) && Encoding.UTF8.GetString(applied) != connectorPrefix)
        {
            throw new InvalidOperationException(UnmirroredPrefixMessage);
        }

        var wiring = await StartWiringAsync(cancellationToken).ConfigureAwait(false);
        _instanceRun = InstanceRunOf();
        if (Versions.Any && adverts is null)
        {
            Setup.Alert?.Invoke(new KeyMoveAlert(string.Empty, "version_adverts_unavailable", "Version evidence uses the durable sets and anchors because no advert source is configured."));
        }

        _stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var token = _stop.Token;
        var names = Setup.Groups.Select(g => g.Name).ToArray();
        Monitor.Start(Setup.Groups, token);
        Stages.Start(names, token);
        var acks = new AckCoordinator(Monitor, Gate, Setup.Driver, _time, BeforeAck, Setup.NoMoveRecords);
        _leaseStop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var leaseToken = _leaseStop.Token;
        _leaseLoop = Task.Run(() => RunLeasesAsync(leaseToken), CancellationToken.None);
        var loops = new List<Task>
        {
            Task.Run(() => acks.RunAsync(names, token), CancellationToken.None),
            _leaseLoop,
            Task.Run(() => RunRewireAsync(names, token), CancellationToken.None),
        };
        if (_skew is not null)
        {
            loops.Add(Task.Run(() => RunClockSkewAsync(_skew, token), CancellationToken.None));
        }

        if (Versions.Any)
        {
            loops.Add(Task.Run(() => RunVersionsAsync(names, token), CancellationToken.None));
        }

        if (adverts is not null)
        {
            StartDriver(wiring, names, token);
            loops.Add(Task.Run(() => RunUpkeepAsync(names, token), CancellationToken.None));
            loops.AddRange(MoverLoops(token));
        }

        _loops = [.. loops];
        Runtime = RuntimeOf(wiring);
    }

    public async Task StopAsync()
    {
        var stop = _stop;
        if (stop is null)
        {
            return;
        }

        try
        {
            await stop.CancelAsync().ConfigureAwait(false);
            await Task.WhenAll(_loops).ConfigureAwait(false);
        }
        finally
        {
            // Whatever the loops threw, every part is stopped and the node can be started again.
            try
            {
                await Monitor.StopAsync().ConfigureAwait(false);
                await Stages.StopAsync().ConfigureAwait(false);
            }
            finally
            {
                try
                {
                    if (_driver is not null)
                    {
                        await _driver.StopAsync().ConfigureAwait(false);
                    }
                }
                finally
                {
                    stop.Dispose();
                    _stop = null;
                    _leaseStop?.Dispose();
                    _leaseStop = null;
                    _leaseLoop = Task.CompletedTask;
                    _driver = null;
                    _loops = [];
                    Runtime = null;
                    StopInstanceRun();
                    await ReplaceTickerAsync(null).ConfigureAwait(false);
                    var wiring = _wiring;
                    _wiring = null;
                    await CloseClaimConnectionAsync(wiring?.ClaimConnection).ConfigureAwait(false);
                    if (wiring?.Pause is { } pause)
                    {
                        await pause.DisposeAsync().ConfigureAwait(false);
                    }
                }
            }
        }
    }

    internal Task<DoneSweep.Work?> SweepWorkAsync(string group, StateRecord state, CancellationToken cancellationToken) =>
        _wiring is { } wiring ? wiring.DoneSweep.WorkAsync(group, state, cancellationToken) : Task.FromResult<DoneSweep.Work?>(null);

    /// <summary>The generation of the primary a sweep confirms its deletes on: with the id of the mark where this node proves by marks.</summary>
    internal Task<ServerGeneration?> PrimaryGenerationAsync(IServer server, CancellationToken cancellationToken) =>
        DoneSweep.GenerationAsync(server, _wiring?.Marks, cancellationToken);

    // Everything that holds a connection, built over the connector's current one; rebuilt when the connector replaces it.
    /// <summary>The stored state of <paramref name="group"/>, for the mover; null before the node is started or when none is stored.</summary>
    internal Task<StateRecord?> ReadStateAsync(string group, CancellationToken cancellationToken) =>
        _wiring is { } wiring ? wiring.Store.ReadAsync(group, cancellationToken) : Task.FromResult<StateRecord?>(null);

    /// <summary>Stops the lease loop alone and waits for it; a no-op before the node starts or once it is stopped.</summary>
    internal async Task StopLeasesAsync()
    {
        var stop = _leaseStop;
        var loop = _leaseLoop;
        if (stop is null)
        {
            return;
        }

        try
        {
            await stop.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return;
        }

        await loop.ConfigureAwait(false);
    }

    internal Task<bool> HoldLeaseAsync(string group) => _leases[group].TryHoldAsync();

    internal LeaseFence FenceOf(string group) => _leases[group].Fence;

    internal Task ReleaseLeaseAsync(string group) => _leases[group].ReleaseAsync();

    /// <summary>Rebuilds the services over the connector's current connection, as a replaced connection does.</summary>
    internal Task RewireNowAsync() => RewireAloneAsync(RewireAsync, [.. Setup.Groups.Select(g => g.Name)], _stop!.Token);

    internal Task StepUpkeepAsync(string group, CancellationToken cancellationToken) => CheckUpkeepAsync(group, cancellationToken);

    internal Task<StepOutcome?> StepDriverAsync(string group, CancellationToken cancellationToken) =>
        _driver?.StepAsync(group, cancellationToken) ?? Task.FromResult<StepOutcome?>(null);

    /// <summary>The look at the views a close takes just before it commits, for tests.</summary>
    internal Task<TransitionResult?> RecheckCloseAsync(string group, IReadOnlyList<string> caches, CancellationToken cancellationToken) =>
        _driver?.RecheckClose(group, caches, cancellationToken) ?? Task.FromResult<TransitionResult?>(null);

    /// <summary>The driver's inventories in flight for the group, finished or not, for tests.</summary>
    internal Task InventoryFlights(string group) => _driver?.InventoryFlights(group) ?? Task.CompletedTask;

    /// <summary>Whether an in-place inventory of the group runs or finished unread, for tests.</summary>
    internal bool InventoryUnread(string group) => _driver?.InventoryUnread(group) == true;

    /// <summary>Whether the last step of the group waited on an inventory, for tests.</summary>
    internal bool InventoryWaited(string group) => _driver?.InventoryWaited(group) == true;

    /// <summary>One tick of the node's own acknowledgement, with the checks it runs before acknowledging.</summary>
    internal bool StepAcknowledgement(string group) => new AckCoordinator(Monitor, Gate, Setup.Driver, _time, BeforeAck, Setup.NoMoveRecords).Tick(group);

    /// <summary>One step of the version sets of <paramref name="group"/>: the leader records and prunes versions, then the node reads the sets and anchors.</summary>
    internal async Task StepVersionsAsync(string group, CancellationToken cancellationToken)
    {
        if (!Versions.Covers(group))
        {
            return;
        }

        var wiring = _wiring!;
        if (_adverts is { } adverts && _leases[group].HoldsLease)
        {
            try
            {
                var fresh = (await adverts.ReadAsync(cancellationToken).ConfigureAwait(false)).Where(a => a.Age <= Setup.Driver.AdvertFresh).ToArray();
                await Versions.RecordAsync(wiring.Database, wiring.Names, group, _ownScope, fresh, (pattern, token) => HasKeysAsync(wiring.Scanner, pattern, token), cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
            {
                // A failed record does not prevent reading the sets and anchors.
                _ambiguity.Raise(new KeyMoveAlert(group, "versions_failed", ex.Message));
            }
        }
        else
        {
            await Versions.RetryStampAsync(wiring.Database, wiring.Names, group, cancellationToken).ConfigureAwait(false);
        }

        await Versions.ReadAsync(wiring.Database, wiring.Names, group, cancellationToken).ConfigureAwait(false);
    }

    internal RouterMoveClaim? WireClaim(IDatabase database, MoveKeyNames names, MoveScripts scripts, Version? version, IConnectionMultiplexer? connection, string prefix, MoveMarks? marks = null)
    {
        if (Setup.RouterClaimKey is not { } key || connection is null)
        {
            return null;
        }

        var state = Setup.State;
        var store = new ClaimStore(connection.GetDatabase(database.Database), prefix + key, true, version, mark: marks?.Key.Prepend(prefix))
        {
            BarrierRetries = state.BarrierRetries,
            BarrierTimeout = state.BarrierWait,
        };
        var tokens = new StateAcquisitionTokens(scripts, database, names.State);
        var topology = BindRouterTopology(connection, SideConnections.Prefixed(connection.GetDatabase(database.Database), prefix), store, key, marks);
        return new RouterMoveClaim(store, database, tokens, state, _time, _ambiguity.Raise, topology, names.State) { Marks = marks is null ? [] : [marks.Records[0]] };
    }

    // Over two instances a set cache keys the same on both sides by design, so only a group on one server advertises it.
    private static Func<string, IReadOnlyList<string>> NewSideSets(IReadOnlyList<KeyMoveCache> caches, IReadOnlyList<GroupRegistration> groups)
    {
        var instances = groups.Where(g => g.InstanceMove).Select(g => g.Name).ToHashSet(StringComparer.Ordinal);
        var byGroup = caches.Where(c => c.Kind == KeyMoveKind.Set && c.KeysOnNewSide && !instances.Contains(c.Group)).GroupBy(c => c.Group, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, IReadOnlyList<string> (g) => [.. g.Select(c => c.Name)], StringComparer.Ordinal);
        return group => byGroup.TryGetValue(group, out var names) ? names : [];
    }

    private static Task<bool> HasKeysAsync(MasterScanner scanner, string pattern, CancellationToken cancellationToken) =>
        scanner.RunAsync([pattern], AnyAsync, cancellationToken);

    // One step of the scan answers: a first key means the version still holds keys.
    private static async Task<bool> AnyAsync(IAsyncEnumerable<string> keys)
    {
        var enumerator = keys.GetAsyncEnumerator();
        await using (enumerator.ConfigureAwait(false))
        {
            return await enumerator.MoveNextAsync().ConfigureAwait(false);
        }
    }

    private static ValueTask CloseClaimConnectionAsync(IConnectionMultiplexer? connection) =>
        connection?.DisposeAsync() ?? ValueTask.CompletedTask;

    private async Task<VersionEvidence?> ReadVersionEvidenceAsync(string group, CancellationToken cancellationToken)
    {
        if (_wiring is not { } wiring)
        {
            return null;
        }

        Func<CancellationToken, Task<IReadOnlyList<NodeAdvert>>>? readAdverts = _adverts is { } adverts ? adverts.ReadAsync : null;
        return await Versions.ReadEvidenceAsync(wiring.Database, wiring.Names, group, readAdverts, _ownScope, Setup.Driver.AdvertFresh, cancellationToken).ConfigureAwait(false);
    }

    private async Task<Wiring> StartWiringAsync(CancellationToken cancellationToken)
    {
        var wiring = await WireAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            _leases = Setup.Groups.ToDictionary(g => g.Name, g => new LeaderLease(wiring.StateScripts, wiring.Names.Lead(g.Name), Setup.State, _time), StringComparer.Ordinal);
            _wiring = wiring;
            _reader.Attach(wiring.Monitored);
            await StampVersionsAsync(wiring, cancellationToken).ConfigureAwait(false);
            await ReplaceTickerAsync(wiring).ConfigureAwait(false);
            return wiring;
        }
        catch
        {
            _wiring = null;
            await CloseClaimConnectionAsync(wiring.ClaimConnection).ConfigureAwait(false);
            throw;
        }
    }

    private async Task<Wiring> WireAsync(CancellationToken cancellationToken)
    {
        var connector = _connector!;
        var database = connector.Database;
        var connection = (Setup.RouterClaimKey is null && !Evidence.Simple) || InstanceParts is not null ? null : await SideConnections.ConnectAsync(connector, Setup.State, cancellationToken).ConfigureAwait(false);
        try
        {
            if (_wiring is null)
            {
                await AskEvidenceAsync(InstanceParts?.Connections, LocalEvidence(connection), cancellationToken).ConfigureAwait(false);
                if (!KeepsItsEvidence)
                {
                    Evidence.Use(Evidence.WantsSimple());
                }
            }

            return Wire(database, connector.Version, connection);
        }
        catch
        {
            await CloseClaimConnectionAsync(connection).ConfigureAwait(false);
            throw;
        }
    }

    private Wiring Wire(IDatabase database, Version? version, IConnectionMultiplexer? claimConnection)
    {
        var connector = _connector!;
        var instance = InstanceParts;

        // The connector's view may already apply the prefix, so every view starts from the raw database: the scanners and the inventory add the prefix to each key, and the control view applies it once. Every record of the move, the state included, goes through the control view.
        var prefix = instance?.Views.DestinationPrefix ?? _connectorPrefix;
        database = SideConnections.Raw(database);
        var control = SideConnections.Prefixed(database, prefix);
        var cluster = database.Multiplexer.GetServers().Any(s => s.ServerType == ServerType.Cluster);
        var state = Setup.State;
        var names = instance?.Placement.Names(RecordSide.Dst) ?? new MoveKeyNames(prefix, Setup.LibraryPrefix, cluster);
        var stateScripts = new MoveScripts(control, true, version);
        var controlScripts = new MoveScripts(control, true, version);
        MultiplexerTopology TopologyFor(IConnectionMultiplexer mux) => new(
            mux,
            prefix,
            true,
            version,
            state.ExpectedReplicasPerMaster,
            barrierWait: state.BarrierWait,
            time: _time,
            configurationFactory: RedisConnectorDecorators.Library(connector) is { } redis ? redis.CreateConfigurationAsync : null);
        var topology = TopologyFor(database.Multiplexer);
        var sampler = new ControlSampler(control, names, topology);
        void Report(string kind, string detail) => Setup.Alert?.Invoke(new KeyMoveAlert(string.Empty, kind, detail));
        var records = new ControlRecordReader(control, names);
        var marks = instance is null ? MarksOf(claimConnection, database.Database, names, prefix) : instance.Placement.Marks;
        var claim = instance is null ? WireClaim(control, names, stateScripts, version, claimConnection, prefix, marks) : null;
        var mode = instance is null ? InPlace(control, names, stateScripts, sampler, topology, records, claim, marks, Report) : WireInstance(instance, sampler, Report);
        var store = mode.Store;
        stateScripts = mode.StateScripts;
        var units = new MultiplexerScanUnits(() => database.Multiplexer);
        // The claim connection permits INFO and CLIENT ID for generation checks even when the application connection does not.
        var sweepUnits = claimConnection is null ? units : new MultiplexerScanUnits(() => claimConnection);
        var sweepTopology = claimConnection is null ? topology : TopologyFor(claimConnection);
        var scanner = new MasterScanner(connector.GetPrimaries, topology, database.Database, prefix, _time, ScanRetryDelay, pace: Setup.ScanPace);
        var inventoryScanner = Setup.InventoryScanOverride is { } scanOverride
            ? new MasterScanner(connector.GetPrimaries, scanOverride.WrapTopology?.Invoke(topology) ?? topology, database.Database, prefix, scanOverride.RetryClock, ScanRetryDelay, pace: Setup.ScanPace)
            : scanner;
        return new Wiring(
            database.Multiplexer,
            store,
            stateScripts,
            controlScripts,
            names,
            topology,
            mode.Sequence,
            records,
            mode.Upkeep,
            new GroupDataOps(scanner, Setup.KeySpace, store, stateScripts, controlScripts, names, alert: _ambiguity.Raise, database: database, connectorPrefix: prefix, ledger: new PurgeLedger(topology, names, state, _time, marks?.Key)),
            new KeyInventory(inventoryScanner, Setup.KeySpace, store, database, prefix, _time, _ambiguity.Raise, Setup.Values),
            new StuckGateReopener(records, controlScripts, control, names, state, _time),
            new MarkerSweeper(control, controlScripts, names, state, _time),
            new RetireGate(control, names, state, _time),
            mode.Recovery,
            new ClearCoordinator(store, stateScripts, controlScripts, records, names, state, _time),
            new KeyMoveSweep(scanner, Setup.KeySpace, control, names),
            new GroupRemoval(store, stateScripts, controlScripts, names, claim is null ? Setup.DropClaim : claim.DropAsync, new SetCacheCheck(Setup.Caches, AdvertsAsync, Setup.Driver.AdvertFresh, Setup.Alert, OnInstances)),
            control,
            units,
            new MoverPasses(units, control, names, Setup.KeySpace, store.ReadStoredAsync),
            instance?.Views.Destination ?? control,
            scanner,
            mode.Claim ?? Setup.Claim,
            claimConnection,
            new DoneSweep(sweepUnits, sweepTopology, control, names, Setup.KeySpace, state, _time) { Replicas = mode.Replicas, Marks = marks },
            mode.Sets ?? new SetDrainGate(scanner, control, controlScripts, names, Setup.Caches, _time),
            mode.Monitored,
            mode.Pause,
            mode.Gates,
            mode.Replicas,
            mode.MirrorClaim,
            marks,
            EvidenceOf(marks, names));
    }

    // The marks of a key move, on its own connection: both forms of a key are on one server.
    private MoveMarks? MarksOf(IConnectionMultiplexer? connection, int database, MoveKeyNames names, string prefix)
    {
        if (!Evidence.Simple || connection is null)
        {
            return null;
        }

        var local = SideConnections.Prefixed(connection.GetDatabase(database), prefix);
        return new MoveMarks(_ => local, names.Mark, _receiptName, _time);
    }

    private (InstanceClaimEvidence Evidence, RecordSide Side)? BindRouterTopology(IConnectionMultiplexer local, IDatabase database, ClaimStore store, string key, MoveMarks? marks)
    {
        if (Setup.RouterClaimTopology is not { } topology)
        {
            if (Setup.Groups.Any(group => group.InstanceMove))
            {
                throw new InvalidOperationException("The router in an instance move requires a claim topology.");
            }

            return null;
        }

        var (connections, side) = topology;
        var configured = connections.Barrier(side);
        var other = connections.Barrier(side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src);
        var endpoints = local.GetEndPoints(configuredOnly: true);
        if (database.Database != configured.Database ||
            !endpoints.Intersect(configured.Multiplexer.GetEndPoints(configuredOnly: true)).Any() ||
            endpoints.Intersect(other.Multiplexer.GetEndPoints(configuredOnly: true)).Any())
        {
            throw new InvalidOperationException("The router connection does not match the local side of its claim topology.");
        }

        var peer = new ClaimStore(other, key, useScripts: true, serverVersion: null, marks?.Key);
        IGenerationSource generations = marks is null
            ? new GenerationReader(requested => requested == side ? local : other.Multiplexer)
            : new MoveMarks(requested => requested == side ? database : other, marks.Key, _receiptName, _time).Generations;
        var evidence = side == RecordSide.Src
            ? new InstanceClaimEvidence(store, peer, generations)
            : new InstanceClaimEvidence(peer, store, generations);
        return (evidence, side);
    }

    private void StartDriver(Wiring wiring, string[] names, CancellationToken token)
    {
        _driver = new StageDriver(
            new StageDriverServices(
                wiring.Store,
                wiring.StateScripts,
                wiring.Names,
                wiring.Sequence,
                new PreflightChecker(wiring.Topology, Setup.State, _time),
                _ledger,
                _adverts!,
                Setup.Facts,
                wiring.Claim ?? throw new InvalidOperationException("The key move claim has no connection."),
                wiring.Data,
                MoverDrain ?? new InventoryMoverStatus(wiring.Inventory, _time, Setup.MoverFinishedPass ?? wiring.Passes.FinishedAfterAckAsync, Setup.State.ReplicaLagMax, Setup.MoverFinishedPass is null ? wiring.Passes.EvidenceAsync : null),
                g => _leases[g].HoldsLease,
                Monitor,
                _ownScope,
                Setup.Alert,
                g => _leases[g].Fence,
                wiring.Upkeep,
                wiring.Retire,
                wiring.Instance ? null : wiring.Sweeper,
                LeaderDryRun,
                wiring.DoneSweep.CompleteAsync,
                group => [.. Setup.Caches.Where(cache => cache.Group == group).Select(cache => cache.SourceLayoutValidation).OfType<string>()],
                group => Setup.Caches.Any(cache => cache.Group == group && cache.Kind == KeyMoveKind.Set),
                wiring.Sets,
                wiring.Pause,
                _instanceRun?.Streams,
                wiring.Gates,
                Groups,
                wiring.Replicas,
                wiring.Evidence,
                g => _leases[g].Term),
            Setup.Driver,
            Setup.State,
            new FlagViews(Setup.Driver, _time),
            new ViewStability(_time),
            _time)
        {
            Stepped = Setup.DriverStepped,
        };
        _driver.Start(names, token);
    }

    private KeyMoveRuntime RuntimeOf(Wiring w) =>
        new(w.Store, new StageCommands(w.Store, w.StateScripts, w.Names, w.Sets, OnInstances, ReplicaCommandsOf(w)), w.Data, w.Clear, w.Sweep, w.Removal, w.Recovery, _driver);

    // Only an instance move keeps replica modes.
    private ReplicaCommandParts? ReplicaCommandsOf(Wiring w) => w is { Replicas: { } modes, MirrorClaim: { } claim }
        ? ReplicaCommandsOf(modes, claim)
        : null;

    private ReplicaCommandParts ReplicaCommandsOf(ReplicaRules modes, Func<string, CancellationToken, Task<ClaimValue?>> claim) =>
        new(modes, claim, [.. Setup.Groups.Where(g => g.InstanceMove).Select(g => g.Name)], Setup.Caches, Setup.Alert);

    // The connector replaces its connection after a failure and on a forced reconnect, and disposes the old one: the services are rebuilt over the new one, keeping the leases and their tokens.
    private async Task RunRewireAsync(string[] names, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                await Task.Delay(RewireCheckInterval, _time, cancellationToken).ConfigureAwait(false);
                try
                {
                    await RewireAloneAsync(CheckWiringAsync, names, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // The connection is not up yet, or the services could not start over it; the next check looks again.
                    Setup.Alert?.Invoke(new KeyMoveAlert(string.Empty, "rewire_failed", ex.Message));
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Stopped.
        }
    }

    private async Task CheckWiringAsync(string[] names, CancellationToken cancellationToken)
    {
        await _connector!.ConnectAsync(cancellationToken).ConfigureAwait(false);
        if (!ReferenceEquals(_connector.Database.Multiplexer, _wiring!.Mux))
        {
            await RewireAsync(names, cancellationToken).ConfigureAwait(false);
        }

        await FollowEvidenceAsync(names, cancellationToken).ConfigureAwait(false);
    }

    // Two changes at once would each start a leader, and the first of the two would never be stopped.
    private async Task RewireAloneAsync(Func<string[], CancellationToken, Task> change, string[] names, CancellationToken cancellationToken)
    {
        await _rewiring.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await change(names, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _rewiring.Release();
        }
    }

    private async Task RewireAsync(string[] names, CancellationToken cancellationToken)
    {
        var wiring = await WireAsync(cancellationToken).ConfigureAwait(false);
        var previous = _wiring;

        // The leader keeps what its pause saw and its open probes; the new connection changes neither. A new mode does: what the pause saw is no generation of that mode.
        var kept = previous?.Evidence.Simple == wiring.Evidence.Simple ? previous.Pause : null;
        try
        {
            if (_driver is not null)
            {
                await _driver.StopAsync().ConfigureAwait(false);
            }

            if (kept is not null)
            {
                wiring.Pause?.TakeOver(kept);
            }

            _reader.Attach(wiring.Monitored);
            foreach (var lease in _leases.Values)
            {
                lease.Rebind(wiring.StateScripts);
            }

            if (_driver is not null)
            {
                StartDriver(wiring, names, cancellationToken);
            }

            Runtime = RuntimeOf(wiring);
            _wiring = wiring;
        }
        catch
        {
            if (wiring.Pause is { } next)
            {
                kept?.TakeOver(next);
            }

            await CloseClaimConnectionAsync(wiring.ClaimConnection).ConfigureAwait(false);
            throw;
        }

        await ReplaceTickerAsync(wiring).ConfigureAwait(false);
        if (kept is null && previous?.Pause is { } left)
        {
            await left.DisposeAsync().ConfigureAwait(false);
        }

        await CloseClaimConnectionAsync(previous?.ClaimConnection).ConfigureAwait(false);
    }

    // Its own loop, so a slow server delays this check and nothing else.
    private async Task RunClockSkewAsync(ClockSkewCheck skew, CancellationToken cancellationToken)
    {
        try
        {
            // A fixed cadence: a round that runs long does not push the next one back.
            using var timer = new PeriodicTimer(Setup.State.ClockSkewInterval, _time);
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                try
                {
                    var wiring = _wiring!;
                    await skew.RunAsync(ClockSkewCheck.Connected(wiring.Mux.GetServers()), Setup.ClockRead ?? wiring.Topology.ClockAsync, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    skew.Fail($"the clocks could not be checked: {ex.Message}");
                }
            }
        }
        catch (OperationCanceledException)
        {
            // The node is stopping.
        }
    }

    // Read the flag every 2 s from preparing through copied, and for listed groups waiting in off or unknown. Read done or unlisted groups every minute.
    private bool IsActive(string group)
    {
        var rules = Monitor.RulesFor(group);
        if (!rules.Relevant)
        {
            return false;
        }

        var stage = rules.Acting?.State;
        return stage is KeyMoveStates.Preparing or KeyMoveStates.Switching or KeyMoveStates.Copying or KeyMoveStates.Copied || (stage is null or KeyMoveStates.Off && Setup.Groups.Any(g => g.Name == group && g.Listed));
    }

    private bool OnInstances(string group) => Setup.Groups.Any(g => g.InstanceMove && g.Name == group);

    private async Task<IReadOnlyList<NodeAdvert>?> AdvertsAsync(CancellationToken cancellationToken) =>
        _adverts is { } adverts ? await adverts.ReadAsync(cancellationToken).ConfigureAwait(false) : null;

    // Before acknowledging off after the abandon from done to off, a node recycles its data connections once for that identity and advertises rc.
    private bool BeforeAck(string group, ActedState acting)
    {
        if (Setup.BeforeAck is { } hook && !hook(group, acting))
        {
            return false;
        }

        var current = Monitor.CurrentState(group);

        if (current is not { State: KeyMoveStates.Off, Durable: true } state || state.Field(StateFields.ColdStart).Length == 0)
        {
            return true;
        }

        if (!_recycled.TryGetValue(group, out var ep) || ep != state.Ep)
        {
            _recycle();
            _recycled[group] = state.Ep;
        }

        return true;
    }

    private async Task RunLeasesAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                try
                {
                    await SampleNodeListAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // A missed sample restarts the force init windows.
                    ResetForceWindows();
                }

                foreach (var (group, lease) in _leases)
                {
                    try
                    {
                        // A group the node has no reason to lead holds no lease, so a group that is not key move writes nothing.
                        if (Monitor.RulesFor(group).Relevant)
                        {
                            await lease.TryHoldAsync().ConfigureAwait(false);
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        // The lease stays valid only for what the last renewal bought.
                    }
                }

                await Task.Delay(Setup.State.LeaseRenewInterval, _time, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            foreach (var lease in _leases.Values)
            {
                try
                {
                    await lease.ReleaseAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // The lease then lapses by its own lifetime; a failed release must not keep the node from stopping.
                    _ = ex;
                }
            }
        }
    }

    private async Task RunUpkeepAsync(string[] groups, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                await Task.Delay(Setup.State.UpkeepInterval, _time, cancellationToken).ConfigureAwait(false);
                foreach (var group in groups.Where(g => _leases[g].HoldsLease))
                {
                    try
                    {
                        await CheckUpkeepAsync(group, cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        Setup.Alert?.Invoke(new KeyMoveAlert(group, "upkeep_failed", ex.Message));
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Stopped.
        }
    }

    // The node stamps and reads the versions and anchors before serving through the library. The version loop retries after a failure.
    private async Task StampVersionsAsync(Wiring wiring, CancellationToken cancellationToken)
    {
        foreach (var group in Setup.Groups.Select(g => g.Name).Where(Versions.Covers))
        {
            try
            {
                await Versions.StampAsync(wiring.Database, wiring.Names, group, cancellationToken).ConfigureAwait(false);
                await Versions.ReadAsync(wiring.Database, wiring.Names, group, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _ambiguity.Raise(new KeyMoveAlert(group, "versions_failed", ex.Message));
            }
        }
    }

    // Every node reads the sets at the snapshot cadence after the read at start; the leader also records and prunes. A failed step is retried at the next one.
    private async Task RunVersionsAsync(string[] groups, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                var nextPoll = Task.Delay(Setup.State.PollInterval, _time, cancellationToken);
                Setup.VersionPollScheduled?.Invoke(nextPoll);
                await nextPoll.ConfigureAwait(false);
                foreach (var group in groups)
                {
                    try
                    {
                        await StepVersionsAsync(group, cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        _ambiguity.Raise(new KeyMoveAlert(group, "versions_failed", ex.Message));
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Stopped.
        }
    }

    private async Task CheckUpkeepAsync(string group, CancellationToken cancellationToken)
    {
        // The state as stored, since the snapshot of the monitor can be older than the one the upkeep repairs.
        if (await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is { } stored && !AllowsEvidence(stored))
        {
            return;
        }

        var wiring = _wiring!;
        await wiring.Upkeep.CheckOnceAsync(group, cancellationToken, _leases[group]).ConfigureAwait(false);

        // The stuck gates and the marker sweep are the in-place records of a key move.
        if (!wiring.Instance && await wiring.Store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is { } state)
        {
            var (reopened, stillClosed) = await wiring.Stuck.CheckAsync(group, state, cancellationToken).ConfigureAwait(false);
            foreach (var cache in stillClosed)
            {
                Setup.Alert?.Invoke(new KeyMoveAlert(group, "gate_stuck", cache));
            }

            foreach (var cache in reopened)
            {
                Setup.Alert?.Invoke(new KeyMoveAlert(group, "gate_reopened", cache));
            }

            var swept = await wiring.Sweeper.SweepAsync(group, state, SweepMode.Orphans, cancellationToken).ConfigureAwait(false);
            if (swept.DidWork)
            {
                Setup.Alert?.Invoke(new KeyMoveAlert(group, "marker_sweep", $"obsolete={swept.Obsolete};helped={swept.Helped};orphans={swept.Orphans}"));
            }
        }
    }

    private sealed record Wiring(
        IConnectionMultiplexer Mux,
        StateStore Store,
        MoveScripts StateScripts,
        MoveScripts ControlScripts,
        MoveKeyNames Names,
        MultiplexerTopology Topology,
        ITransitionSequence Sequence,
        ControlRecordReader Records,
        IControlUpkeep Upkeep,
        GroupDataOps Data,
        KeyInventory Inventory,
        StuckGateReopener Stuck,
        MarkerSweeper Sweeper,
        RetireGate Retire,
        StateRecovery Recovery,
        ClearCoordinator Clear,
        KeyMoveSweep Sweep,
        GroupRemoval Removal,
        IDatabase Control,
        MultiplexerScanUnits Units,
        MoverPasses Passes,
        IDatabase Database,
        MasterScanner Scanner,
        IMoveClaim? Claim,
        IConnectionMultiplexer? ClaimConnection,
        DoneSweep DoneSweep,
        ISetDrain Sets,
        IStateReader Monitored,
        InstanceMovePass? Pause,
        InstanceGateInputs? Gates,
        ReplicaRules? Replicas,
        Func<string, CancellationToken, Task<ClaimValue?>>? MirrorClaim,
        MoveMarks? Marks,
        WiredEvidence Evidence)
    {
        /// <summary>True when the node runs an instance move, whose upkeep is the instance upkeep alone.</summary>
        public bool Instance => Sequence is InstanceTransitionSequence;
    }
}
