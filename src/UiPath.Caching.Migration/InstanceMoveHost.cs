using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration;

/// <summary>The data plane of an instance move on this node: the witness, writer and breaker of its caches, each instance on connections of their own, and each group's transport.</summary>
internal sealed class InstanceMoveHost : IInstanceMoveRuntime, IInstanceKeyScan, IHostedService, IAsyncDisposable
{
    /// <summary>How long a read's catch-up reuses the last state read: the poll of a refused write's wait.</summary>
    internal static readonly TimeSpan ReadCatchUpReuse = TimeSpan.FromMilliseconds(50);

    private readonly KeyMoveNode _node;
    private readonly KeyMoveData _srcData;
    private readonly KeyMoveData _dstData;
    private readonly IReadOnlyDictionary<string, InstanceTransport> _transports;
    private readonly InstanceKeyScan _scan;
    private readonly Owned _owned;
    private readonly TimeProvider _time;
    private readonly ConcurrentDictionary<string, InstanceCommitCheck> _commits = new(StringComparer.Ordinal);

    private InstanceMoveHost(InstanceHostOptions options, KeyMoveNode node, MovePlacement placement, Parts parts, Connections effects, IReadOnlyDictionary<string, InstanceTransport> transports, Owned owned, TimeProvider time)
    {
        _time = time;
        Options = options;
        _node = node;
        _transports = transports;
        _owned = owned;
        _scan = parts.Scan;
        var changes = parts.EffectChanges;
        _srcData = new KeyMoveData(effects.Database(RecordSide.Src), parts.EffectScripts.Src, placement.Names(RecordSide.Src), () => changes.SourceCurrent, () => effects.Src.IsConnected);
        _dstData = new KeyMoveData(effects.Database(RecordSide.Dst), parts.EffectScripts.Dst, placement.Names(RecordSide.Dst), () => changes.DestinationCurrent, () => effects.Dst.IsConnected);
        Witness = parts.Reads;
        Breaker = parts.Breaker;
        Writer = new InstanceWriter(parts.Effects, parts.Breaker, InstanceWriter.FenceLife, parts.Wait, node.Setup.Alert);
        Fences = new InstanceFenceClock(time, node.Setup.State.TransitionWait);
        Promotion = new InstancePromotionOptions(InstanceWriter.FenceLife, InstancePromotionOptions.DefaultCaptureToSnapshotMax, changes);
        NodeParts = parts.Node;
    }

    public InstanceWitness Witness { get; }

    public InstanceWriter Writer { get; }

    public InstanceSourceBreaker Breaker { get; }

    public InstanceFenceClock Fences { get; }

    public InstancePromotionOptions Promotion { get; }

    public InstanceHostOptions Options { get; }

    /// <summary>What the node of this move runs on: the placement, views, connections and capabilities this host opened.</summary>
    public InstanceNodeParts NodeParts { get; }

    /// <summary>Opens the connections of both instances, probes them, and builds the parts; the router's own connector is the destination.</summary>
    public static async Task<InstanceMoveHost> OpenAsync(InstanceHostOptions options, KeyMoveNode node, IReadOnlyDictionary<string, InstanceListening> listening, TimeProvider time, CancellationToken cancellationToken)
    {
        var src = options.Move.Source;
        var dst = options.Destination;
        await src.ConnectAsync(cancellationToken).ConfigureAwait(false);
        await dst.ConnectAsync(cancellationToken).ConfigureAwait(false);
        var owned = new Owned();
        try
        {
            var configured = new MoveViews.ConfiguredPrefixes(string.Empty, options.DestinationPrefix);
            var views = owned.Add(await MoveViews.CreateAsync(options.Move, dst, configured, RedisReadFrom.Master, options.DestinationReadFrom, keyMoveConfigured: false, options.Logger, cancellationToken).ConfigureAwait(false));

            // Before the probes, so a refused configuration costs no round trip.
            RefuseUntaggedCluster(src, views.SourcePrefix, RecordSide.Src);
            RefuseUntaggedCluster(dst, views.DestinationPrefix, RecordSide.Dst);
            var barriers = owned.Add(await SideConnections.OpenAsync(src, dst, node.Setup.State, views.SourcePrefix, views.DestinationPrefix, cancellationToken).ConfigureAwait(false));
            barriers.Attach(views.Changes);
            var prefix = node.Setup.LibraryPrefix;
            await node.SettleEvidenceAsync(barriers, cancellationToken).ConfigureAwait(false);
            var generations = new EvidenceGenerations(barriers.Generations(), node.MarksOn(barriers), node.Evidence);

            // Only the source's slot probe runs inside its connector prefix. A destination probed outside it before, so probing it inside
            // could change its record names under a move already running. A source with an untagged prefix could not move before.
            // Only the start asks a side that shows no replica, listed or hidden, on the move's own connection: a later probe runs during traffic.
            Task<CapabilitySnapshot> ReadCapabilitiesAsync(SideConnections? unlistedWaits, CancellationToken token) => CapabilitySnapshot.ReadAsync(
                generations,
                (side, ct) => SideProbe.ProbeConnectorAsync(side == RecordSide.Src ? src : dst, prefix, prefix + "*", side == RecordSide.Src ? views.SourcePrefix : string.Empty, unlistedWaits is null ? null : new UnlistedWait(unlistedWaits.Barrier(side), node.Setup.ReplicaProbeWait), time, ct),
                token);
            var probed = await ReadCapabilitiesAsync(barriers, cancellationToken).ConfigureAwait(false);
            var srcCaps = probed.Source;
            var dstCaps = probed.Destination;
            var placement = new MovePlacement(views, options.App, prefix, srcCaps, dstCaps, IsCluster(dst), IsCluster(src)) { Evidence = generations };
            RefuseSplitSourceControl(placement.Names(RecordSide.Src));
            var reads = owned.Add(await Connections.OpenPairAsync(src, dst, views, null, cancellationToken).ConfigureAwait(false));
            var effects = owned.Add(await Connections.OpenPairAsync(src, dst, views, node.Setup.State, cancellationToken).ConfigureAwait(false));
            var readScripts = SideScripts.On(reads, srcCaps, dstCaps);
            var effectScripts = SideScripts.On(effects, srcCaps, dstCaps);
            var effectChanges = owned.Add(new ConnectionChanges(Array.Empty<IConnectionMultiplexer>()));
            effectChanges.Watch(effects.Src, RecordSide.Src);
            effectChanges.Watch(effects.Dst, RecordSide.Dst);
            var rolls = new InstanceRollWatch();
            InstanceWitness WitnessOn(SideScripts scripts) => new(placement, scripts.Of, generations, time, rolls.Report, logger: options.Logger);
            var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions(), time, token => reads.Database(RecordSide.Src).PingAsync().WaitAsync(token), () => reads.Src.IsConnected);
            var transports = listening.ToDictionary(pair => pair.Key, pair => new InstanceTransport(options.DestinationTopics, pair.Value, options.SourceTopics), StringComparer.Ordinal);

            // The replica wait of a durable write goes on the connection that sent its effect.
            var wait = placement.DurableWait(new InstanceDurableWaitOptions(), time, effectScripts.Of, effectChanges);
            bool Claimed(string key, RedisType type) => InstanceKeyRegistration.ClaimedBySet(node.Setup.Caches, key) || InstanceKeyRegistration.ClaimedByCache(node.Setup.KeySpace, options.Move.Groups, key, type);
            var affixes = node.Setup.DataAffixes();
            var srcSide = new InstanceSide(views, RecordSide.Src, placement.Names(RecordSide.Src), srcCaps, affixes, options.Gates?.SourceMaintainer, Claimed, node.Setup.Composer, options.Gates?.ApplicationMaintainer);
            var dstSide = new InstanceSide(views, RecordSide.Dst, placement.Names(RecordSide.Dst), dstCaps, affixes, options.Gates?.DestinationMaintainer, Claimed, node.Setup.Composer);
            var sides = new InstanceMoverSides(
                srcSide,
                dstSide,
                (side, _) => Task.FromResult(Primaries(side == RecordSide.Src ? views.SourcePrefixed : views.Destination)),
                generations,
                views.Changes,
                rolls);
            var effectWitness = WitnessOn(effectScripts);
            var parts = new Parts(WitnessOn(readScripts), effectWitness, breaker, effectScripts, effectChanges, wait, new InstanceKeyScan(sides, node.Setup.KeySpace), new InstanceNodeParts(
                placement,
                views,
                barriers,
                generations,
                srcCaps,
                dstCaps,
                rolls,
                TopologyOf(barriers, RecordSide.Src, src, views.SourcePrefix, srcCaps, node.Setup.State, time),
                TopologyOf(barriers, RecordSide.Dst, dst, views.DestinationPrefix, dstCaps, node.Setup.State, time))
            {
                // The mover writes through the effect connections, as the caches' own writes do.
                Movers = new InstanceMoverParts(effectWitness, sides, effectChanges),
                ReadingTaken = wait.Observe,
                Gates = options.Gates is { } gates
                    ? GatesOf(options, gates, node.Setup.KeySpace, (views.SourcePrefix, views.DestinationPrefix), (srcSide, dstSide), probed, ct => ReadCapabilitiesAsync(unlistedWaits: null, ct), node.Setup.Caches, node.Setup.RoutedScanPatterns, node.Setup.Composer)
                    : null,
            });
            return new InstanceMoveHost(options, node, placement, parts, effects, transports, owned, time);
        }
        catch
        {
            await owned.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>The transport of a group of this move; null for any other group.</summary>
    public InstanceTransport? Transport(string group) => _transports.GetValueOrDefault(group);

    /// <summary>This runtime for a group of this move; null for any other group.</summary>
    public IInstanceMoveRuntime? For(string group) => _transports.ContainsKey(group) ? this : null;

    public StateRecord? State(string group) => _node.Monitor.FollowedState(group);

    public bool Unanswered(string group) => _node.Monitor.Unanswered(group);

    public InstanceAdmission? Admit(string group) => InstanceAdmission.Enter(_node.Gate, State, group);

    public InstanceAdmission? AdmitRead(string group) => InstanceAdmission.EnterRead(_node.Gate, State, group);

    public InstanceCommitCheck CommitCheck(string group) => _commits.GetOrAdd(group, name => new InstanceCommitCheck(_time, () => _node.Monitor.StateReads(name)));

    // A gate behind the adopted state needs no read, as the ack tick would move it there; a state read younger than the poll of a refused write's wait is reused.
    public async Task CatchUpAsync(string group, CancellationToken cancellationToken)
    {
        if (SwitchGate(group))
        {
            return;
        }

        await _node.Monitor.CatchUpAsync(group, ReadCatchUpReuse, cancellationToken).ConfigureAwait(false);
        SwitchGate(group);
    }

    // From the age of a pending state alone: the rules close at once when the node reads the records of a commit halfway, and that ends with the commit.
    public TimeSpan WriteWait(string group)
    {
        var left = _node.Setup.State.TransitionWait - (_node.Monitor.PendingFor(group) ?? TimeSpan.Zero);
        return left > TimeSpan.Zero ? left : TimeSpan.Zero;
    }

    // The control records are sampled by the driver of the move, which this node does not run yet.
    public bool ControlsAgree(string group, string id) => false;

    public KeyMoveData DataOf(RecordSide side) => side == RecordSide.Src ? _srcData : _dstData;

    public IAsyncEnumerable<string> KeysAsync(string group, string cacheId, RecordSide side, CancellationToken cancellationToken) => _scan.KeysAsync(group, cacheId, side, cancellationToken);

    // Open once built; the router stops it with the library stack.
    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => DisposeAsync().AsTask();

    public ValueTask DisposeAsync() => _owned.DisposeAsync();

    // A group's records sit on one master only under a hash-tagged prefix, so a clustered side without one is refused.
    internal static void RefuseUntaggedCluster(IRedisConnector connector, string prefix, RecordSide side)
    {
        if (IsCluster(connector) && !RedisHashTag.HasValidTag(prefix))
        {
            var name = side == RecordSide.Src ? "source" : "destination";
            throw new InvalidOperationException($"The {name} of an instance move is a cluster, and its key prefix '{prefix}' has no hash tag: every record of a group must sit on one master.");
        }
    }

    // A group checkpoint needs every Src control record in one slot, so a source that enforces slots needs a hash-tagged prefix.
    // A source that refuses scripts counts as one that enforces slots, since the probe cannot show otherwise.
    internal static void RefuseSplitSourceControl(MoveKeyNames names)
    {
        if (names.NeedsContractSlotIndex)
        {
            throw new InvalidOperationException($"The source of an instance move enforces hash slots, or refuses the scripts that would show it does not, and its key prefix '{names.ConnectorPrefix}' has no hash tag: a group checkpoint needs every source control record in one slot. Set a source prefix with a hash tag, such as '{{app}}:'.");
        }
    }

    // An unread generation pair leaves the capability generations unknown, so every gate that needs them refuses.
    internal static InstanceGateParts GatesOf(
        InstanceHostOptions options,
        InstanceHostGates gates,
        IGroupKeySpace keySpace,
        (string Source, string Destination) prefixes,
        (InstanceSide Source, InstanceSide Destination) sides,
        CapabilitySnapshot probed,
        Func<CancellationToken, Task<CapabilitySnapshot>> reprobe,
        IReadOnlyList<KeyMoveCache>? caches = null,
        IReadOnlyList<string>? routedPatterns = null,
        KeyComposer? composer = null)
    {
        var registered = caches ?? [];
        var sets = new SetCacheKeys(registered);
        var groups = options.Move.Groups;
        var streams = gates.Streams;
        var registration = new InstanceKeyRegistration(
            (key, type) => InstanceKeyRegistration.FinalDataOwner(keySpace, groups, key, type, sets),
            SetPatterns: SetPatternsOf(registered, composer),
            StreamPatterns: [streams.Composer.GlobOf(streams.Prefix)],
            NodeListKey: gates.NodeListKey,
            RouterRecords: gates.RouterRecords,
            DestinationOnlyRecords: gates.DestinationOnlyRecords,
            SourceMaintainer: gates.SourceMaintainer,
            DestinationMaintainer: gates.DestinationMaintainer,
            CacheClaims: (key, type) => InstanceKeyRegistration.ClaimedBySet(registered, key) || InstanceKeyRegistration.ClaimedByCache(keySpace, groups, key, type),
            CacheScanPatterns: [.. registered.SelectMany(cache => new[] { cache.StandardPattern, cache.InPlacePattern }), .. routedPatterns ?? []],
            StreamNamesOwned: () => streams.StreamsWritten,
            SetOwned: key => InstanceKeyRegistration.OwnedBySet(registered, key),
            ApplicationMaintainer: gates.ApplicationMaintainer,
            SetUnreadable: InstanceKeyRegistration.UnreadableSets(registered),
            FinalScanPatterns: [.. registered.Select(cache => cache.StandardPattern), .. routedPatterns ?? []],
            InPlaceLeftoverPatterns: InPlaceLeftoverPatternsOf(registered, groups),
            AcceptForeignKeys: gates.Settings.AcceptForeignKeys,
            RouterAckName: gates.RouterAckName,
            SetGroup: key => sets.DestinationGroupOf(keySpace, key),
            StreamGroup: streams.GroupOf);

        var broadcast = new InstanceMoveBroadcast(BroadcastOf(options.SourceTopics), BroadcastOf(options.DestinationTopics), gates.DestinationPubSubOptIn, options.DestinationClearsOnGap);
        return new InstanceGateParts(
            gates.SourceAdverts,
            sides.Source,
            sides.Destination,
            registration,
            gates.Settings,
            broadcast,
            KeySpacesValid: true,
            options.Move.ClockRegressionBound,
            probed,
            reprobe,
            groups,
            MaintainerOf(options, streams, prefixes),
            streams.OwnKeysOf,
            streams.Caches)
        {
            OwnNode = gates.OwnNode,
        };
    }

    // The in-place keys of a string or hash cache of the move may be left on the source; those of a set never are, as sets drain by their own gates.
    internal static InPlaceLeftoverPattern[] InPlaceLeftoverPatternsOf(IReadOnlyList<KeyMoveCache> caches, IReadOnlyList<string> groups) =>
        [.. caches.Where(cache => groups.Contains(cache.Group) && cache.Kind != KeyMoveKind.Set && cache.KindOf(MoveSide.InPlace) != KeyMoveKind.Set)
            .Select(cache => new InPlaceLeftoverPattern(cache.Name, cache.InPlacePattern, key => cache.ParseInPlace(key) is not null && cache.OwnsInPlace?.Invoke(key) != false))];

    // Where the data keys end with an affix, a registered set's keys end with one as well, so the sides take them for owned data. The inventory must tell them from data by the sets' own
    // key maps, as the sets they are; a layout that leads with the affix keeps them outside the owned prefix, where they were never read as data.
    internal static string[]? SetPatternsOf(IReadOnlyList<KeyMoveCache> caches, KeyComposer? composer) =>
        composer is { Placement: KeyPlacement.Suffix }
            ? [.. caches.Where(cache => cache.Kind == KeyMoveKind.Set).SelectMany(cache => new[] { cache.InPlacePattern, cache.StandardPattern }).Distinct(StringComparer.Ordinal)]
            : null;

    // The maintainer takes an explicit pattern as written, with the destination's prefix; every stream key of a group must match, so the first that fails is the one checked.
    internal static Func<string, InstanceMaintainerPatterns> MaintainerOf(InstanceHostOptions options, InstanceStreams streams, (string Source, string Destination) prefixes)
    {
        var destination = DestinationPatternOf(options, streams, prefixes.Destination);
        return group =>
        {
            var patterns = streams.KeysOf(group).Select(key => Patterns(key)).ToList();
            return patterns.Find(pattern => pattern.Check() is not null) ?? (patterns.Count > 0 ? patterns[0] : Patterns(string.Empty));
        };

        InstanceMaintainerPatterns Patterns(string key) => new(prefixes.Source, options.Move.SourceMaintainerSearchPattern, destination, streams.Prefix, key, streams.Composer);
    }

    // A Pub/Sub message sent while a listener is down never arrives. Only layered caches that clear on a monitored reconnect cover that gap; memory-only caches never clear.
    internal static bool ClearsOnGap(bool layered, bool memoryOnly, IMultilayerCacheOptions options, CacheOptions cache) =>
        layered && !memoryOnly && (options.ClearLocalOnReconnect ?? true) && (options.ConnectionMonitorEnabled ?? cache.ConnectionMonitorEnabled);

    internal static InstanceBroadcast BroadcastOf(ITopicProvider topics) => topics switch
    {
        RedisStreamsTopicProvider => InstanceBroadcast.Streams,
        RedisPubSubTopicProvider => InstanceBroadcast.PubSub,
        NullTopicProvider => InstanceBroadcast.Disabled,
        _ => InstanceBroadcast.Unknown,
    };

    // A written pattern outside the destination's prefix names no key of the destination, so it is empty and the check refuses.
    internal static string Unprefixed(string pattern, string prefix)
    {
        if (prefix.Length == 0)
        {
            return pattern;
        }

        // A written pattern is a glob, so it names the prefix escaped.
        var escaped = KeyComposer.EscapeGlob(prefix);
        return pattern.StartsWith(escaped, StringComparison.Ordinal) ? pattern[escaped.Length..] : string.Empty;
    }

    // The maintainer takes a written pattern with the destination's prefix, a derived one as the key strategy gives it, and none (no maintainer serves the destination) as the stream namespace itself, escaped so a namespace with glob characters names only itself.
    private static string DestinationPatternOf(InstanceHostOptions options, InstanceStreams streams, string destinationPrefix) => options.DestinationStreamPattern switch
    {
        null => streams.Composer.GlobOf(streams.Prefix),
        { } derived when options.DestinationStreamPatternDerived => derived,
        { } written => Unprefixed(written, destinationPrefix),
    };

    private static bool IsCluster(IRedisConnector connector) =>
        connector.Database.Multiplexer.GetServers().Any(server => server.ServerType == ServerType.Cluster);

    // The probe opens its own channel per primary from the connector's configuration, so a connector with a credential callback keeps it.
    private static MultiplexerTopology TopologyOf(SideConnections barriers, RecordSide side, IRedisConnector connector, string prefix, SideCapabilities caps, KeyMoveStateOptions state, TimeProvider time) => new(
        barriers.Barrier(side).Multiplexer,
        prefix,
        true,
        caps.Version,
        state.For(side).ExpectedReplicasPerMaster,
        barrierWait: state.BarrierWait,
        time: time,
        configurationFactory: cancellationToken => new ValueTask<ConfigurationOptions>(SideConnections.ConfigurationOfAsync(connector, cancellationToken)));

    private static IReadOnlyList<IServer> Primaries(IDatabase view) => [.. ClusterServers.Nodes(view.Multiplexer.GetServers()).Where(server => !server.IsReplica)];

    private bool SwitchGate(string group) => _node.Monitor.RulesFor(group).Acting is { } acting && _node.Gate.Switch(group, acting.Ep, acting.Id);

    private sealed record Parts(
        InstanceWitness Reads,
        InstanceWitness Effects,
        InstanceSourceBreaker Breaker,
        SideScripts EffectScripts,
        ConnectionChanges EffectChanges,
        InstanceDurableWait Wait,
        InstanceKeyScan Scan,
        InstanceNodeParts Node);

    // The scripts of one connection pair, built once per side.
    private sealed record SideScripts(MoveScripts Src, MoveScripts Dst)
    {
        public static SideScripts On(Connections on, SideCapabilities srcCaps, SideCapabilities dstCaps) => new(
            srcCaps.MoveScriptsOn(on.Database(RecordSide.Src), SideCapabilities.Label(RecordSide.Src)),
            dstCaps.MoveScriptsOn(on.Database(RecordSide.Dst), SideCapabilities.Label(RecordSide.Dst)));

        public MoveScripts Of(RecordSide side) => side == RecordSide.Src ? Src : Dst;
    }

    // A multiplexer per instance, apart from the cache's own; each database carries its connector's prefix.
    private sealed class Connections(IConnectionMultiplexer src, IConnectionMultiplexer dst, int srcDatabase, int dstDatabase, MoveViews views) : IAsyncDisposable
    {
        private readonly IDatabase _srcDatabase = SideConnections.Prefixed(src.GetDatabase(srcDatabase), views.SourcePrefix);
        private readonly IDatabase _dstDatabase = SideConnections.Prefixed(dst.GetDatabase(dstDatabase), views.DestinationPrefix);

        public IConnectionMultiplexer Src => src;

        public IConnectionMultiplexer Dst => dst;

        /// <summary>Opens both instances; <paramref name="barrier"/> is null for the reads, which keep the connector's timeouts, and set for the effects, whose replica WAIT needs a longer timeout.</summary>
        public static async Task<Connections> OpenPairAsync(IRedisConnector source, IRedisConnector destination, MoveViews views, KeyMoveStateOptions? barrier, CancellationToken cancellationToken)
        {
            var srcMux = await ConnectAsync(source, barrier, cancellationToken).ConfigureAwait(false);
            try
            {
                var dstMux = await ConnectAsync(destination, barrier, cancellationToken).ConfigureAwait(false);
                return new Connections(srcMux, dstMux, source.Database.Database, destination.Database.Database, views);
            }
            catch
            {
                await srcMux.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }

        public IDatabase Database(RecordSide side) => side == RecordSide.Src ? _srcDatabase : _dstDatabase;

        public async ValueTask DisposeAsync()
        {
            await src.DisposeAsync().ConfigureAwait(false);
            await dst.DisposeAsync().ConfigureAwait(false);
        }

        private static async Task<IConnectionMultiplexer> ConnectAsync(IRedisConnector connector, KeyMoveStateOptions? barrier, CancellationToken cancellationToken)
        {
            if (barrier is not null)
            {
                return await SideConnections.ConnectAsync(connector, barrier, cancellationToken).ConfigureAwait(false);
            }

            var configuration = await SideConnections.ConfigurationOfAsync(connector, cancellationToken).ConfigureAwait(false);
            return await SideConnections.AwaitAsync(ConnectionMultiplexer.ConnectAsync(configuration), cancellationToken).ConfigureAwait(false);
        }
    }

    // What the host opened, disposed in reverse order.
    private sealed class Owned : IAsyncDisposable
    {
        private readonly List<object> _items = [];

        public T Add<T>(T item)
            where T : class
        {
            _items.Add(item);
            return item;
        }

        public async ValueTask DisposeAsync()
        {
            for (var index = _items.Count - 1; index >= 0; index--)
            {
                if (_items[index] is IAsyncDisposable asynchronous)
                {
                    await asynchronous.DisposeAsync().ConfigureAwait(false);
                }
                else if (_items[index] is IDisposable disposable)
                {
                    disposable.Dispose();
                }
            }

            _items.Clear();
        }
    }
}
