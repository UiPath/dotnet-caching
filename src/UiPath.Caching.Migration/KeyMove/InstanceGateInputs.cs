using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

// Each side reads with its own connections, adverts and inventory; the sides of a group are built once per source connection and capability probe, and keep their flag and membership history.
/// <summary>The gate input of an instance move group for one leader pass.</summary>
internal sealed class InstanceGateInputs(InstanceGateParts gates, InstanceNodeParts node, InstanceGateReaders readers, StageDriverOptions options, KeyMoveStateOptions state, TimeProvider time, IScanPace? pace = null)
{
    private static readonly TimeSpan ScanRetryDelay = TimeSpan.FromSeconds(1);
    private readonly ConcurrentDictionary<string, Sides> _sides = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _probing = new(1, 1);
    private readonly SideViewStability _views = new(time, options.AdvertFresh);
    private readonly FlagViews _srcFlags = new(options, time);
    private readonly FlagViews _dstFlags = new(options, time);
    private CapabilitySnapshot _capabilities = gates.Capabilities;

    /// <summary>The move's record of the allowed keys on both instances.</summary>
    public IInstanceAllowedKeyRecords AllowedRecords { get; } = new InstanceAllowedKeyRecords(node.Placement);

    /// <summary>The gate input of the group whose leader pass read <paramref name="start"/>.</summary>
    public async Task<InstanceMoveGateInput> ForAsync(StepInput start, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(start);
        var capabilities = await CapabilitiesAsync(cancellationToken).ConfigureAwait(false);
        var group = start.Group;

        // Only a fresh start reads this node's allowed-key lists; a move that holds a record carries the keys its start stored, whatever this node's settings say.
        var fresh = start.State.State == KeyMoveStates.Off;
        var source = node.Views.Raw(RecordSide.Src);
        var sides = _sides.AddOrUpdate(
            group,
            g => Build(g, source, capabilities),
            (g, built) => ReferenceEquals(built.Connection, source.Multiplexer) && ReferenceEquals(built.Capabilities, capabilities) ? built : Build(g, source, capabilities) with { Changed = time.GetTimestamp() });
        return new InstanceMoveGateInput(
            start,
            sides.Src,
            sides.Dst,
            [group],
            [.. gates.Groups.Where(other => other != group)],
            RequirementsOf(group),
            gates.Broadcast,
            gates.Maintainer(group),
            gates.KeySpacesValid,
            Acknowledged(start.Advertised, group, start.State, options.AdvertFresh),
            time)
        {
            Settings = gates.Settings,
            OtherCaches = OtherCachesOf(group),
            OwnNode = gates.OwnNode,
            DestinationBarrierAllowsAdmin = AllowsAdmin(node.Connections.Barrier(RecordSide.Dst).Multiplexer),
            AllowedKeyRefusal = fresh ? AllowedKeyRefusalOf(gates) ?? PrefixFleetRefusal(gates.Settings, group, start.Fresh) : null,
            LeftoverFleetRefusal = fresh ? LeftoverFleetRefusalOf(gates.Settings, start.Fresh) : null,
            CompareLeftoverCaps = fresh,
            ApprovedAllowedKeys = fresh ? InstanceAllowedKeys.Encode(gates.Settings, gates.Source, gates.Destination) : null,
            AllowedRecords = AllowedRecords,
            SourceControlSplit = SplitsControl(node.Placement.Names(RecordSide.Src), capabilities.Source),
            DestinationClockRegressionBound = gates.ClockRegressionBound,
            ReadPlainWritesDrained = ct => PlainWritesDrainedAsync(group, ct),
            ReadCanary = readers.ReadCanary,
            ReplicaModes = readers.ReplicaModes,
        };
    }

    /// <summary>The groups of the move that go before the group.</summary>
    public IEnumerable<string> EarlierGroupsOf(string group) => InstanceMoveGates.EarlierGroups(gates.Groups, group);

    /// <summary>What the gates need to know about the caches of the group.</summary>
    public IReadOnlyList<InstanceMoveCacheRequirements> RequirementsOf(string group) =>
        [.. readers.Caches.Where(cache => cache.Group == group).Select(cache => Requirements(cache, gates.StreamCaches.Contains(cache.Name)))];

    /// <summary>The names of the caches of the other groups of the move.</summary>
    public IReadOnlySet<string> OtherCachesOf(string group) =>
        readers.Caches.Where(cache => cache.Group != group && gates.Groups.Contains(cache.Group)).Select(cache => cache.Name).ToHashSet(StringComparer.Ordinal);

    /// <summary>Reads the source adverts on a leader pass and feeds the source stability tracker, so the time a view has been stable counts from when the leader first saw it and not from the first pass that reaches a gate. The read is one more of a node list per pass, and its adverts go to the planner; null when the read failed.</summary>
    public Task<IReadOnlyList<NodeAdvert>?> ObserveSourceAsync(string group, CancellationToken cancellationToken) =>
        _views.ObserveSourceAsync(group, gates.SourceAdverts, cancellationToken);

    /// <summary>Observes the destination adverts the pass read, and returns how long that view has stayed the same.</summary>
    public TimeSpan ObserveDestination(string group, IReadOnlyList<NodeAdvert> destination) => _views.ObserveDestination(group, destination);

    /// <summary>Starts both sides' stability over, as the driver's own does when this node stops leading the group or cannot read the node list.</summary>
    public void ForgetViews(string group) => _views.Forget(group);

    // No plain write of the state is in flight once every node is fresh and acknowledges it, or, while it is pending, its committed predecessor:
    // a node acknowledges only a durable identity, and only after the writes of older identities drained. A node that awaits the pending one drained its plain writes too.
    internal static bool Acknowledged(IReadOnlyList<NodeAdvert> advertised, string group, StateRecord? state, TimeSpan fresh)
    {
        if (state is null || advertised.Count == 0)
        {
            return false;
        }

        var prior = state.Durable ? null : InstanceGateApproval.PreviousState(state);
        return advertised.All(advert => advert.Age >= TimeSpan.Zero && advert.Age <= fresh &&
            (advert.Follows(group, state) || (prior is not null && advert.Acknowledges(group, prior))));
    }

    /// <summary>The start failure for the first allowed key, source list first, that a cache could own or scan or that is a library name, then for the first such key prefix; null when there is none.</summary>
    internal static GateFailure? AllowedKeyRefusalOf(InstanceGateParts gates)
    {
        foreach (var (label, keys, side) in new[] { ("src", gates.Settings.AllowedSourceKeys, gates.Source), ("dst", gates.Settings.AllowedDestinationKeys, gates.Destination) })
        {
            foreach (var key in keys ?? [])
            {
                if (gates.Registration.AllowedKeyRefusal(side, key) is { } why)
                {
                    return new GateFailure(KeyMoveGateIds.StartAllowedKey, $"{label}:{why}:{key}");
                }
            }
        }

        foreach (var (label, side) in new[] { ("src", gates.Source), ("dst", gates.Destination) })
        {
            foreach (var prefix in gates.Settings.AllowedKeyPrefixes ?? [])
            {
                if (gates.Registration.AllowedPrefixRefusal(side, prefix) is { } why)
                {
                    return new GateFailure(KeyMoveGateIds.StartAllowedKey, $"{label}:prefix_{why}:{prefix}");
                }
            }
        }

        return null;
    }

    /// <summary>What the gates need to know about a cache of the group.</summary>
    internal static InstanceMoveCacheRequirements Requirements(KeyMoveCache cache, bool streams) => new(
        cache.Name,
        cache.Durable,
        cache.NoOrigin,
        cache.AtMostOnce,
        cache.HardExpiry,
        Sets: cache.Kind == KeyMoveKind.Set,
        Streams: streams,
        MaxHashFields: cache.Kind == KeyMoveKind.Hash ? cache.MaxHashFields ?? InstancePromotionOptions.DefaultMaxHashFields : 0,
        AcceptRefill: cache.AcceptRefill);

    /// <summary>The start failure when a fresh node, an older one included, advertises other factory cache prefixes than this node's.</summary>
    internal static GateFailure? PrefixFleetRefusal(InstanceMoveGateSettings settings, string group, IReadOnlyList<NodeAdvert> fresh)
    {
        var expected = NodeAdvert.FactoryCachePrefixId(settings.AllowedKeyPrefixes);
        var differing = string.Join(',', fresh.Where(advert => advert.FactoryCachePrefixIdOf(group) != expected).Select(advert => advert.Node));
        return differing.Length == 0 ? null : new GateFailure(KeyMoveGateIds.StartAllowedKey, $"prefix_fleet:{differing}");
    }

    /// <summary>The start failure when a fresh node advertises other leftover caps than this node's: a node that tolerates nothing, an older build that cannot advertise caps included, advertises none, so the fleet agrees only when every node does the same. The reason lists the distinct values with the number of nodes behind each, and no node name.</summary>
    internal static GateFailure? LeftoverFleetRefusalOf(InstanceMoveGateSettings settings, IReadOnlyList<NodeAdvert> fresh)
    {
        var expected = settings.AdvertisedLeftoverCaps;
        if (fresh.All(advert => advert.LeftoverCaps == expected))
        {
            return null;
        }

        var counts = fresh.GroupBy(advert => advert.LeftoverCaps ?? NodeAdvert.NoLeftoverCaps).ToDictionary(group => group.Key, group => group.Count(), StringComparer.Ordinal);
        counts.TryAdd(expected ?? NodeAdvert.NoLeftoverCaps, 0);
        var values = string.Join('|', counts.OrderBy(entry => entry.Key, StringComparer.Ordinal).Select(entry => entry.Value == 0 ? entry.Key : string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{entry.Key}*{entry.Value}")));
        return new GateFailure(KeyMoveGateIds.InstanceFleet, $"leftover_caps_differ:{values}");
    }

    /// <summary>The keys the settings allow, for the dry run, which runs before any record holds them; null when the start gate would refuse the list, so an invalid list never takes a cache-owned key out of the estimate.</summary>
    internal static InstanceAllowedKeys? AllowedKeysForDryRun(InstanceGateParts gates) =>
        AllowedKeyRefusalOf(gates) is null ? InstanceAllowedKeys.FromSettings(gates.Settings, gates.Source, gates.Destination) : null;

    /// <summary>The prefixes a start inventory leaves out: none while the start refuses one.</summary>
    internal static KeyPrefixSet AllowedPrefixesBeforeStart(InstanceGateParts gates) =>
        gates.Settings.AllowedKeyPrefixes is { Count: > 0 } prefixes && AllowedKeyRefusalOf(gates) is null ? InstanceAllowedKeys.PrefixesOf(prefixes) : KeyPrefixSet.Empty;

    internal static bool AllowsAdmin(IConnectionMultiplexer connection) => ConfigurationOptions.Parse(connection.Configuration).AllowAdmin;

    // The host placed the source's records for the capabilities it probed at start. A source that enforces slots since needs them in one slot,
    // so a prefix without a valid hash tag no longer fits. A malformed tag, as in 'app{}:', counts as none.
    internal static bool SplitsControl(MoveKeyNames names, SideCapabilities capabilities) =>
        capabilities.SlotEnforced && !RedisHashTag.HasValidTag(names.ConnectorPrefix);

    /// <summary>The gate inventories in flight for the group, finished or not, for tests.</summary>
    internal Task InventoryFlights(string group) =>
        _sides.TryGetValue(group, out var sides) ? Task.WhenAll(Flight(sides.Src), Flight(sides.Dst)) : Task.CompletedTask;

    /// <summary>The span of both sides' scans together: from the first begin to the last end, open while either runs, changed when the sides were rebuilt or either scan's servers changed.</summary>
    internal ScanSpan? StartSpan(string group)
    {
        if (!_sides.TryGetValue(group, out var sides) || sides.Src.InventorySpan?.Invoke() is not { } src || sides.Dst.InventorySpan?.Invoke() is not { } dst)
        {
            return null;
        }

        return new ScanSpan(Math.Min(src.Began, dst.Began), src.Ended is { } srcEnded && dst.Ended is { } dstEnded ? Math.Max(srcEnded, dstEnded) : null, Latest(Latest(sides.Changed, src.Changed), dst.Changed));
    }

    private static long? Latest(long? first, long? second) => first is { } a && second is { } b ? Math.Max(a, b) : first ?? second;

    private static Task Flight(InstanceMoveGateSide side) => side.InventoryFlight?.Invoke() ?? Task.CompletedTask;

    // A primary change since the last probe can change what a side supports, so both sides are probed again before a gate reads them.
    private async Task<CapabilitySnapshot> CapabilitiesAsync(CancellationToken cancellationToken)
    {
        var current = await node.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false);
        var known = Volatile.Read(ref _capabilities);
        if (current is null || current == known.Generations)
        {
            return known;
        }

        await _probing.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_capabilities.Generations == current)
            {
                return _capabilities;
            }

            var probed = await gates.Reprobe(cancellationToken).ConfigureAwait(false);
            Volatile.Write(ref _capabilities, probed);
            return probed;
        }
        catch (Exception ex) when (SideProbe.Unanswered(ex))
        {
            // No answer: what is known belongs to another generation, which every gate refuses, and the next pass asks again.
            return _capabilities;
        }
        finally
        {
            _probing.Release();
        }
    }

    private async Task<bool> PlainWritesDrainedAsync(string group, CancellationToken cancellationToken)
    {
        var stored = await readers.DestinationState.ReadAsync(group, cancellationToken).ConfigureAwait(false);

        // The read is one more sample of the destination's node list: a node that joined and left in between is not a view that stayed the same.
        IReadOnlyList<NodeAdvert> adverts;
        try
        {
            adverts = await readers.DestinationAdverts.ReadAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            _views.Forgetter(RecordSide.Dst)(group);
            throw;
        }

        _views.ObserveDestination(group, adverts);
        return Acknowledged(adverts, group, stored, options.AdvertFresh);
    }

    private Sides Build(string group, IDatabase source, CapabilitySnapshot capabilities) =>
        new(source.Multiplexer, capabilities, Side(RecordSide.Src, group, source, capabilities), Side(RecordSide.Dst, group, node.Views.Raw(RecordSide.Dst), capabilities));

    private InstanceMoveGateSide Side(RecordSide side, string group, IDatabase raw, CapabilitySnapshot capabilities)
    {
        var source = side == RecordSide.Src;
        var topology = source ? node.SourceTopology : node.DestinationTopology;
        var scanner = new MasterScanner(raw.Multiplexer.GetServers, topology, raw.Database, string.Empty, time, ScanRetryDelay, pace: pace);
        var durable = readers.Caches.Any(cache => cache.Group == group && cache.Durable);
        var hashCap = readers.Caches.Where(cache => cache.Group == group).Select(cache => Requirements(cache, streams: false)).DefaultIfEmpty().Max(requirements => requirements?.MaxHashFields ?? 0);
        return InstanceMoveGateSide.FromReaders(
            side,
            source ? readers.SourceClaim : readers.DestinationClaim,
            source ? new PerReadState(readers.SourceState) : readers.DestinationState,
            source ? gates.SourceAdverts : readers.DestinationAdverts,
            _views.Observer(side),
            new InstanceInventoryReader(scanner, source ? gates.Source : gates.Destination, raw, gates.Registration, time, hashCap: hashCap, allowedKeys: source ? gates.Settings.AllowedSourceKeys : gates.Settings.AllowedDestinationKeys, allowedPrefixes: AllowedPrefixesBeforeStart(gates), marks: node.Placement.Marks),
            node.Generations,
            new PreflightChecker(topology, state.For(side), time, node.Placement.Marks),
            capabilities.Of(side),
            capabilities.GenerationOf(side),
            primaryOnly: true,
            node.Connections.Barrier(side).Multiplexer,
            source ? [] : gates.ReceivingStreams(group),
            durable ? cancellationToken => readers.WaitProof(group, side, cancellationToken) : null,
            options,
            source ? _srcFlags : _dstFlags,
            _views.Forgetter(side),
            readers.StartWait is { } start ? (generation, cancellationToken) => start(group, side, generation, cancellationToken) : null);
    }

    // The sides of a group over one source connection and one capability probe; Changed is when they replaced the sides of another.
    private sealed record Sides(IConnectionMultiplexer Connection, CapabilitySnapshot Capabilities, InstanceMoveGateSide Src, InstanceMoveGateSide Dst, long? Changed = null);

    // The source's reader is resolved on each call, so a view replaced over the same connection is followed.
    private sealed class PerReadState(Func<IStateReader> resolve) : IStateReader
    {
        public Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken) => resolve().ReadAsync(group, cancellationToken);

        public Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken) => resolve().ProbeAsync(group, cancellationToken);

        public Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken) => resolve().SampleAsync(group, cancellationToken);
    }
}
