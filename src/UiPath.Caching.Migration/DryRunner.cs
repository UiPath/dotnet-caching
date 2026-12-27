using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The mover's scan with every step that writes taken out: reads the keys of a group and reports what a move would do with them; on the standard side it only sorts the keys by ownership.</summary>
internal sealed class DryRunner
{
    private const string DryUnit = AimdMoveRate.DryUnitPrefix;
    private const string PausedAlert = "dry_run_paused";
    private const string ReadFailedKind = ":read_failed";

    private readonly string _group;
    private readonly IKeyMovePlane _plane;
    private readonly IGroupKeySpace _space;
    private readonly IReadOnlyDictionary<string, IMoveTarget> _targets;
    private readonly IScanUnits _units;
    private readonly string _connectorPrefix;
    private readonly IMoveRate _rate;
    private readonly TimeProvider _time;
    private readonly MoverOptions _moverOptions;
    private readonly DryRunOptions _options;
    private readonly KeyMoveMoverOptions _rates;
    private readonly MoveSide _side;
    private readonly Action<KeyMoveAlert>? _alert;
    private readonly Action<KeyMoveAlert>? _holdAlert;
    private readonly bool _distinctKeys;
    private long _pauseWaits;
    private long _checkedWaits;
    private bool _stopOnFailedRead;
    private string? _paused;

    public DryRunner(string group, IKeyMovePlane plane, IGroupKeySpace space, IReadOnlyDictionary<string, IMoveTarget> targets, IScanUnits units, string connectorPrefix, IMoveRate rate, TimeProvider time, MoverOptions? moverOptions = null, DryRunOptions? options = null, KeyMoveMoverOptions? rates = null, MoveSide side = MoveSide.InPlace, Action<KeyMoveAlert>? alert = null, Action<KeyMoveAlert>? holdAlert = null, bool distinctKeys = false)
    {
        (_alert, _holdAlert) = (alert, holdAlert ?? alert);
        _distinctKeys = distinctKeys;
        _group = group ?? throw new ArgumentNullException(nameof(group));
        _plane = plane ?? throw new ArgumentNullException(nameof(plane));
        _space = space ?? throw new ArgumentNullException(nameof(space));
        _targets = targets ?? throw new ArgumentNullException(nameof(targets));
        _units = units ?? throw new ArgumentNullException(nameof(units));
        _connectorPrefix = connectorPrefix ?? throw new ArgumentNullException(nameof(connectorPrefix));
        _rate = rate ?? throw new ArgumentNullException(nameof(rate));
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _moverOptions = moverOptions ?? new MoverOptions();
        _options = options ?? new DryRunOptions();
        if (_options.DecodeCap < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "DecodeCap must be non-negative.");
        }

        if (_options.SampleEvery < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "SampleEvery must be at least 1.");
        }

        _rates = rates ?? new KeyMoveMoverOptions();
        _side = side;
    }

    public Task<DryRunReport> RunAsync(CancellationToken cancellationToken) => RunAsync(stopOnFailedRead: false, cancellationToken);

    /// <summary>Runs the scan; with <paramref name="stopOnFailedRead"/> a pause for a failed health read ends it with <see cref="DryRunPausedException"/> rather than a wait.</summary>
    public async Task<DryRunReport> RunAsync(bool stopOnFailedRead, CancellationToken cancellationToken)
    {
        _stopOnFailedRead = stopOnFailedRead;
        var data = await ConnectedDataAsync(cancellationToken).ConfigureAwait(false);
        var units = await _units.ListAsync(cancellationToken).ConfigureAwait(false);
        var versions = new VersionScan(_space, _group);
        await versions.ReadAsync(confirmDead: false, cancellationToken).ConfigureAwait(false);
        var run = await ScanGroupAsync(data, units, versions, cancellationToken).ConfigureAwait(false);
        if (run.Unconfirmed && versions.Ready)
        {
            await versions.ReadAsync(confirmDead: true, cancellationToken).ConfigureAwait(false);
            if (versions.Confirming)
            {
                var confirmed = await ScanGroupAsync(data, units, versions, cancellationToken).ConfigureAwait(false);
                if (await versions.IsCurrentAsync(cancellationToken).ConfigureAwait(false))
                {
                    run = confirmed;
                }
            }
        }

        run.Alerts.Emit(_alert);
        return new DryRunReport(run.Caches, units.Count, run.Scanned, _rates, _side, _distinctKeys);
    }

    // A key with no owner or several is counted here and is not looked at further.
    private static bool CountUnowned(IReadOnlyList<string> owners, Run run)
    {
        if (owners.Count == 1)
        {
            return false;
        }

        run.Of(owners.Count == 0 ? string.Empty : string.Join('+', owners)).Count(owners.Count == 0 ? DryRunClasses.ExpectedUnmapped : DryRunClasses.Ambiguous);
        return true;
    }

    // A 64-bit FNV-1a of the key name: the set only needs to tell names apart, and a clash of two names is as unlikely as it is harmless.
    private static ulong NameHash(string name)
    {
        var hash = 14695981039346656037UL;
        foreach (var c in name)
        {
            hash = unchecked((hash ^ c) * 1099511628211UL);
        }

        return hash;
    }

    // The replica the unit prefers reads the keys only while it can be read for its health and identity, as the mover scans it: one that refuses INFO and the script that stands in for it is left to the primary.
    private static async Task<IServer> ReadableScanServerAsync(ScanUnit unit, CancellationToken cancellationToken)
    {
        var server = unit.ScanServer;
        if (ReferenceEquals(server, unit.Primary))
        {
            return server;
        }

        try
        {
            await ServerInfo.RunIdAsync(server, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (RedisUtils.IsAdminModeRequired(ex) || RedisUtils.RefusesScript(ex))
        {
            return unit.Primary;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            // A failure that may pass is left to the scan, which starts again on the primary.
        }

        return server;
    }

    // Reads the replica's identity again: a refusal is thrown, for the unit to start again on the primary, and a failure that may pass is left to the scan.
    private static async Task EnsureReadableAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            await ServerInfo.RunIdAsync(server, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when ((ex is RedisException or TimeoutException) && !RedisUtils.IsAdminModeRequired(ex) && !RedisUtils.RefusesScript(ex))
        {
            // Not a refusal: the scan that follows fails on its own if the replica is really gone.
        }
    }

    private async Task<Run> ScanGroupAsync(KeyMoveData data, IReadOnlyList<ScanUnit> units, VersionScan versions, CancellationToken cancellationToken)
    {
        var space = versions.Space;
        var cacheIds = space.CacheIds(_group);
        var other = _side == MoveSide.InPlace ? MoveSide.Standard : MoveSide.InPlace;
        var source = KeyInventory.SourcePatterns(space, _group, _side, cacheIds);
        var destination = KeyInventory.DestinationPatterns(space, _group, _side, cacheIds);
        var patterns = new List<ScanPass> { new(source, _side, false) };
        if (destination.Count > 0)
        {
            patterns.Add(new ScanPass(destination, other, true));
        }

        var run = new Run(space, cacheIds);
        // A key is counted once across every unit of the scan: resharding can leave one on two primaries.
        var seen = _distinctKeys ? new SeenKeys() : null;
        foreach (var cacheId in cacheIds)
        {
            if (!versions.Ready || space.HasMissingAnchor(cacheId))
            {
                run.Of(cacheId).Count(DryRunClasses.Blocked);
            }
        }

        foreach (var unit in units)
        {
            // Each run reads at the start rate in force, as its estimate assumes; it never ramps.
            _rate.Restart(DryUnit + unit.Id);
            var server = await ReadableScanServerAsync(unit, cancellationToken).ConfigureAwait(false);
            var before = run.Clone();
            try
            {
                await ScanUnitAsync(unit, server, data, patterns, run, seen, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when ((ex is RedisException or TimeoutException || RedisUtils.IsAdminModeRequired(ex) || RedisUtils.RefusesScript(ex)) && !ReferenceEquals(server, unit.Primary))
            {
                // A replica cursor means nothing on the primary, so the unit starts again there from zero, without the keys the replica pass counted.
                run = before;
                seen?.Restart();
                await ScanUnitAsync(unit, unit.Primary, data, patterns, run, seen, cancellationToken).ConfigureAwait(false);
            }

            seen?.Settle();
        }

        return run;
    }

    // Waits for the pauses to end and, when one took a wait since the replica was last read, reads it again before a scan goes to it: a pause can last long enough for it to stop being readable, and a refusal then ends this unit's scan,
    // which starts again from zero on the primary, as it does when the scan fails. The probe is itself a wait, so a pause that begins during it is waited out and checked again, and the replica is read once more if that took a wait.
    private async Task WaitReadableAsync(ScanUnit unit, IServer server, CancellationToken cancellationToken)
    {
        while (true)
        {
            await WaitWhilePausedAsync(unit, cancellationToken).ConfigureAwait(false);
            var waits = Volatile.Read(ref _pauseWaits);
            if (ReferenceEquals(server, unit.Primary) || waits == _checkedWaits)
            {
                return;
            }

            _checkedWaits = waits;
            await EnsureReadableAsync(server, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task ScanUnitAsync(ScanUnit unit, IServer server, KeyMoveData data, IReadOnlyList<ScanPass> passes, Run run, SeenKeys? seen, CancellationToken cancellationToken)
    {
        // The waits so far were before the replica was chosen; the ones after are counted across every pattern and pass of the unit, including those that end a page.
        _checkedWaits = Volatile.Read(ref _pauseWaits);
        foreach (var pass in passes)
        {
            // A key a SCAN returns twice, or that two units return, is read and counted once; a pass that only looks for blockers counts nothing.
            var distinct = pass.BlockersOnly ? null : seen;
            for (var index = 0; index < pass.Patterns.Count; index++)
            {
                await ScanPatternAsync(unit, server, data, pass, index, run, distinct, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async Task<KeyMoveData> ConnectedDataAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            if (_plane.Data is { } data && data.IsConnected())
            {
                return data;
            }

            await Task.Delay(_moverOptions.MoverPollInterval, _time, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task ScanPatternAsync(ScanUnit unit, IServer server, KeyMoveData data, ScanPass pass, int index, Run run, SeenKeys? seen, CancellationToken cancellationToken)
    {
        var patterns = pass.Patterns;
        var pattern = patterns[index];
        var earlier = patterns.Take(index).Where(p => GlobPatterns.MayOverlap(p, pattern)).ToArray();
        var cursor = "0";
        do
        {
            await WaitReadableAsync(unit, server, cancellationToken).ConfigureAwait(false);

            var reply = await ScanAsync(server, data, cursor, pattern, cancellationToken).ConfigureAwait(false);
            var keys = MasterScanner.ReadScanReply(reply, _connectorPrefix, out cursor);
            var fresh = keys.Where(key => !earlier.Any(p => GlobPatterns.Matches(p, key)) && (seen is null || seen.Add(NameHash(key)))).ToList();
            var types = await TypesAsync(data, fresh).ConfigureAwait(false);
            for (var n = 0; n < fresh.Count; n++)
            {
                await InventoryKeyAsync(unit, fresh[n], types[n], pass, run, cancellationToken).ConfigureAwait(false);
            }

            await SettleProbesAsync(unit, run, cancellationToken).ConfigureAwait(false);

            if (cursor != "0" || index + 1 < patterns.Count)
            {
                await Task.Delay(_moverOptions.MinScanInterval, _time, cancellationToken).ConfigureAwait(false);
            }
        }
        while (cursor != "0");
    }

    // The data view applies the connector prefix, so the scanned keys, which carry it, are read on the raw database.
    private Task<RedisType[]> TypesAsync(KeyMoveData data, List<string> keys)
    {
        var raw = SideConnections.Raw(data.Db);
        return Task.WhenAll(keys.Select(key => raw.KeyTypeAsync(_connectorPrefix + key, CommandFlags.DemandMaster)));
    }

    private Task<RedisResult> ScanAsync(IServer server, KeyMoveData data, string cursor, string pattern, CancellationToken cancellationToken)
    {
        var glob = KeyComposer.EscapeGlob(_connectorPrefix) + pattern;
        object[] args = [cursor, "MATCH", glob, "COUNT", _moverOptions.ScanCount];
        return server.ExecuteAsync(data.Db.Database, "SCAN", args).WaitAsync(cancellationToken);
    }

    private async Task InventoryKeyAsync(ScanUnit unit, string key, RedisType type, ScanPass pass, Run run, CancellationToken cancellationToken)
    {
        await WaitWhilePausedAsync(unit, cancellationToken).ConfigureAwait(false);
        if (KeyInventory.InspectKey(run.Space, _group, pass.Side, key, type, !pass.BlockersOnly && KeyInventory.IncludesUnversioned(pass.Side), out var kind) is not { } inspection)
        {
            return;
        }

        var source = !pass.BlockersOnly && kind is not null;
        if (inspection.Blockers.Count > 0)
        {
            CountBlocked(inspection.Blockers, key, run);
            if (source && inspection.Owners.Count == 0)
            {
                run.Scanned++;
            }
        }

        if (!source || (inspection.Owners.Count == 0 && inspection.Blockers.Count > 0))
        {
            return;
        }

        // A key that only caches of other groups own is theirs to move, and the drain's inventory leaves it out too.
        if (inspection.Owners.Count > 0 && !run.GroupCaches.Overlaps(inspection.Owners))
        {
            return;
        }

        if (inspection.DeadVersionOf is { } dead)
        {
            run.Scanned++;
            run.Of(dead).Count(DryRunClasses.DeadVersion);
            return;
        }

        if (inspection.ObsoleteStandardOf is { } obsolete)
        {
            run.Scanned++;
            run.Of(obsolete).Count(DryRunClasses.ObsoleteStandardKey);
            return;
        }

        run.Scanned++;
        if (!CountUnowned(inspection.Owners, run))
        {
            await InventoryOwnedKeyAsync(unit, inspection, run, cancellationToken).ConfigureAwait(false);
        }
    }

    private Task InventoryOwnedKeyAsync(ScanUnit unit, KeyInspection inspection, Run run, CancellationToken cancellationToken)
    {
        var cacheId = inspection.Owners[0];
        if (run.Space.HasMissingAnchor(cacheId))
        {
            return Task.CompletedTask;
        }

        var inventory = run.Of(cacheId);
        if (_space.KindOf(_group, cacheId) == KeyMoveKind.Hash && !_targets.ContainsKey(cacheId))
        {
            inventory.Count(DryRunClasses.Hash);
        }
        else if (_side == MoveSide.Standard)
        {
            inventory.Count(StandardClass(inspection, cacheId));
        }
        else
        {
            return InventoryInPlaceKeyAsync(unit, inspection, cacheId, inventory, run, cancellationToken);
        }

        return Task.CompletedTask;
    }

    private string StandardClass(KeyInspection inspection, string cacheId)
    {
        if (_targets.TryGetValue(cacheId, out var target) && !target.MovesBack)
        {
            return DryRunClasses.NoReverse;
        }

        return inspection.Map().Movable ? DryRunClasses.Movable : DryRunClasses.Unmappable;
    }

    // The drain refuses to finish while such a key exists, so the report counts it against the cache it blocks and says so.
    private void CountBlocked(IReadOnlyList<KeyBlocker> blockers, string key, Run run)
    {
        foreach (var blocker in blockers)
        {
            run.Unconfirmed |= blocker.Code == RegisteredKeySpace.UnconfirmedVersion;
            run.Of(blocker.Cache).Count(DryRunClasses.Blocked);
            run.Alerts.Record(_alert, blocker, _group, key);
        }
    }

    private async Task InventoryInPlaceKeyAsync(ScanUnit unit, KeyInspection inspection, string cacheId, CacheInventory inventory, Run run, CancellationToken cancellationToken)
    {
        if (MoverUnitRunner.TargetOf(_targets, cacheId, inspection.Version) is not { } target)
        {
            inventory.Count(DryRunClasses.NoTarget);
        }
        else if (inspection.Map() is not { Movable: true, Caller: { } caller })
        {
            inventory.Count(DryRunClasses.Unmappable);
        }
        else
        {
            await ProbeKeyAsync(unit, target, cacheId, caller, inventory, run, cancellationToken).ConfigureAwait(false);
        }
    }

    // The probe starts now and is settled with the others of its page, up to ProbeConcurrency together; a probe only reads, so they overlap.
    private async Task ProbeKeyAsync(ScanUnit unit, IMoveTarget target, string cacheId, string caller, CacheInventory inventory, Run run, CancellationToken cancellationToken)
    {
        var decode = inventory.Begin(_options);

        // Each probe marks when its work begins, so a held probe gives the next one no slot in the past.
        _rate.Begin(DryUnit + unit.Id);
        var probe = target.ProbeAsync(caller, _space.MoveMinTtl(_group, cacheId), decode, cancellationToken).AsTask();
        run.Probes.Add(new PendingProbe(probe, inventory, decode));
        if (run.Probes.Count >= Math.Max(1, _moverOptions.ProbeConcurrency))
        {
            await SettleProbesAsync(unit, run, cancellationToken).ConfigureAwait(false);
        }
    }

    // Adds the results in the order the keys were scanned, and charges the rate for each as a probe that ran alone would.
    private async Task SettleProbesAsync(ScanUnit unit, Run run, CancellationToken cancellationToken)
    {
        if (run.Probes.Count == 0)
        {
            return;
        }

        var pending = run.Probes.ToArray();
        run.Probes.Clear();
        await Task.WhenAll(pending.Select(p => p.Probe)).ConfigureAwait(false);
        foreach (var (task, inventory, decode) in pending)
        {
            var probe = task.Result;
            inventory.Add(probe, decode);
            if (_rate.Reserve(DryUnit + unit.Id, 1, probe.SourceBytes ?? 0) is { } delay && delay > TimeSpan.Zero)
            {
                await Task.Delay(delay, _time, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async Task WaitWhilePausedAsync(ScanUnit unit, CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (await _rate.PauseReasonAsync(unit.Id, cancellationToken).ConfigureAwait(false) is not { } reason)
            {
                _paused = null;
                ReportHold(unit);
                return;
            }

            ReportPause(unit, reason);
            ReportHold(unit);
            Interlocked.Increment(ref _pauseWaits);
            await Task.Delay(_moverOptions.MoverPollInterval, _time, cancellationToken).ConfigureAwait(false);
        }
    }

    // A health read neither admin mode nor a script can make does not pause the run: it reads at the start rate, as it always does, and says so once for the group, with the mover.
    private void ReportHold(ScanUnit unit)
    {
        if (_rate.HoldDetail(unit.Id) is { } detail && _rate.FirstHold(_group))
        {
            // The rate names each episode once, so no throttle may drop it; the mover raises it the same way.
            _holdAlert?.Invoke(new KeyMoveAlert(_group, AimdMoveRate.AdminUnavailableAlert, detail));
        }
    }

    // Alerts once per change of the kind of pause, not per poll or per change of its text. A failed health read ends a leader run; any other pause waits, as on a diagnostic run.
    private void ReportPause(ScanUnit unit, string reason)
    {
        var failure = _rate.PauseDetail(unit.Id);
        var kind = failure is null ? reason : reason + ReadFailedKind;
        var detail = failure is null ? reason : $"{reason}: {failure}";
        if (kind != _paused)
        {
            _paused = kind;
            _alert?.Invoke(new KeyMoveAlert(_group, PausedAlert, detail));
        }

        if (_stopOnFailedRead && failure is not null)
        {
            throw new DryRunPausedException(detail);
        }
    }

    private readonly record struct PendingProbe(Task<DryRunProbe> Probe, CacheInventory Inventory, bool Decode);

    private readonly record struct ScanPass(IReadOnlyList<string> Patterns, MoveSide Side, bool BlockersOnly);

    // The hashes of the keys the units that were scanned held, and of the unit being scanned; an attempt of a unit that starts again drops its own.
    private sealed class SeenKeys
    {
        private readonly HashSet<ulong> _settled = [];
        private HashSet<ulong> _attempt = [];

        public bool Add(ulong hash) => !_settled.Contains(hash) && _attempt.Add(hash);

        public void Restart() => _attempt = [];

        public void Settle()
        {
            _settled.UnionWith(_attempt);
            _attempt = [];
        }
    }

    private sealed class Run(IGroupKeySpace space, IEnumerable<string> groupCaches)
    {
        private readonly Dictionary<string, CacheInventory> _caches = [with(StringComparer.Ordinal)];

        public IReadOnlyDictionary<string, CacheInventory> Caches => _caches;

        public IGroupKeySpace Space { get; } = space;

        public HashSet<string> GroupCaches { get; } = groupCaches.ToHashSet(StringComparer.Ordinal);

        public long Scanned { get; set; }

        public bool Unconfirmed { get; set; }

        public VersionBlockerAlerts Alerts { get; } = new();

        /// <summary>The probes started and not yet settled, in the order of their keys.</summary>
        public List<PendingProbe> Probes { get; } = [];

        public Run Clone()
        {
            var copy = new Run(Space, GroupCaches) { Scanned = Scanned, Unconfirmed = Unconfirmed };
            copy.Alerts.Merge(Alerts);
            foreach (var (cacheId, inventory) in _caches)
            {
                copy._caches[cacheId] = inventory.Clone();
            }

            return copy;
        }

        public CacheInventory Of(string cacheId)
        {
            if (!_caches.TryGetValue(cacheId, out var inventory))
            {
                _caches[cacheId] = inventory = new CacheInventory();
            }

            return inventory;
        }
    }
}
