using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The inventory on the masters: owned keys of the source side per cache, those a mover would still move, and the canary.</summary>
/// <param name="database">The view without the connector prefix, for the life of a physical key.</param>
internal sealed class KeyInventory(MasterScanner scanner, IGroupKeySpace space, StateStore store, IDatabase database, string connectorPrefix, TimeProvider time, Action<KeyMoveAlert>? alert = null, IValueClassifier? values = null)
{
    private const int LifeBatch = 256;

    /// <summary>The side data leaves in the state's direction: L going forward, N going back.</summary>
    public static MoveSide SourceOf(StateRecord state) => state.Direction == "rev" ? MoveSide.Standard : MoveSide.InPlace;

    /// <summary>Whether the source side holds keys of the pre-version layout, which block the drain.</summary>
    public static bool IncludesUnversioned(MoveSide side) => side == MoveSide.Standard;

    /// <summary>The patterns the drain scans on the source side.</summary>
    public static IReadOnlyList<string> SourcePatterns(IGroupKeySpace space, string group, MoveSide side, IReadOnlyList<string> cacheIds) =>
        IncludesUnversioned(side)
            ? space.Patterns(group, side).Concat(space.AdditionalBlockerPatterns(group, side, cacheIds, side)).Distinct(StringComparer.Ordinal).ToArray()
            : space.Patterns(group, side);

    /// <summary>The patterns the drain scans on the destination side, for blockers only.</summary>
    public static IReadOnlyList<string> DestinationPatterns(IGroupKeySpace space, string group, MoveSide side, IReadOnlyList<string> cacheIds) =>
        space.AdditionalBlockerPatterns(group, side, cacheIds, side == MoveSide.InPlace ? MoveSide.Standard : MoveSide.InPlace);

    /// <summary>Inspects a scanned key by its Redis type, as the drain and the dry run both do; null when the key is gone.</summary>
    public static KeyInspection? InspectKey(IGroupKeySpace space, string group, MoveSide side, string key, RedisType type, bool includeUnversioned, out KeyMoveKind? kind)
    {
        kind = type == RedisType.None ? null : KindOf(type);
        return type == RedisType.None ? null : space.Inspect(group, side, key, kind, includeUnversioned);
    }

    /// <summary>The kind a Redis type is classified as, or null for a type no cache stores.</summary>
    public static KeyMoveKind? KindOf(RedisType type) => type switch
    {
        RedisType.String => KeyMoveKind.String,
        RedisType.Hash => KeyMoveKind.Hash,
        _ => null,
    };

    /// <summary>Null when the group has no state.</summary>
    public async Task<InventoryResult?> RunAsync(string group, CancellationToken cancellationToken)
    {
        if (await store.ReadStoredAsync(group, cancellationToken).ConfigureAwait(false) is not { } state)
        {
            return null;
        }

        return await RunAsync(group, state, cancellationToken).ConfigureAwait(false);
    }

    public async Task<InventoryResult?> RunAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        var versions = new VersionScan(space, group);
        await versions.ReadAsync(confirmDead: false, cancellationToken).ConfigureAwait(false);
        var result = await ScanGroupAsync(group, state, versions, cancellationToken).ConfigureAwait(false);
        if (result.Inventory.UnconfirmedVersions > 0 && versions.Ready)
        {
            await versions.ReadAsync(confirmDead: true, cancellationToken).ConfigureAwait(false);
            if (versions.Confirming)
            {
                var confirmed = await ScanGroupAsync(group, state, versions, cancellationToken).ConfigureAwait(false);
                if (await versions.IsCurrentAsync(cancellationToken).ConfigureAwait(false))
                {
                    result = confirmed;
                }
            }
        }

        result.Alerts.Emit(alert);
        var inventory = result.Inventory;
        KeyMoveTelemetry.CountCanaryKeys(group, inventory.Canary ?? 0);
        KeyMoveTelemetry.RecordInventory(group, inventory.Canary, inventory.ExpectedUnmapped);
        return inventory;
    }

    public async Task<bool> CanReuseAsync(string group, InventoryResult? result, CancellationToken cancellationToken)
    {
        if (!space.ChecksVersions(group))
        {
            return true;
        }

        // Confirmed exclusions remain valid until the version evidence changes.
        return result is { UnconfirmedVersions: 0, VersionEvidence: { } before }
            && await space.ReadVersionEvidenceAsync(group, cancellationToken).ConfigureAwait(false) is { } after
            && before.SameAs(after);
    }

    private async Task<ScanResult> ScanGroupAsync(string group, StateRecord state, VersionScan versions, CancellationToken cancellationToken)
    {
        var scanSpace = versions.Space;
        var side = SourceOf(state);
        var cacheIds = state.CacheIds;
        var t3 = side == MoveSide.InPlace ? state.S3AckedAt : null;

        var includeUnversioned = IncludesUnversioned(side);
        var patterns = SourcePatterns(scanSpace, group, side, cacheIds);
        var source = new ScanScope(group, scanSpace, side, cacheIds, t3, IncludeUnversioned: includeUnversioned);
        var scan = await ScanAsync(patterns, source, cancellationToken).ConfigureAwait(false);
        var result = scan.Inventory;
        var other = side == MoveSide.InPlace ? MoveSide.Standard : MoveSide.InPlace;
        var destinationPatterns = DestinationPatterns(scanSpace, group, side, cacheIds);
        if (destinationPatterns.Count > 0)
        {
            var destination = new ScanScope(group, scanSpace, other, cacheIds, null, BlockersOnly: true);
            var destinationScan = await ScanAsync(destinationPatterns, destination, cancellationToken).ConfigureAwait(false);
            var blockers = destinationScan.Inventory;
            scan.Alerts.Merge(destinationScan.Alerts);
            result = result with
            {
                Blocking = result.Blocking + blockers.Blocking,
                UnconfirmedVersions = result.UnconfirmedVersions + blockers.UnconfirmedVersions,
                DeadVersion = result.DeadVersion + blockers.DeadVersion,
                ObsoleteStandardKeys = result.ObsoleteStandardKeys + blockers.ObsoleteStandardKeys,
            };
        }

        var missing = versions.Ready ? cacheIds.Count(scanSpace.HasMissingAnchor) : 1;
        return new ScanResult(result with { Blocking = result.Blocking + missing, VersionEvidence = versions.Evidence }, scan.Alerts);
    }

    private Task<ScanResult> ScanAsync(IReadOnlyList<string> patterns, ScanScope scope, CancellationToken cancellationToken) =>
        scanner.RunAsync(patterns, keys => CountAsync(keys, scope, cancellationToken), cancellationToken);

    private async Task<ScanResult> CountAsync(IAsyncEnumerable<string> keys, ScanScope scope, CancellationToken cancellationToken)
    {
        // Each retry starts a fresh count.
        var residue = scope.CacheIds.ToDictionary(c => c, _ => 0L, StringComparer.Ordinal);
        var totals = new AttemptTotals(scope.Cutover is null ? null : 0);
        var batch = new List<string>(LifeBatch);
        await foreach (var key in keys.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            batch.Add(key);
            if (batch.Count == LifeBatch)
            {
                await FlushAsync(scope, residue, totals, batch, cancellationToken).ConfigureAwait(false);
            }
        }

        await FlushAsync(scope, residue, totals, batch, cancellationToken).ConfigureAwait(false);
        var inventory = new InventoryResult(residue, totals.Movable, totals.Canary, totals.Ambiguous, totals.Invalid, totals.Droppable, totals.ExpectedUnmapped, totals.Blocking, totals.DeadVersion)
        {
            UnconfirmedVersions = totals.UnconfirmedVersions,
            ObsoleteStandardKeys = totals.ObsoleteStandardKeys,
        };
        return new ScanResult(inventory, totals.Alerts);
    }

    private string? CountOwners(string group, string key, IReadOnlyList<string> owners, Dictionary<string, long> residue, AttemptTotals totals)
    {
        var managed = owners.Where(o => residue.ContainsKey(o)).ToArray();
        if (managed.Length == 0)
        {
            return null;
        }

        if (owners.Count == 1)
        {
            var cache = owners[0];
            residue[cache]++;
            return cache;
        }

        // Each managed claimant counts an ambiguous key, but none can move it.
        totals.Ambiguous++;
        foreach (var owner in managed)
        {
            residue[owner]++;
        }

        alert?.Invoke(new KeyMoveAlert(group, "ambiguous_ownership", $"{key}: {string.Join(',', owners)}"));
        return null;
    }

    private void RecordBlockers(string group, string key, IReadOnlyList<KeyBlocker> blockers, Dictionary<string, long> residue, AttemptTotals totals)
    {
        foreach (var blocker in blockers.Where(b => residue.ContainsKey(b.Cache)))
        {
            totals.Blocking++;
            if (blocker.Code == RegisteredKeySpace.UnconfirmedVersion)
            {
                totals.UnconfirmedVersions++;
            }

            totals.Alerts.Record(alert, blocker, group, key);
        }
    }

    private async Task FlushAsync(ScanScope scope, Dictionary<string, long> residue, AttemptTotals totals, List<string> batch, CancellationToken cancellationToken)
    {
        var types = await Task.WhenAll(batch.Select(key => database.KeyTypeAsync(connectorPrefix + key, CommandFlags.DemandMaster))).ConfigureAwait(false);
        var owned = new List<(string Key, string Cache, KeyInspection Inspection, KeyMoveKind Kind)>(batch.Count);
        for (var n = 0; n < batch.Count; n++)
        {
            var key = batch[n];
            if (types[n] == RedisType.None)
            {
                continue;
            }

            var inspection = InspectKey(scope.Space, scope.Group, scope.Side, key, types[n], scope.IncludeUnversioned, out var kind)!.Value;
            RecordBlockers(scope.Group, key, inspection.Blockers, residue, totals);
            if (inspection.DeadVersionOf is { } dead && residue.ContainsKey(dead))
            {
                totals.DeadVersion++;
            }
            else if (inspection.ObsoleteStandardOf is { } obsolete && residue.ContainsKey(obsolete))
            {
                totals.ObsoleteStandardKeys++;
            }
            else if (!scope.BlockersOnly && kind is { } sourceKind)
            {
                CountSource(scope, key, inspection, sourceKind, residue, totals, owned);
            }
        }

        batch.Clear();
        if (owned.Count > 0)
        {
            await CountValuesAsync(scope, totals, owned, cancellationToken).ConfigureAwait(false);
        }
    }

    private void CountSource(ScanScope scope, string key, KeyInspection inspection, KeyMoveKind kind, Dictionary<string, long> residue, AttemptTotals totals, List<(string Key, string Cache, KeyInspection Inspection, KeyMoveKind Kind)> owned)
    {
        if (inspection.Owners.Count == 0 && inspection.Blockers.Count == 0)
        {
            totals.ExpectedUnmapped++;
        }

        if (CountOwners(scope.Group, key, inspection.Owners, residue, totals) is { } cache && !scope.Space.HasMissingAnchor(cache))
        {
            owned.Add((key, cache, inspection, kind));
        }
    }

    private async Task CountValuesAsync(ScanScope scope, AttemptTotals totals, List<(string Key, string Cache, KeyInspection Inspection, KeyMoveKind Kind)> batch, CancellationToken cancellationToken)
    {
        var now = time.GetUtcNow().ToUnixTimeMilliseconds();
        var lives = await Task.WhenAll(batch.Select(b => database.KeyTimeToLiveAsync(connectorPrefix + b.Key, CommandFlags.DemandMaster))).ConfigureAwait(false);
        var lengths = values is null ? null : await Task.WhenAll(batch.Select(b => LengthOfAsync(connectorPrefix + b.Key, b.Kind, b.Inspection.ReadPayloadBytes, cancellationToken))).ConfigureAwait(false);
        for (var n = 0; n < batch.Count; n++)
        {
            var (_, cache, inspection, _) = batch[n];
            var mapping = inspection.Map(lives[n]);
            if (!mapping.Valid)
            {
                totals.Invalid++;
            }

            if (mapping.Movable)
            {
                // A value the codec refuses for good is dropped by a delete, not moved, so it must not keep the drain from finishing.
                if (lengths?[n] is { } length && values!.IsDroppable(cache, scope.Side, length))
                {
                    totals.Droppable++;
                }
                else
                {
                    totals.Movable++;
                }
            }

            if (scope.Cutover is { } start && lives[n] is { } life && space.MaxSourceTtl(scope.Group, cache) is { } longest && S3Canary.WrittenAfterS3(life.TotalMilliseconds, now, start, longest))
            {
                totals.Canary++;
            }
        }
    }

    // The key can change type between TYPE and the length read. Keep it movable if the length cannot be verified.
    private async Task<long?> LengthOfAsync(string key, KeyMoveKind kind, Func<CancellationToken, ValueTask<long?>>? readPayloadBytes, CancellationToken token)
    {
        try
        {
            if (readPayloadBytes is not null)
            {
                return await readPayloadBytes(token).ConfigureAwait(false);
            }

            return kind == KeyMoveKind.Hash
                ? await database.HashLengthAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false)
                : await database.StringLengthAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisServerException || (readPayloadBytes is not null && ex is not OutOfMemoryException && !token.IsCancellationRequested))
        {
            return null;
        }
    }

    private readonly record struct ScanScope(string Group, IGroupKeySpace Space, MoveSide Side, IReadOnlyList<string> CacheIds, long? Cutover, bool BlockersOnly = false, bool IncludeUnversioned = false);

    private sealed record ScanResult(InventoryResult Inventory, VersionBlockerAlerts Alerts);

    private sealed class AttemptTotals(long? canary)
    {
        public VersionBlockerAlerts Alerts { get; } = new();

        public long Movable { get; set; }

        public long Droppable { get; set; }

        public long Ambiguous { get; set; }

        public long Invalid { get; set; }

        public long ExpectedUnmapped { get; set; }

        public long Blocking { get; set; }

        public long DeadVersion { get; set; }

        public long UnconfirmedVersions { get; set; }

        public long ObsoleteStandardKeys { get; set; }

        public long? Canary { get; set; } = canary;
    }
}
