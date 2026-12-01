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
        var side = SourceOf(state);
        var cacheIds = state.CacheIds;
        var t3 = side == MoveSide.InPlace ? state.S3AckedAt : null;

        var includeUnversioned = IncludesUnversioned(side);
        var patterns = SourcePatterns(space, group, side, cacheIds);
        var source = new ScanScope(group, side, cacheIds, t3, IncludeUnversioned: includeUnversioned);
        var result = await ScanAsync(patterns, source, cancellationToken).ConfigureAwait(false);
        var other = side == MoveSide.InPlace ? MoveSide.Standard : MoveSide.InPlace;
        var destinationPatterns = DestinationPatterns(space, group, side, cacheIds);
        if (destinationPatterns.Count > 0)
        {
            var destination = new ScanScope(group, other, cacheIds, null, BlockersOnly: true);
            var blockers = await ScanAsync(destinationPatterns, destination, cancellationToken).ConfigureAwait(false);
            result = result with { Blocking = result.Blocking + blockers.Blocking };
        }

        KeyMoveTelemetry.CountCanaryKeys(group, result.Canary ?? 0);
        KeyMoveTelemetry.RecordInventory(group, result.Canary, result.ExpectedUnmapped);
        return result;
    }

    private Task<InventoryResult> ScanAsync(IReadOnlyList<string> patterns, ScanScope scope, CancellationToken cancellationToken) =>
        scanner.RunAsync(patterns, keys => CountAsync(keys, scope, cancellationToken), cancellationToken);

    private async Task<InventoryResult> CountAsync(IAsyncEnumerable<string> keys, ScanScope scope, CancellationToken cancellationToken)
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
                await FlushAsync(scope, residue, totals, batch).ConfigureAwait(false);
            }
        }

        await FlushAsync(scope, residue, totals, batch).ConfigureAwait(false);
        return new InventoryResult(residue, totals.Movable, totals.Canary, totals.Ambiguous, totals.Invalid, totals.Droppable, totals.ExpectedUnmapped, totals.Blocking);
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
            alert?.Invoke(blocker.ToAlert(group, key));
        }
    }

    private async Task FlushAsync(ScanScope scope, Dictionary<string, long> residue, AttemptTotals totals, List<string> batch)
    {
        var types = await Task.WhenAll(batch.Select(key => database.KeyTypeAsync(connectorPrefix + key, CommandFlags.DemandMaster))).ConfigureAwait(false);
        var owned = new List<(string Key, string Cache, KeyInspection Inspection)>(batch.Count);
        for (var n = 0; n < batch.Count; n++)
        {
            var key = batch[n];
            if (types[n] == RedisType.None)
            {
                continue;
            }

            var inspection = InspectKey(space, scope.Group, scope.Side, key, types[n], scope.IncludeUnversioned, out var kind)!.Value;
            RecordBlockers(scope.Group, key, inspection.Blockers, residue, totals);
            if (!scope.BlockersOnly && kind is not null)
            {
                CountSource(scope.Group, key, inspection, residue, totals, owned);
            }
        }

        batch.Clear();
        if (owned.Count > 0)
        {
            await CountValuesAsync(scope, totals, owned).ConfigureAwait(false);
        }
    }

    private void CountSource(string group, string key, KeyInspection inspection, Dictionary<string, long> residue, AttemptTotals totals, List<(string Key, string Cache, KeyInspection Inspection)> owned)
    {
        if (inspection.Owners.Count == 0 && inspection.Blockers.Count == 0)
        {
            totals.ExpectedUnmapped++;
        }

        if (CountOwners(group, key, inspection.Owners, residue, totals) is { } cache)
        {
            owned.Add((key, cache, inspection));
        }
    }

    private async Task CountValuesAsync(ScanScope scope, AttemptTotals totals, List<(string Key, string Cache, KeyInspection Inspection)> batch)
    {
        var now = time.GetUtcNow().ToUnixTimeMilliseconds();
        var lives = await Task.WhenAll(batch.Select(b => database.KeyTimeToLiveAsync(connectorPrefix + b.Key, CommandFlags.DemandMaster))).ConfigureAwait(false);
        var lengths = values is null ? null : await Task.WhenAll(batch.Select(b => LengthOfAsync(connectorPrefix + b.Key, space.KindOf(scope.Group, b.Cache)))).ConfigureAwait(false);
        for (var n = 0; n < batch.Count; n++)
        {
            var (_, cache, inspection) = batch[n];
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
    private async Task<long?> LengthOfAsync(string key, KeyMoveKind kind)
    {
        try
        {
            return kind == KeyMoveKind.Hash
                ? await database.HashLengthAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false)
                : await database.StringLengthAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch (RedisServerException)
        {
            return null;
        }
    }

    private readonly record struct ScanScope(string Group, MoveSide Side, IReadOnlyList<string> CacheIds, long? Cutover, bool BlockersOnly = false, bool IncludeUnversioned = false);

    private sealed class AttemptTotals(long? canary)
    {
        public long Movable { get; set; }

        public long Droppable { get; set; }

        public long Ambiguous { get; set; }

        public long Invalid { get; set; }

        public long ExpectedUnmapped { get; set; }

        public long Blocking { get; set; }

        public long? Canary { get; set; } = canary;
    }
}
