namespace UiPath.Caching.Migration.KeyMove;

internal static class CloseGates
{
    /// <summary>Checks the fleet, soak and stored residue before reading the master inventory. The node list reason names <paramref name="side"/> when the view is one side's of an instance move, unless the caller labels every reason itself.</summary>
    public static async Task<List<GateFailure>> CheapAsync(StepInput i, StageDriverOptions options, StateRecord? pending = null, string? side = null)
    {
        var state = i.State;
        var failures = new List<GateFailure>();
        if (i.Fresh.Count == 0 || i.Fresh.Any(MissingAck))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.CloseAcks, string.Join(',', i.Fresh.Where(MissingAck).Select(a => a.Node))));
        }

        var soak = Soak(i, options);
        var drainedAt = Moment(state.Field(StateFields.CopiedAt));
        if (drainedAt is null || i.Now - drainedAt < soak)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.CloseSoak, drainedAt is null ? "drained_at_unknown" : "soak"));
        }

        // The soak restarts when a pass counts a post-transition write. An absent mover report adds no evidence.
        var canaryAt = Moment(state.Field(StateFields.CanaryAt));
        var drain = await i.Drain().ConfigureAwait(false);
        if ((drain is { Canary: > 0 }) || (canaryAt is not null && i.Now - canaryAt < soak))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.CloseCanary, "canary"));
        }

        failures.AddRange(ResidueFailures(i, state));
        failures.AddRange(AdvertFailures(i.Fresh, i.Group, state.CacheIds));
        if (StartGates.NodeListReason(i.Advertised, i.ViewStable, options, side, i.ViewDiffers) is { } nodeList)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.CloseNodeReadiness, nodeList));
        }

        if (i.Flag.Confirmed < options.CloseConfirm && pending?.HasBegunCommit != true)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.CloseViews, "views_not_confirmed"));
        }

        return failures;

        bool MissingAck(NodeAdvert advert) =>
            !advert.Acknowledges(i.Group, state) && !advert.Follows(i.Group, pending);
    }

    public static IEnumerable<GateFailure> AdvertFailures(IReadOnlyList<NodeAdvert> fresh, string group, IReadOnlyList<string> managed)
    {
        var unready = string.Join(',', fresh.Where(a => a.Bypasses || !a.HasKm || !a.MeetsReleaseFloor || !a.CutOver(group)).Select(a => a.Node));
        if (unready.Length > 0)
        {
            yield return new GateFailure(KeyMoveGateIds.CloseNodeReadiness, unready);
        }

        var missingReaders = string.Join(',', fresh.Where(a => !HasManagedReaders(a, group, managed)).Select(a => a.Node));
        if (missingReaders.Length > 0)
        {
            yield return new GateFailure(KeyMoveGateIds.CloseInPlaceReaders, missingReaders);
        }
    }

    /// <summary>The fresh nodes that register a cache in the group of an instance move which the move did not copy. After Done such a node reads the cache on the destination alone, while a node that has it elsewhere still reads the source.</summary>
    public static IEnumerable<GateFailure> UncopiedCacheFailures(IReadOnlyList<NodeAdvert> fresh, string group, IReadOnlyList<string> managed)
    {
        var nodes = string.Join(',', fresh.Where(a => a.CachesOf(group)?.Except(managed, StringComparer.Ordinal).Any() == true).Select(a => a.Node));
        return nodes.Length == 0 ? [] : [new GateFailure(KeyMoveGateIds.CloseCacheSet, nodes)];
    }

    /// <summary>Checks current residue on the masters against the stored counts.</summary>
    public static async Task<GateFailure?> InventoryAsync(StepInput i) =>
        await i.ResidueInventory().ConfigureAwait(false) is { } inventory
            ? Inventory(i.State, inventory)
            : new GateFailure(KeyMoveGateIds.CloseInventory, StartGates.InventoryPending);

    internal static TimeSpan Soak(StepInput i, StageDriverOptions options) =>
        options.CloseDelay ?? (i.Facts.LongestSourceTtl(i.Group) is { } ttl && ttl < options.CopiedSoak ? ttl : options.CopiedSoak);

    internal static GateFailure? Inventory(StateRecord state, IReadOnlyDictionary<string, long> inventory)
    {
        var grown = state.CacheIds.Where(c => inventory.GetValueOrDefault(c) > (state.Residue is { } r && r.TryGetValue(c, out var n) ? n : 0)).ToArray();
        return grown.Length == 0 ? null : new GateFailure(KeyMoveGateIds.CloseInventory, string.Join(',', grown));
    }

    private static bool HasManagedReaders(NodeAdvert advert, string group, IReadOnlyList<string> managed) =>
        advert.HasInPlaceReaders(group) && advert.CachesOf(group) is { } registered && !managed.Except(registered, StringComparer.Ordinal).Any();

    private static IEnumerable<GateFailure> ResidueFailures(StepInput i, StateRecord state)
    {
        var unknown = state.CacheIds.Where(c => state.Residue is null || !state.Residue.ContainsKey(c)).ToArray();
        if (unknown.Length > 0)
        {
            yield return new GateFailure(KeyMoveGateIds.CloseInventory, $"residue_unknown:{string.Join(',', unknown)}");
        }

        foreach (var cache in state.CacheIds)
        {
            if (state.Residue is { } residue && residue.GetValueOrDefault(cache) > 0 && i.Facts.HasNoOrigin(i.Group, [cache]) && !i.Facts.AllAcceptRefill(i.Group, [cache]))
            {
                yield return new GateFailure(KeyMoveGateIds.CloseInventory, $"noorigin_residue:{cache}");
            }
        }
    }

    private static DateTimeOffset? Moment(string text) => long.TryParse(text, out var ms) ? DateTimeOffset.FromUnixTimeMilliseconds(ms) : null;
}
