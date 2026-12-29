using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Runs the Redis checks only after the checks against local evidence pass.</summary>
internal static class StartGates
{
    public const string InventoryStopped = "inventory_stopped";

    public const string InventoryPending = "inventory_pending";

    public const string StandardInventoryPending = "standard_inventory_pending";

    /// <summary>The alert of a start that went on with standard keys of registered caches left in place.</summary>
    public const string StandardTolerated = "standard_keys_tolerated";

    public static readonly string[] ReverseGates = [KeyMoveGateIds.StartKeyMoveSupport, KeyMoveGateIds.StartCutovers, KeyMoveGateIds.StartNodeList, KeyMoveGateIds.StartSnapshotFreshness];

    private static readonly Regex StableTiming = new(@"(?<=^|,|" + InstanceTransitionSequence.GateBlockedDetail + @": )((?:start\.node_list|close\.node_readiness|instance\.drain_readiness):(?:(?:src|dst):)?view_changed(?::(?:src|dst))?):stable=\d+s/\d+s", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));

    public static List<GateFailure> Readiness(StepInput i, StageDriverOptions options, bool sidesOnInstances = false, string? side = null)
    {
        var failures = new List<GateFailure>();
        AddNodeListFailures(i, options, failures, side);
        AddSnapshotFailures(i, failures);
        if (Nodes(i, a => !a.MeetsReleaseFloor) is { Length: > 0 } belowFloor)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartReleaseFloor, belowFloor));
        }

        var unsettledFormats = string.Join(',', i.Advertised.Where(a => !a.HasSettledFormat(i.Group)).Select(a => a.Node));
        if (unsettledFormats.Length > 0)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartFormatSettled, unsettledFormats));
        }

        AddCacheRegistrationFailures(i, failures);
        if (Sourceless(i) is { Length: > 0 } sourceless)
        {
            // A node that restarts during the move cannot attach a cache that has no source until the group is Done and swept.
            failures.Add(new GateFailure(KeyMoveGateIds.StartSourcelessCache, sourceless));
        }

        if (!sidesOnInstances && NewSideSets(i) is { Length: > 0 } newSide)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.SetsNewSideBeforeDone, newSide));
        }

        AddEvidenceFailures(i, failures);
        return failures;
    }

    /// <summary>The detail without the elapsed stable time of the node list gates' <c>view_changed</c> reasons, and only theirs (at the start of a failure, so a key name that looks like one is left alone), which changes on every pass of one wait: the key an alert is deduplicated by and the reason the state records, so a wait is one alert with one start time.</summary>
    public static string WithoutTiming(string detail) => StableTiming.Replace(detail, "$1");

    /// <summary>Whether <paramref name="detail"/> holds a <c>view_changed</c> reason with its elapsed stable time.</summary>
    public static bool IsTimed(string detail) => StableTiming.IsMatch(detail);

    /// <summary>The caches of the group registered with no source, here or on any fresh node; empty for none.</summary>
    public static string Sourceless(StepInput i) =>
        Holders(i, i.Facts.SourcelessCaches(i.Group), a => a.SourcelessOf(i.Group));

    /// <summary>The set caches of the group keyed on the new side, here or on any fresh node, which only a done group allows; empty for none.</summary>
    public static string NewSideSets(StepInput i) =>
        Holders(i, i.Facts.NewSideSetCaches(i.Group), a => a.NewSideSetsOf(i.Group));

    /// <summary>The group's sides are two instances, where a set keys the same on both.</summary>
    public static bool SidesOnInstances(StepInput i) => i.Facts.SidesOnInstances(i.Group);

    /// <summary>The advertised nodes whose advert is not fresh.</summary>
    public static string StaleNodes(StepInput i) => string.Join(',', i.Advertised.Where(a => !i.Fresh.Contains(a)).Select(a => a.Node));

    public static List<GateFailure> DryRun(StepInput i, string unsettled)
    {
        var failures = new List<GateFailure>();
        if (unsettled.Length > 0)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartUnsettledKeys, unsettled));
        }

        if (i.Facts.TakesClaim(i.Group) && !i.Facts.ClaimWired(i.Group))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartClaimAvailable, "claim_unavailable"));
        }

        return failures;
    }

    public static GateFailure? Server(PreflightResult preflight) =>
        preflight.Ok ? null : new GateFailure(KeyMoveGateIds.StartServerPreflight, string.Join(',', preflight.Failures.Select(f => f.Code).Distinct()));

    public static IEnumerable<GateFailure> Memory(PreflightResult preflight, DryRunStamp dry, StageDriverOptions options, bool sidesOnInstances)
    {
        if (preflight.Memory is not { Count: > 0 } primaries)
        {
            yield return new GateFailure(KeyMoveGateIds.StartMemoryHeadroom, "no_primary_memory_readings");
            yield break;
        }

        foreach (var primary in primaries)
        {
            if (MemoryReason(primary, dry.EstimatedBytes, options.StartMemoryCapacity(sidesOnInstances), options.MemoryHeadroom) is { } reason)
            {
                yield return new GateFailure(KeyMoveGateIds.StartMemoryHeadroom, $"{reason}:{primary.Endpoint}");
            }
        }
    }

    /// <summary>A start requires an empty standard keyspace for the managed caches, or one that holds no more than the capped number of keys with a TTL that <see cref="KeyMoveLeftoverSettings"/> allows; a group on two instances tolerates none.</summary>
    public static async Task<StandardVerdict> StandardEmptyAsync(StepInput i, DryRunStamp dry, KeyMoveLeftoverSettings leftovers)
    {
        return await i.StandardInventory().ConfigureAwait(false) switch
        {
            null => new StandardVerdict(new GateFailure(KeyMoveGateIds.StartStandardEmpty, InventoryPending)),
            { Stopped: true } => new StandardVerdict(new GateFailure(KeyMoveGateIds.StartStandardEmpty, InventoryStopped)),
            var counted => StandardEmpty(counted, SidesOnInstances(i) ? new KeyMoveLeftoverSettings() : leftovers, KeyMoveBase(dry), KeyMoveGateIds.StartStandardEmpty),
        };
    }

    /// <summary>Whether a start that tolerates keys cannot rely on <paramref name="dry"/>: a stamp of an older leader holds no duplicate copies in its memory estimate, and a percent cap needs a report whose counts are of distinct keys.</summary>
    public static bool LeftoverEstimateOutdated(DryRunStamp dry, KeyMoveLeftoverSettings leftovers) =>
        leftovers.Tolerates && (dry.Version < DryRunStamp.CurrentVersion || (leftovers.MaxStandardPercent > 0 && !dry.Has(DryRunStamp.DistinctSource)));

    /// <summary>The in-place keys a move will copy, which the percent cap is taken of: those the dry run found movable, and those whose standard key it found already there.</summary>
    public static long KeyMoveBase(DryRunStamp dry) => dry.Count(DryRunClasses.Movable) + dry.Count(DryRunClasses.Duplicate);

    public static async Task<GateFailure?> ReplicasAsync(StepInput i)
    {
        var preflight = await i.Preflight(true).ConfigureAwait(false);
        // A later forward step blocks on every replica code of the start, so a replica that returns after a start with a count set too low stops the move.
        var replicas = preflight.Failures.Where(f => f.Code is "replica_unhealthy" or "replicas_unknown" or PreflightChecker.ReplicasMismatch).Select(f => f.Code).Distinct().ToArray();
        return replicas.Length == 0 ? null : new GateFailure("preflight", string.Join(',', replicas));
    }

    public static (List<GateFailure> Failures, IReadOnlyList<string> Overrides) Reverse(StepInput i, StageDriverOptions options)
    {
        var readiness = new List<GateFailure>();
        AddNodeListFailures(i, options, readiness, SidesOnInstances(i) ? "dst" : null);
        AddSnapshotFailures(i, readiness);
        var failures = readiness.Where(f => ReverseGates.Contains(f.Gate)).ToList();
        var forced = failures.Count > 0 && Approval.ValidFor(i.State, ApprovalKinds.ForceReverse) is not null;
        return forced ? ([], [.. failures.Select(f => f.Gate).Distinct(StringComparer.Ordinal)]) : (failures, []);
    }

    /// <summary>Why the node list does not yet allow a step, or null: <c>view_changed:stable=37s/240s</c> shows the time the view has stayed the same over the window it needs, with <paramref name="side"/> ahead of the time when the view is one side's of an instance move, and <paramref name="differs"/> in place of the time when the view holds other nodes than the one it is judged against.</summary>
    public static string? NodeListReason(IReadOnlyList<NodeAdvert> advertised, TimeSpan stable, StageDriverOptions options, string? side = null, string? differs = null)
    {
        if (advertised.Count == 0)
        {
            return "no_fresh_advert";
        }

        var stale = string.Join(',', advertised.Where(a => a.Age > options.AdvertFresh).Select(a => a.Node));
        if (stale.Length > 0)
        {
            return $"stale:{stale}";
        }

        // A view that holds other nodes than the one it is judged against has no stable time of its own: it says so, not that it keeps changing.
        if (differs is not null)
        {
            return $"view_changed:{(side is null ? string.Empty : side + ":")}{differs}";
        }

        var required = options.RequiredNodeListStability;
        return stable < required ? ViewChanged(stable, required, side) : null;
    }

    /// <summary>Whether <paramref name="counted"/> lets a start through: no key at all, or no more than the cap, each with a TTL when the settings ask for one. A foreign key, or one of two caches, always blocks.</summary>
    internal static StandardVerdict StandardEmpty(StandardCount counted, KeyMoveLeftoverSettings leftovers, long baseKeys, string gate)
    {
        if (!leftovers.Tolerates || counted.Blocked || counted.Owned == 0)
        {
            return new StandardVerdict(StandardEmpty((counted.Owned, counted.Blocked), gate));
        }

        var cap = leftovers.CapFor(baseKeys);
        if (counted.TrackingExceeded)
        {
            // Past the keys a walk tracks, the owned and no-TTL counts are lower bounds, so they are not given as counts.
            return new StandardVerdict(new GateFailure(gate, $"standard_keys:over_{KeyMoveLeftoverSettings.TrackLimit}/{cap},standard_no_ttl:unknown"));
        }

        var line = $"standard_keys:{counted.Owned}/{cap},standard_no_ttl:{counted.NoTtl}";
        if (counted.Owned > cap || (leftovers.RequireExpiry && counted.NoTtl > 0))
        {
            return new StandardVerdict(new GateFailure(gate, line));
        }

        // The names go in only when the operator asked: a key name may hold personal data, so they reach the alert raised at the commit and never the move's state.
        // They are a JSON array, so a name with a comma, a bracket or a line break cannot forge a field.
        var detail = leftovers.LogKeyNames && counted.Names is { Count: > 0 } names ? $"{line},names:{JsonSerializer.Serialize(names)}" : line;
        return new StandardVerdict(null, new StageAlert(StandardTolerated, detail, detail == line ? null : line), PurgeRules.Encode(counted.Owned, leftovers.RequireExpiry));
    }

    internal static GateFailure? StandardEmpty((long Owned, bool Blocked) inventory, string gate)
    {
        var (owned, blocked) = inventory;
        if (blocked)
        {
            return new GateFailure(gate, "unowned_standard_keys");
        }

        return owned == 0 ? null : new GateFailure(gate, $"standard_keys:{owned}");
    }

    private static string ViewChanged(TimeSpan stable, TimeSpan required, string? side)
    {
        // The elapsed time is cut down and the window rounded up, so a view short of the window never reads as having reached it.
        var elapsed = (long)Math.Max(0, stable.TotalSeconds);
        var window = (long)Math.Ceiling(required.TotalSeconds);
        return string.Create(CultureInfo.InvariantCulture, $"view_changed:{(side is null ? string.Empty : side + ":")}stable={elapsed}s/{window}s");
    }

    private static string? MemoryReason(PrimaryMemory primary, long estimatedBytes, long? capacityBytes, decimal headroom)
    {
        var limit = capacityBytes ?? primary.MaxBytes;
        if (limit is null)
        {
            return "maxmemory_unknown";
        }

        if (limit == 0)
        {
            return null;
        }

        if (primary.UsedBytes is not { } used)
        {
            return "used_memory_unknown";
        }

        return used + (decimal)estimatedBytes <= limit.Value * (1 - headroom) ? null : "insufficient_headroom";
    }

    private static void AddNodeListFailures(StepInput i, StageDriverOptions options, List<GateFailure> failures, string? side = null)
    {
        var group = i.Group;
        if (NodeListReason(i.Advertised, i.ViewStable, options, side, i.ViewDiffers) is { } nodeList)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartNodeList, nodeList));
        }

        if (Nodes(i, a => !a.HasKm) is { Length: > 0 } noKm)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartKeyMoveSupport, noKm));
        }

        if (Nodes(i, a => !a.HasBinding) is { Length: > 0 } unbound)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartBinding, unbound));
        }

        if (Nodes(i, a => !a.CutOver(group) || a.Bypasses) is { Length: > 0 } notCutOver)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartCutovers, notCutOver));
        }

        if (Nodes(i, a => a.Scope != i.OwnScope) is { Length: > 0 } foreign)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartForeignNode, $"foreign_node:{foreign}"));
        }
    }

    private static void AddCacheRegistrationFailures(StepInput i, List<GateFailure> failures)
    {
        if (Nodes(i, a => !a.Lists(i.Group)) is { Length: > 0 } unlisted)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartGroupListed, unlisted));
        }

        var expected = i.State.CacheIds.Order(StringComparer.Ordinal).ToArray();
        if (Nodes(i, a => a.CachesOf(i.Group) is not { } ids || !ids.SequenceEqual(expected, StringComparer.Ordinal)) is { Length: > 0 } drift)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartCacheSet, drift));
        }
    }

    // This node's caches come first and bare; each fresh node's follow as "caches on node".
    private static string Holders(StepInput i, IReadOnlyList<string> own, Func<NodeAdvert, IReadOnlyList<string>> of)
    {
        var parts = new List<string>();
        if (own.Count > 0)
        {
            parts.Add(string.Join(',', own));
        }

        parts.AddRange(i.Fresh.Select(a => (a.Node, Caches: of(a))).Where(a => a.Caches.Count > 0).Select(a => $"{string.Join(',', a.Caches)} on {a.Node}"));
        return string.Join("; ", parts);
    }

    private static string Nodes(StepInput i, Func<NodeAdvert, bool> predicate) => string.Join(',', i.Fresh.Where(predicate).Select(a => a.Node));

    // The state of a start names its failover evidence, and every node of the fleet has to use that one until the move is over.
    private static void AddEvidenceFailures(StepInput i, List<GateFailure> failures)
    {
        if (i.Evidence is not { } evidence)
        {
            return;
        }

        if (evidence.Unsettled is { } unsettled)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartEvidenceUnknown, unsettled));
        }

        if (!evidence.Simple)
        {
            return;
        }

        var nodes = i.Advertised.Concat(i.SourceAdvertised ?? []).Where(a => !a.KnowsSimpleEvidence).Select(a => a.Node).Distinct(StringComparer.Ordinal);
        if (string.Join(',', nodes) is { Length: > 0 } unknown)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartSimpleUnknownNodes, unknown));
        }

        if (i.Facts.CachesWithoutRefill(i.Group, i.State.CacheIds) is { Count: > 0 } kept)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartSimpleNeedsOrigin, string.Join(',', kept)));
        }

        if (!evidence.OneSlot)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartSimpleNeedsOneSlot, "no_hash_tag"));
        }
    }

    private static void AddSnapshotFailures(StepInput i, List<GateFailure> failures)
    {
        if (Nodes(i, a => a.SnapshotSeconds is not { } age || TimeSpan.FromSeconds(age) + a.Age > i.StaleAfter) is { Length: > 0 } stale)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartSnapshotFreshness, stale));
        }
    }
}
