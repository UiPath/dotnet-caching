using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace UiPath.Caching.Migration.KeyMove;

internal static class KeyMoveTelemetry
{
    public const string MeterName = "UiPath.Caching.KeyMove";

    // Instrument names. Every name the library gives an instrument starts with uipath.caching.
    internal const string MarkerOrphansInstrument = "uipath.caching.keymove.marker_orphans";
    internal const string ExceptionOperationsInstrument = "uipath.caching.keymove.exception_operations";
    internal const string GateOverridesInstrument = "uipath.caching.keymove.gate_overrides";
    internal const string MarkerCleanupFailuresInstrument = "uipath.caching.keymove.marker_cleanup_failures";
    internal const string CanaryKeysInstrument = "uipath.caching.keymove.canary_keys";
    internal const string CheckedBusyInstrument = "uipath.caching.keymove.checked_busy";
    internal const string WitnessBusyInstrument = "uipath.caching.keymove.witness_busy";
    internal const string ContractBrokenInstrument = "uipath.caching.keymove.contract_broken";
    internal const string FillNotStoredInstrument = "uipath.caching.keymove.fill_not_stored";
    internal const string WrittenAfterCopyingInstrument = "uipath.caching.keymove.written_after_copying";
    internal const string ReplicaUnconfirmedInstrument = "uipath.caching.keymove.replica_unconfirmed";
    internal const string ReplicaModeUnreadableInstrument = "uipath.caching.keymove.replica_mode_unreadable";
    internal const string SweepPendingInstrument = "uipath.caching.keymove.sweep_pending";
    internal const string InventoryWrittenAfterCopyingInstrument = "uipath.caching.keymove.inventory_written_after_copying";
    internal const string InventoryExpectedUnmappedInstrument = "uipath.caching.keymove.inventory_expected_unmapped";
    internal const string StageInstrument = "uipath.caching.keymove.stage";
    internal const string StageDurableInstrument = "uipath.caching.keymove.stage_durable";
    internal const string StageAgeInstrument = "uipath.caching.keymove.stage_age";
    internal const string StageDurationInstrument = "uipath.caching.keymove.stage_duration";
    internal const string KeysTotalInstrument = "uipath.caching.keymove.keys_total";
    internal const string KeysLeftInstrument = "uipath.caching.keymove.keys_left";
    internal const string LeftoverKeysInstrument = "uipath.caching.keymove.leftover_keys";
    internal const string LeftoverCapInstrument = "uipath.caching.keymove.leftover_cap";

    /// <summary>The kind tag of the in-place leftover keys of registered caches.</summary>
    internal const string InPlaceKind = "in_place";

    /// <summary>The kind tag of the unclaimed leftover keys under the data affix.</summary>
    internal const string UnclaimedKind = "unclaimed";

    /// <summary>The kind tag of the accepted foreign keys.</summary>
    internal const string ForeignKind = "foreign";

    private const string GroupTag = "group";
    private const string CacheTag = "cache";
    private const string StageTag = "stage";
    private const string DirectionTag = "direction";
    private const string HeldTag = "held";
    private const string KindTag = "kind";
    private const string Seconds = "s";

    private static readonly Meter KeyMoveMeter = new(MeterName, typeof(KeyMoveTelemetry).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion);
    private static readonly Counter<long> MarkerOrphans = KeyMoveMeter.CreateCounter<long>(MarkerOrphansInstrument);
    private static readonly Counter<long> ExceptionOperations = KeyMoveMeter.CreateCounter<long>(ExceptionOperationsInstrument);
    private static readonly Counter<long> GateOverrides = KeyMoveMeter.CreateCounter<long>(GateOverridesInstrument);
    private static readonly Counter<long> MarkerCleanupFailures = KeyMoveMeter.CreateCounter<long>(MarkerCleanupFailuresInstrument);
    private static readonly Counter<long> CanaryKeys = KeyMoveMeter.CreateCounter<long>(CanaryKeysInstrument);
    private static readonly Counter<long> CheckedBusy = KeyMoveMeter.CreateCounter<long>(CheckedBusyInstrument);
    private static readonly Counter<long> WitnessBusy = KeyMoveMeter.CreateCounter<long>(WitnessBusyInstrument);
    private static readonly Counter<long> ContractBroken = KeyMoveMeter.CreateCounter<long>(ContractBrokenInstrument);
    private static readonly Counter<long> UnstoredFills = KeyMoveMeter.CreateCounter<long>(FillNotStoredInstrument);
    private static readonly Counter<long> WrittenAfterCopying = KeyMoveMeter.CreateCounter<long>(WrittenAfterCopyingInstrument);
    private static readonly Counter<long> ReplicaUnconfirmed = KeyMoveMeter.CreateCounter<long>(ReplicaUnconfirmedInstrument);
    private static readonly Counter<long> ReplicaModeUnreadable = KeyMoveMeter.CreateCounter<long>(ReplicaModeUnreadableInstrument);
    private static readonly ConcurrentDictionary<string, InventorySnapshot> LastInventory = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<string, double> SweepAges = new(StringComparer.Ordinal);
    private static readonly ObservableGauge<double> SweepPendingGauge = KeyMoveMeter.CreateObservableGauge(SweepPendingInstrument, SweepMeasurements, unit: "s");

    // The gauges hold the last inventory of each group; the instruments are kept alive by the meter.
    private static readonly ObservableGauge<long> WrittenAfterCopyingGauge = KeyMoveMeter.CreateObservableGauge(InventoryWrittenAfterCopyingInstrument, () => Measurements(static snapshot => snapshot.Canary));
    // The leader's view of each group it leads, and the key counts of the dry runs and mover passes; the gauges read them, nothing per cache call writes them.
    private static readonly ConcurrentDictionary<string, StageSnapshot> Stages = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<string, IReadOnlyDictionary<string, long>> KeysTotal = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<(string Group, string Runner), IReadOnlyDictionary<string, long>> KeysLeft = new();
    private static readonly Histogram<double> StageDuration = KeyMoveMeter.CreateHistogram<double>(StageDurationInstrument, Seconds);
    private static readonly ObservableGauge<long> StageGauge = KeyMoveMeter.CreateObservableGauge(StageInstrument, StageMeasurements);
    private static readonly ObservableGauge<long> StageDurableGauge = KeyMoveMeter.CreateObservableGauge(StageDurableInstrument, DurableMeasurements);
    private static readonly ObservableGauge<double> StageAgeGauge = KeyMoveMeter.CreateObservableGauge(StageAgeInstrument, AgeMeasurements, Seconds);
    private static readonly ObservableGauge<long> KeysTotalGauge = KeyMoveMeter.CreateObservableGauge(KeysTotalInstrument, TotalMeasurements);
    private static readonly ObservableGauge<long> KeysLeftGauge = KeyMoveMeter.CreateObservableGauge(KeysLeftInstrument, LeftMeasurements);
    private static readonly ConcurrentDictionary<(string Group, string Kind), (long Keys, long? Cap)> Leftovers = new();
    private static readonly ObservableGauge<long> LeftoverKeysGauge = KeyMoveMeter.CreateObservableGauge(LeftoverKeysInstrument, () => LeftoverMeasurements(static leftover => leftover.Keys));
    private static readonly ObservableGauge<long> LeftoverCapGauge = KeyMoveMeter.CreateObservableGauge(LeftoverCapInstrument, () => LeftoverMeasurements(static leftover => leftover.Cap));
    private static readonly ObservableGauge<long> ExpectedUnmappedGauge = KeyMoveMeter.CreateObservableGauge(InventoryExpectedUnmappedInstrument, () => Measurements(static snapshot => snapshot.ExpectedUnmapped));

    /// <summary>An exception operation applied to the group.</summary>
    public static void CountExceptionOperation(string group, string operation)
    {
        if (ExceptionOperations.Enabled)
        {
            ExceptionOperations.Add(1, new TagList { { "group", group }, { "operation", operation } });
        }
    }

    /// <summary>A step taken with a gate that a stored forcing approval overrode.</summary>
    public static void CountGateOverride(string group, string gate)
    {
        if (GateOverrides.Enabled)
        {
            GateOverrides.Add(1, new TagList { { "group", group }, { "gate", gate } });
        }
    }

    public static void CountCheckedBusy(string group, RecordSide side, string reason)
    {
        var counter = reason == CheckedMoveResult.TokenCapacity ? WitnessBusy : CheckedBusy;
        if (counter.Enabled)
        {
            counter.Add(1, new TagList { { "group", group }, { "side", SideCapabilities.Label(side) }, { "reason", reason } });
        }
    }

    /// <summary>A generated value that an instance move returned to its caller and did not store.</summary>
    public static void CountFillNotStored(string group, string reason)
    {
        if (UnstoredFills.Enabled)
        {
            UnstoredFills.Add(1, new TagList { { "group", group }, { "reason", reason } });
        }
    }

    /// <summary>A durable write whose replica wait ran out of retries or time, so it ended unknown.</summary>
    public static void CountReplicaUnconfirmed(RecordSide side)
    {
        if (ReplicaUnconfirmed.Enabled)
        {
            ReplicaUnconfirmed.Add(1, new TagList { { "side", SideCapabilities.Label(side) } });
        }
    }

    /// <summary>A read of a side's stored replica mode that failed, so the last mode read or the node's probe decided.</summary>
    public static void CountReplicaModeUnreadable(RecordSide side, string error)
    {
        if (ReplicaModeUnreadable.Enabled)
        {
            ReplicaModeUnreadable.Add(1, new TagList { { "side", SideCapabilities.Label(side) }, { "error", error } });
        }
    }

    /// <summary>A write that lost its contract on a side, after which the writer refuses the group.</summary>
    public static void CountContractBroken(string group, RecordSide side)
    {
        if (ContractBroken.Enabled)
        {
            ContractBroken.Add(1, new TagList { { "group", group }, { "side", SideCapabilities.Label(side) } });
        }
    }

    /// <summary>The keys an inventory pass counted as written after every node stopped writing the source side.</summary>
    public static void CountCanaryKeys(string group, long count)
    {
        if (count > 0 && CanaryKeys.Enabled)
        {
            CanaryKeys.Add(count, new TagList { { "group", group } });
        }
    }

    public static void CountMarkerOrphans(string group, int count)
    {
        if (count > 0 && MarkerOrphans.Enabled)
        {
            MarkerOrphans.Add(count, new TagList { { "group", group } });
        }
    }

    /// <summary>A cleanup of a marker after a landed move that failed and left the marker to the sweeper.</summary>
    public static void CountMarkerCleanupFailure(string group)
    {
        if (MarkerCleanupFailures.Enabled)
        {
            MarkerCleanupFailures.Add(1, new TagList { { "group", group } });
        }
    }

    /// <summary>Counts observations of source writes after copying. A key can be observed again in a later pass.</summary>
    public static void CountWrittenAfterCopying(string cache, string group)
    {
        if (WrittenAfterCopying.Enabled)
        {
            WrittenAfterCopying.Add(1, new TagList { { "cache", cache }, { "group", group } });
        }
    }

    /// <summary>Stores the last inventory's values for the gauges; the canary is null when copying is unknown.</summary>
    public static void RecordInventory(string group, long? writtenAfterCopying, long expectedUnmapped)
    {
        _ = WrittenAfterCopyingGauge;
        _ = ExpectedUnmappedGauge;
        LastInventory[group] = new InventorySnapshot(writtenAfterCopying, expectedUnmapped);
    }

    /// <summary>The leftover keys of one kind the gate's last source inventory found and the cap that applies, per group; the kind is <see cref="InPlaceKind"/>, <see cref="UnclaimedKind"/> or <see cref="ForeignKind"/>.</summary>
    public static void RecordLeftovers(string group, long keys, long? cap, string kind = InPlaceKind)
    {
        _ = (LeftoverKeysGauge, LeftoverCapGauge);
        Leftovers[(group, kind)] = (keys, cap);
    }

    public static void RecordSweepPending(string group, TimeSpan? age)
    {
        _ = SweepPendingGauge;
        if (age is { } pending)
        {
            SweepAges[group] = pending.TotalSeconds;
        }
        else
        {
            SweepAges.TryRemove(group, out _);
        }
    }

    /// <summary>The stage the leader read for the group, with how long ago the group entered it; null when the entry time is unknown.</summary>
    public static void RecordStage(string group, string stage, string direction, string held, bool durable, TimeSpan? age)
    {
        _ = (StageGauge, StageDurableGauge, StageAgeGauge);
        Stages[group] = new StageSnapshot(stage, direction, held, durable, age?.TotalSeconds);
    }

    /// <summary>The time the group spent in the stage it left, from the stored entry times of that stage and the next.</summary>
    public static void RecordStageDuration(string group, string stage, string direction, TimeSpan spent)
    {
        if (StageDuration.Enabled)
        {
            StageDuration.Record(spent.TotalSeconds, new TagList { { GroupTag, group }, { StageTag, stage }, { DirectionTag, direction } });
        }
    }

    /// <summary>The keys the leader's dry run found to move, per cache; an empty map clears the gauge.</summary>
    public static void RecordKeysTotal(string group, IReadOnlyDictionary<string, long> perCache)
    {
        _ = KeysTotalGauge;
        if (perCache.Count == 0)
        {
            KeysTotal.TryRemove(group, out _);
            return;
        }

        KeysTotal[group] = perCache;
    }

    /// <summary>The keys the last full pass of one mover runner found and did not move, per cache.</summary>
    public static void RecordKeysLeft(string group, string runner, IReadOnlyDictionary<string, long> perCache)
    {
        _ = KeysLeftGauge;
        KeysLeft[(group, runner)] = perCache;
    }

    public static void ForgetKeysLeft(string group, string runner) => KeysLeft.TryRemove((group, runner), out _);

    /// <summary>Drops what only the group's leader reports, when this node stops leading it.</summary>
    public static void ForgetLeader(string group)
    {
        Stages.TryRemove(group, out _);
        KeysTotal.TryRemove(group, out _);
        foreach (var key in Leftovers.Keys.Where(key => key.Group == group))
        {
            Leftovers.TryRemove(key, out _);
        }
    }

    /// <summary>Drops every series of a group that is gone or done and swept.</summary>
    public static void ForgetGroup(string group)
    {
        ForgetLeader(group);
        foreach (var key in KeysLeft.Keys.Where(key => key.Group == group))
        {
            KeysLeft.TryRemove(key, out _);
        }
    }

    private static IEnumerable<Measurement<long>> StageMeasurements() =>
        Stages.Select(entry => new Measurement<long>(1, new KeyValuePair<string, object?>(GroupTag, entry.Key), new KeyValuePair<string, object?>(StageTag, entry.Value.Stage), new KeyValuePair<string, object?>(DirectionTag, entry.Value.Direction), new KeyValuePair<string, object?>(HeldTag, entry.Value.Held)));

    private static IEnumerable<Measurement<long>> DurableMeasurements() =>
        Stages.Select(entry => new Measurement<long>(entry.Value.Durable ? 1 : 0, new KeyValuePair<string, object?>(GroupTag, entry.Key)));

    private static IEnumerable<Measurement<double>> AgeMeasurements()
    {
        foreach (var (group, stage) in Stages)
        {
            if (stage.AgeSeconds is { } age)
            {
                yield return new Measurement<double>(age, new KeyValuePair<string, object?>(GroupTag, group), new KeyValuePair<string, object?>(StageTag, stage.Stage), new KeyValuePair<string, object?>(DirectionTag, stage.Direction));
            }
        }
    }

    private static IEnumerable<Measurement<long>> TotalMeasurements() =>
        KeysTotal.SelectMany(group => group.Value.Select(cache => CacheMeasurement(group.Key, cache.Key, cache.Value)));

    // Runners of one group on this node are summed per cache; other nodes report their own runners.
    private static IEnumerable<Measurement<long>> LeftMeasurements() =>
        KeysLeft.SelectMany(runner => runner.Value.Select(cache => (runner.Key.Group, Cache: cache.Key, cache.Value)))
            .GroupBy(entry => (entry.Group, entry.Cache))
            .Select(sum => CacheMeasurement(sum.Key.Group, sum.Key.Cache, sum.Sum(entry => entry.Value)));

    private static Measurement<long> CacheMeasurement(string group, string cache, long value) =>
        new(value, new KeyValuePair<string, object?>(GroupTag, group), new KeyValuePair<string, object?>(CacheTag, cache));

    // A kind with no limit has no cap to report.
    private static IEnumerable<Measurement<long>> LeftoverMeasurements(Func<(long Keys, long? Cap), long?> valueOf) =>
        Leftovers.Where(entry => valueOf(entry.Value) is not null).Select(entry => new Measurement<long>(valueOf(entry.Value)!.Value, new KeyValuePair<string, object?>(GroupTag, entry.Key.Group), new KeyValuePair<string, object?>(KindTag, entry.Key.Kind)));

    private static IEnumerable<Measurement<double>> SweepMeasurements() =>
        SweepAges.Select(entry => new Measurement<double>(entry.Value, new KeyValuePair<string, object?>("group", entry.Key)));

    private static IEnumerable<Measurement<long>> Measurements(Func<InventorySnapshot, long?> valueOf)
    {
        foreach (var (group, snapshot) in LastInventory)
        {
            if (valueOf(snapshot) is { } value)
            {
                yield return new Measurement<long>(value, new KeyValuePair<string, object?>("group", group));
            }
        }
    }

    private readonly record struct InventorySnapshot(long? Canary, long ExpectedUnmapped);

    private sealed record StageSnapshot(string Stage, string Direction, string Held, bool Durable, double? AgeSeconds);
}
