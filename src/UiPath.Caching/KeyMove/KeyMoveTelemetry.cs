using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace UiPath.Caching.KeyMove;

internal static class KeyMoveTelemetry
{
    public const string MeterName = "UiPath.Caching.KeyMove";

    private static readonly Meter KeyMoveMeter = new(MeterName);
    private static readonly Counter<long> MarkerOrphans = KeyMoveMeter.CreateCounter<long>("cache.keymove.marker_orphans");
    private static readonly Counter<long> ExceptionOperations = KeyMoveMeter.CreateCounter<long>("cache.keymove.exception_operations");
    private static readonly Counter<long> GateOverrides = KeyMoveMeter.CreateCounter<long>("cache.keymove.gate_overrides");
    private static readonly Counter<long> MarkerCleanupFailures = KeyMoveMeter.CreateCounter<long>("cache.keymove.marker_cleanup_failures");
    private static readonly Counter<long> CanaryKeys = KeyMoveMeter.CreateCounter<long>("cache.keymove.canary_keys");
    private static readonly Counter<long> CheckedBusy = KeyMoveMeter.CreateCounter<long>("cache.keymove.checked_busy");
    private static readonly Counter<long> WitnessBusy = KeyMoveMeter.CreateCounter<long>("cache.keymove.witness_busy");
    private static readonly Counter<long> ContractBroken = KeyMoveMeter.CreateCounter<long>("cache.keymove.contract_broken");
    private static readonly Counter<long> WrittenAfterCopying = KeyMoveMeter.CreateCounter<long>("cache.keymove.written_after_copying");
    private static readonly Counter<long> ReplicaUnconfirmed = KeyMoveMeter.CreateCounter<long>("cache.keymove.replica_unconfirmed");
    private static readonly ConcurrentDictionary<string, InventorySnapshot> LastInventory = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<string, double> SweepAges = new(StringComparer.Ordinal);
    private static readonly ObservableGauge<double> SweepPendingGauge = KeyMoveMeter.CreateObservableGauge("cache.keymove.sweep_pending", SweepMeasurements, unit: "s");

    // The gauges hold the last inventory of each group; the instruments are kept alive by the meter.
    private static readonly ObservableGauge<long> WrittenAfterCopyingGauge = KeyMoveMeter.CreateObservableGauge("cache.keymove.inventory_written_after_copying", () => Measurements(static snapshot => snapshot.Canary));
    private static readonly ObservableGauge<long> ExpectedUnmappedGauge = KeyMoveMeter.CreateObservableGauge("cache.keymove.inventory_expected_unmapped", () => Measurements(static snapshot => snapshot.ExpectedUnmapped));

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

    /// <summary>A durable write whose replica wait ran out of retries or time, so it ended unknown.</summary>
    public static void CountReplicaUnconfirmed(RecordSide side)
    {
        if (ReplicaUnconfirmed.Enabled)
        {
            ReplicaUnconfirmed.Add(1, new TagList { { "side", SideCapabilities.Label(side) } });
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
}
