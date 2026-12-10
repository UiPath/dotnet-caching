namespace UiPath.Caching.KeyMove;

internal static class InstanceMoveCapacity
{
    internal const string Gate = "instance.capacity";

    /// <param name="capacityBytes">The configured memory of each destination primary, which wins over its maxmemory as in the format move; null reads maxmemory.</param>
    public static IEnumerable<GateFailure> Check(
        InstanceMoveGateSettings settings, IReadOnlyList<InstanceMemoryReading> source, IReadOnlyList<InstanceMemoryReading> destination, InstanceInventory inventory, bool slotEnforced, long? capacityBytes = null)
    {
        if (source.Count == 0 || source.Any(reading => reading.DatasetBytes is not >= 0 || reading.DatasetKeys is not >= 0))
        {
            yield return new GateFailure(Gate, "source_dataset_unavailable");
            yield break;
        }

        if (destination.Count == 0)
        {
            yield return new GateFailure(Gate, "dst:capacity_unavailable");
            yield break;
        }

        var dataset = source.Sum(reading => (decimal)reading.DatasetBytes!.Value);
        foreach (var primary in destination.Select(reading => reading.Memory))
        {
            if (Limit(primary, capacityBytes) is not > 0 || primary.UsedBytes is not >= 0)
            {
                yield return new GateFailure(Gate, $"dst:{primary.Endpoint}:capacity_unavailable");
            }
            else
            {
                var available = (decimal)Limit(primary, capacityBytes)!.Value - primary.UsedBytes.Value;
                if (dataset > (available - settings.CapacityReserveBytes) / settings.CapacityGrowthFactor)
                {
                    yield return new GateFailure(Gate, $"dst:{primary.Endpoint}:insufficient_capacity:per primary:source_bytes={dataset},available_bytes={available}");
                }
            }
        }

        if (slotEnforced && CheckHotSlot(source, destination, inventory, settings.CapacityGrowthFactor, dataset, capacityBytes) is { } hotSlot)
        {
            yield return hotSlot;
        }
    }

    private static long? Limit(PrimaryMemory primary, long? capacityBytes) => capacityBytes ?? primary.MaxBytes;

    private static GateFailure? CheckHotSlot(
        IReadOnlyList<InstanceMemoryReading> source, IReadOnlyList<InstanceMemoryReading> destination, InstanceInventory inventory, decimal growth, decimal dataset, long? capacityBytes)
    {
        var keys = source.Sum(reading => (decimal)reading.DatasetKeys!.Value);
        if (inventory.SlotKeys.Count == 0)
        {
            // Only keys that are counted per slot can be missing from the distribution.
            return inventory.Movable + inventory.Sets + inventory.Streams > 0 ? new GateFailure(Gate, "source_slot_distribution_unavailable") : null;
        }

        if (keys == 0 || dataset == 0)
        {
            return new GateFailure(Gate, "source_average_bytes_unavailable");
        }

        var smallest = destination.Min(reading => Limit(reading.Memory, capacityBytes));
        if (smallest is not > 0 || destination.Any(reading => Limit(reading.Memory, capacityBytes) is not > 0))
        {
            return null; // The per-primary check already reports the unavailable capacity.
        }

        // INFO keyspace supplies the denominator. Count every SCAN repeat toward the hot slot, with no allowance that could hide a misfit.
        var (slot, count) = inventory.SlotKeys.MaxBy(entry => entry.Value);
        // Divide each side by the dataset bytes to keep the arithmetic bounded for any configured growth factor.
        return count / keys > smallest.Value / 5m / growth / dataset
            ? new GateFailure(Gate, $"hot_slot={slot},keys={count},capacity={smallest}")
            : null;
    }
}
