using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Pauses the copy before the instance it writes to runs out of memory: every primary of that side must keep the reserve free and stay under the ceiling share of its limit. Forward it checks the destination; in reverse the source, so a full destination never pauses the reverse copy.</summary>
internal sealed class InstanceHeadroomGuard(Func<RecordSide, CancellationToken, Task<IReadOnlyList<PrimaryMemory>>> read, InstanceMoverOptions options, TimeProvider time)
{
    internal const string PausedAlert = "instance_mover_paused";
    internal const string ResumedAlert = "instance_mover_resumed";
    internal const string LowHeadroom = "headroom";
    internal const string UnknownHeadroom = "headroom_unknown";

    private readonly Reading[] _sides = [new(), new()];

    /// <summary>The configured capacity per primary of a side, which takes precedence over the limit of the reading; null, or a null answer, keeps the reading's.</summary>
    public Func<RecordSide, long?>? CapacityBytes { get; init; }

    /// <summary>Whether the last reading of <paramref name="side"/> stood within one reserve of the pause threshold.</summary>
    public bool IsNearReserve(RecordSide side) => _sides[(int)side].Near;

    /// <summary>Null while the copy that writes to <paramref name="side"/> may go on, else <see cref="LowHeadroom"/> or <see cref="UnknownHeadroom"/>.</summary>
    public async Task<string?> PauseReasonAsync(RecordSide side, CancellationToken cancellationToken)
    {
        var held = _sides[(int)side];
        if (held.At is { } at && !held.Near && time.GetElapsedTime(at) < options.HeadroomInterval)
        {
            return held.Reason;
        }

        IReadOnlyList<PrimaryMemory> readings;
        try
        {
            readings = await read(side, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            readings = [];
        }

        held.At = time.GetTimestamp();
        var verdict = Evaluate(readings, options, side, CapacityBytes?.Invoke(side));
        if (verdict.Reason is not null && held.Reason is null)
        {
            options.Report?.Invoke(PausedAlert, verdict.Detail);
        }
        else if (verdict.Reason is null && held.Reason is not null)
        {
            options.Report?.Invoke(ResumedAlert, verdict.Detail);
        }

        held.Reason = verdict.Reason;
        held.Near = verdict.Near;
        return verdict.Reason;
    }

    internal static HeadroomVerdict Evaluate(IReadOnlyList<PrimaryMemory> readings, InstanceMoverOptions options, RecordSide side = RecordSide.Dst, long? capacityBytes = null)
    {
        var label = SideCapabilities.Label(side);
        if (readings.Count == 0)
        {
            return new(UnknownHeadroom, $"{label}:no_reading", false);
        }

        var verdict = new HeadroomVerdict(null, $"{label}:headroom_ok", false);
        foreach (var primary in readings)
        {
            var max = capacityBytes ?? primary.MaxBytes;
            if (max is not >= 0 || primary.UsedBytes is not >= 0)
            {
                return new(UnknownHeadroom, $"{label}:{primary.Endpoint}:capacity_unavailable", false);
            }

            if (max == 0)
            {
                // maxmemory 0: no limit, so the primary always has room.
                continue;
            }

            var used = primary.UsedBytes.Value;
            var limit = max.Value;
            var free = limit - used;
            var ceiling = options.HeadroomCeilingFraction * limit;
            if (free < options.HeadroomReserveBytes || used >= ceiling)
            {
                verdict = new(LowHeadroom, string.Create(CultureInfo.InvariantCulture, $"{label}:{primary.Endpoint}:free_bytes={free},reserve_bytes={options.HeadroomReserveBytes},limit_bytes={limit}"), false);
            }
            else if (verdict.Reason is null && (free < 2 * options.HeadroomReserveBytes || used + options.HeadroomReserveBytes >= ceiling))
            {
                verdict = verdict with { Near = true };
            }
        }

        return verdict;
    }

    private sealed class Reading
    {
        public long? At { get; set; }

        public string? Reason { get; set; }

        public bool Near { get; set; }
    }
}
