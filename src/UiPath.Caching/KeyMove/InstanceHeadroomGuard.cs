using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>
/// Pauses the copy before the instance it writes to runs out of memory: every primary of that side must keep the reserve free and stay under the
/// ceiling share of its limit. Forward the copy writes to the destination; in reverse it writes to the source and frees the destination, so a full
/// destination never pauses the reverse copy.
/// </summary>
/// <remarks>
/// The start gate refuses only clear misfits; this guard is the protection while the copy runs. A reading stands for one interval, and for no time
/// while the copy goes on within one reserve of the pause, so near the limit the mover reads before each key. It fails closed: an unreadable reading, a
/// primary with no used bytes or a negative limit, and a reading with no primary all pause. A limit of zero is maxmemory 0, which has no limit, so it never pauses. It sets no hold, so writes and transitions go on. One guard serves
/// one mover, whose steps never overlap, so it takes no lock.
/// </remarks>
/// <param name="read">The memory of one side's primaries, read on the dedicated admin connection.</param>
internal sealed class InstanceHeadroomGuard(Func<RecordSide, CancellationToken, Task<IReadOnlyList<PrimaryMemory>>> read, InstanceMoverOptions options, TimeProvider time)
{
    internal const string PausedAlert = "instance_mover_paused";
    internal const string ResumedAlert = "instance_mover_resumed";
    internal const string LowHeadroom = "headroom";
    internal const string UnknownHeadroom = "headroom_unknown";

    private readonly Reading[] _sides = [new(), new()];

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
        var verdict = Evaluate(readings, options, side);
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

    internal static HeadroomVerdict Evaluate(IReadOnlyList<PrimaryMemory> readings, InstanceMoverOptions options, RecordSide side = RecordSide.Dst)
    {
        var label = SideCapabilities.Label(side);
        if (readings.Count == 0)
        {
            return new(UnknownHeadroom, $"{label}:no_reading", false);
        }

        var verdict = new HeadroomVerdict(null, $"{label}:headroom_ok", false);
        foreach (var primary in readings)
        {
            if (primary.MaxBytes is not >= 0 || primary.UsedBytes is not >= 0)
            {
                return new(UnknownHeadroom, $"{label}:{primary.Endpoint}:capacity_unavailable", false);
            }

            if (primary.MaxBytes == 0)
            {
                // maxmemory 0: no limit, so the primary always has room.
                continue;
            }

            var used = primary.UsedBytes.Value;
            var limit = primary.MaxBytes.Value;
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
