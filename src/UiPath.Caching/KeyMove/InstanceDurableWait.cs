using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The replica wait of a durable write: WAIT 1 on the effect's connection, retried within the retries and the budget.</summary>
/// <param name="waitOnce">One WAIT with its timeout in milliseconds on the side's effect connection; null for a side that cannot wait.</param>
/// <param name="changes">The connection changes of both instances: a wait confirms only when the effect's connection did not change since the mark.</param>
internal sealed class InstanceDurableWait(Func<RecordSide, Func<RedisKey, long, Task<bool>>?> waitOnce, ConnectionChanges changes, InstanceDurableWaitOptions options, TimeProvider time)
    : IReplicaWait
{
    private const long Open = long.MinValue;

    private readonly int[] _failures = new int[2];
    private readonly long[] _stoppedAt = [Open, Open];

    public bool KnownFailing(RecordSide side)
    {
        if (waitOnce(side) is null)
        {
            return true;
        }

        // Once the recheck time passed, the first caller re-stamps the stop and its write is the one that tries the side again.
        var stopped = Volatile.Read(ref _stoppedAt[(int)side]);
        if (stopped == Open)
        {
            return false;
        }

        return time.GetElapsedTime(stopped) < options.Recheck || Interlocked.CompareExchange(ref _stoppedAt[(int)side], time.GetTimestamp(), stopped) != stopped;
    }

    public long Mark(RecordSide side) => side == RecordSide.Src ? changes.SourceCurrent : changes.DestinationCurrent;

    public async Task<bool> ConfirmAsync(RecordSide side, RedisKey key, long mark, CancellationToken cancellationToken)
    {
        var confirmed = waitOnce(side) is { } wait && await WaitAsync(wait, side, key, mark, cancellationToken).ConfigureAwait(false);
        Record(side, confirmed);
        return confirmed;
    }

    /// <summary>Takes the durability probe's reading of a side: a confirmed wait reopens it, a failed one stops it; a reading that says nothing of WAIT changes nothing.</summary>
    public void Observe(InstanceDurabilityReading reading)
    {
        ArgumentNullException.ThrowIfNull(reading);
        if (reading.WaitConfirmed)
        {
            Record(reading.Side, confirmed: true);
        }
        else if (InstanceDurabilityProbe.SaysWaitFails(reading.Reason))
        {
            Volatile.Write(ref _stoppedAt[(int)reading.Side], time.GetTimestamp());
        }
    }

    private async Task<bool> WaitAsync(Func<RedisKey, long, Task<bool>> wait, RecordSide side, RedisKey key, long mark, CancellationToken cancellationToken)
    {
        var started = time.GetTimestamp();
        for (var attempt = 0; attempt <= options.Retries; attempt++)
        {
            var left = options.Budget - time.GetElapsedTime(started);
            if ((attempt > 0 && left <= TimeSpan.Zero) || changes.ChangedSince(side, mark))
            {
                return false;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var timeout = Math.Clamp((long)Math.Ceiling(Math.Min(options.Timeout.TotalMilliseconds, Math.Max(left.TotalMilliseconds, 1))), 1, MoveScripts.MaxReplicaWaitMilliseconds);
            try
            {
                if (await wait(key, timeout).WaitAsync(cancellationToken).ConfigureAwait(false))
                {
                    // A WAIT on a connection that replaced the effect's one answers at once with the connected replicas: no proof.
                    return !changes.ChangedSince(side, mark);
                }
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                // Not confirmed: the next attempt, or an unknown outcome.
            }
        }

        return false;
    }

    private void Record(RecordSide side, bool confirmed)
    {
        if (confirmed)
        {
            Interlocked.Exchange(ref _failures[(int)side], 0);
            Volatile.Write(ref _stoppedAt[(int)side], Open);
            return;
        }

        KeyMoveTelemetry.CountReplicaUnconfirmed(side);
        if (Interlocked.Increment(ref _failures[(int)side]) >= options.FailuresToStop)
        {
            Volatile.Write(ref _stoppedAt[(int)side], time.GetTimestamp());
        }
    }
}
