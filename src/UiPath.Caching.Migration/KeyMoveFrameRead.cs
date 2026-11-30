using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The second read of a snap that holds a windowed frame: the value and its TTL from one transaction on the master.</summary>
internal static class KeyMoveFrameRead
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    /// <summary>Whether the first three bytes look like a windowed frame: a hint to read again, never a verdict.</summary>
    public static bool Needed(byte[]? bytes) => bytes is not null && EntryFrame.LooksWindowed(bytes);

    /// <summary>MULTI, GET, PTTL, EXEC on the master. The TTL is the answered one less the time since the send, and <c>At</c> is the time the reply was processed.</summary>
    public static async ValueTask<KeyMoveSnap> AtomicSnapAsync(IDatabase db, RedisKey key, TimeProvider clock)
    {
        var transaction = db.CreateTransaction();
        var value = transaction.StringGetAsync(key, Master);
        var ttl = transaction.KeyTimeToLiveAsync(key, Master);
        var sent = clock.GetTimestamp();
        if (!await transaction.ExecuteAsync(Master).ConfigureAwait(false))
        {
            return Atomic(KeyMoveSnap.Of(ReadOutcome.Unavailable));
        }

        var bytes = (byte[]?)await value.ConfigureAwait(false);
        var left = await ttl.ConfigureAwait(false);
        var elapsed = clock.GetElapsedTime(sent);
        var at = clock.GetUtcNow();
        if (bytes is null)
        {
            return Atomic(KeyMoveSnap.Of(ReadOutcome.Absent));
        }

        if (left is not { } life)
        {
            return new KeyMoveSnap(ReadOutcome.Found, bytes, -1, at) { Atomic = true };
        }

        // The elapsed time holds the wait before the server ran the command too, so this is the least life the key may have left.
        var ttlMs = (long)Math.Floor((life - elapsed).TotalMilliseconds);
        return ttlMs < 1 ? Atomic(KeyMoveSnap.Of(ReadOutcome.Absent)) : new KeyMoveSnap(ReadOutcome.Found, bytes, ttlMs, at) { Atomic = true };
    }

    private static KeyMoveSnap Atomic(KeyMoveSnap snap) => snap with { Atomic = true };
}
