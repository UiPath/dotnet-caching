using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The second read of a snap that holds a windowed frame: the value and its TTL from one transaction on the master.</summary>
internal static class KeyMoveFrameRead
{
    internal const int SlotScriptRetryMinutes = 5;
    private const CommandFlags Master = CommandFlags.DemandMaster;
    private const string WrongType = "WRONGTYPE";
    private const string SlotTransactionNotCommitted = "The slot snapshot transaction did not commit.";

    private const string BatchSnapshotScript = """
        local result = {}
        for i, key in ipairs(KEYS) do
            local value = redis.pcall('GET', key)
            if type(value) == 'table' then
                if string.sub(value.err, 1, 9) ~= 'WRONGTYPE' then return redis.error_reply(value.err) end
                result[i] = {false, -3}
            elseif not value then
                result[i] = {false, -2}
            else
                result[i] = {value, redis.call('PTTL', key)}
            end
        end
        return result
        """;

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
        return Snapshot(bytes, left, clock.GetElapsedTime(sent), clock.GetUtcNow());
    }

    /// <summary>Read each value and its TTL atomically, on the primary that owns this slot.</summary>
    public static async Task<KeyMoveSnap[]> AtomicSlotAsync(IDatabase db, RedisKey[] keys, TimeProvider clock)
    {
        var sent = clock.GetTimestamp();
        var results = (RedisResult[]?)await db.ScriptEvaluateAsync(BatchSnapshotScript, keys, flags: Master).ConfigureAwait(false)
            ?? throw new InvalidOperationException("The slot snapshot script returned no results.");
        var elapsed = clock.GetElapsedTime(sent);
        var at = clock.GetUtcNow();
        return Array.ConvertAll(results, result => DecodeSlotEntry(result, elapsed, at));
    }

    /// <summary>The same read as <see cref="AtomicSlotAsync"/> without a script, for a server that refuses scripts: one MULTI of GET and PTTL for the slot's keys.</summary>
    public static async Task<KeyMoveSnap[]> AtomicSlotTransactionAsync(IDatabase db, RedisKey[] keys, TimeProvider clock)
    {
        var transaction = db.CreateTransaction();
        var values = new Task<RedisValue>[keys.Length];
        var lives = new Task<TimeSpan?>[keys.Length];
        for (var i = 0; i < keys.Length; i++)
        {
            values[i] = transaction.StringGetAsync(keys[i], Master);
            lives[i] = transaction.KeyTimeToLiveAsync(keys[i], Master);
        }

        try
        {
            var sent = clock.GetTimestamp();
            if (!await transaction.ExecuteAsync(Master).ConfigureAwait(false))
            {
                throw new InvalidOperationException(SlotTransactionNotCommitted);
            }

            var elapsed = clock.GetElapsedTime(sent);
            var at = clock.GetUtcNow();
            var snapshots = new KeyMoveSnap[keys.Length];
            for (var i = 0; i < keys.Length; i++)
            {
                snapshots[i] = await DecodeTransactionEntryAsync(values[i], lives[i], elapsed, at).ConfigureAwait(false);
            }

            return snapshots;
        }
        catch
        {
            Array.ForEach(values, TaskObservation.Forget);
            Array.ForEach(lives, TaskObservation.Forget);
            throw;
        }
    }

    private static async Task<KeyMoveSnap> DecodeTransactionEntryAsync(Task<RedisValue> value, Task<TimeSpan?> life, TimeSpan elapsed, DateTimeOffset at)
    {
        try
        {
            return Snapshot((byte[]?)await value.ConfigureAwait(false), await life.ConfigureAwait(false), elapsed, at);
        }
        catch (RedisServerException ex) when (ex.Message.StartsWith(WrongType, StringComparison.Ordinal))
        {
            return Atomic(KeyMoveSnap.Of(ReadOutcome.Unreadable));
        }
    }

    private static KeyMoveSnap DecodeSlotEntry(RedisResult result, TimeSpan elapsed, DateTimeOffset at)
    {
        var pair = (RedisResult[]?)result ?? throw new InvalidOperationException("The slot snapshot script returned an empty row.");
        var ttl = (long)pair[1];
        return ttl switch
        {
            -3 => Atomic(KeyMoveSnap.Of(ReadOutcome.Unreadable)),
            -2 => Atomic(KeyMoveSnap.Of(ReadOutcome.Absent)),
            _ => Snapshot((byte[]?)pair[0], ttl == -1 ? null : TimeSpan.FromMilliseconds(ttl), elapsed, at),
        };
    }

    private static KeyMoveSnap Snapshot(byte[]? bytes, TimeSpan? left, TimeSpan elapsed, DateTimeOffset at)
    {
        if (bytes is null)
        {
            return Atomic(KeyMoveSnap.Of(ReadOutcome.Absent));
        }

        if (left is not { } life)
        {
            return new KeyMoveSnap(ReadOutcome.Found, bytes, -1, at) { Atomic = true };
        }

        // The entire round trip gives a conservative bound on how much of the observed TTL remains.
        var ttlMs = (long)Math.Floor((life - elapsed).TotalMilliseconds);
        return ttlMs < 1 ? Atomic(KeyMoveSnap.Of(ReadOutcome.Absent)) : new KeyMoveSnap(ReadOutcome.Found, bytes, ttlMs, at) { Atomic = true };
    }

    private static KeyMoveSnap Atomic(KeyMoveSnap snap) => snap with { Atomic = true };
}
