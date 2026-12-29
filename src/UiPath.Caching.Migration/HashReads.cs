using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The reads of a hash cache's two sides that the key move client and the promotion share: the snapshot of one primary, the existence probe, and the union read.</summary>
internal sealed class HashReads<T>(KeyMoveHashClientParts<T> parts)
    where T : class
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private const int DecidingPage = 10;

    /// <summary>A hash that is cached empty on the standard side is the answer when that side caches nulls; on the in-place side it is a miss. A read never applies the caps of a promotion.</summary>
    public static HashRead<T> Interpret(HashSnap snap, IKeyMoveHashCodec<T> codec, bool authoritativeNull = false, string[]? fields = null)
    {
        if (snap.Kind != ReadOutcome.Found)
        {
            return HashRead<T>.Of(snap.Kind) with { NotAsked = snap.NotAsked };
        }

        if (snap.Tagged)
        {
            return HashRead<T>.Of(ReadOutcome.Unreadable);
        }

        var decoded = Decode(snap, codec);
        return decoded.Class switch
        {
            DecodeClass.Null when authoritativeNull && codec.CachesNulls => new HashRead<T>(ReadOutcome.Absent, null, null) { Stops = true },
            DecodeClass.Expired or DecodeClass.Null => HashRead<T>.Of(ReadOutcome.Absent),
            DecodeClass.Unreadable => RecoverFields(snap, codec, fields),
            _ => new HashRead<T>(ReadOutcome.Found, new Dictionary<string, T?>(decoded.Fields, StringComparer.Ordinal), Expiration(snap), decoded.Metadata, decoded.Version),
        };
    }

    public static HashRead<T> RecoverFields(HashSnap snap, IKeyMoveHashCodec<T> codec, string[]? fields)
    {
        if (fields is null || snap.Entries is null || snap.Tagged)
        {
            return HashRead<T>.Of(ReadOutcome.Unreadable);
        }

        // Use the field names' bytes before the codec decodes names, since an invalid name can decode to a valid one.
        var selected = new HashSet<RedisValue>(fields.Select(static field => (RedisValue)Encoding.UTF8.GetBytes(field)));
        var recovered = new Dictionary<string, T?>(StringComparer.Ordinal);
        IDictionary<string, string?>? metadata = null;
        long version = 0;
        var selectedFieldExists = false;
        foreach (var entry in snap.Entries)
        {
            if (KnownFieldNames.IsSystemField(entry.Name))
            {
                var system = Decode(snap with { Entries = [entry] }, codec);
                metadata ??= system.Metadata;
                version = system.Version != 0 ? system.Version : version;
                continue;
            }

            if (!selected.Contains((RedisValue)(ReadOnlyMemory<byte>)entry.Name))
            {
                continue;
            }

            selectedFieldExists = true;
            var decoded = Decode(snap with { Entries = [entry] }, codec);
            var name = entry.Name.ToString();
            if (decoded.Fields.TryGetValue(name, out var value))
            {
                recovered.TryAdd(name, value);
            }
        }

        return selectedFieldExists && recovered.Count == 0
            ? HashRead<T>.Of(ReadOutcome.Unreadable)
            : new HashRead<T>(ReadOutcome.Found, recovered, Expiration(snap), metadata, version, Uncached: true);
    }

    public ValueTask At(SchedulePointStep step) => parts.Schedule.AtAsync(step);

    /// <summary>The fields and the remaining life of a hash, together: one transaction on a primary, or two commands on a replica.</summary>
    public async ValueTask<HashSnap> SnapAsync(KeyMoveData? data, string key, bool replica, SchedulePointStep step, CancellationToken cancellationToken, int? cap = null, bool propagateFailures = false, bool measureCappedTtl = false)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (data is null || !data.IsConnected())
        {
            return HashSnap.Of(ReadOutcome.Unavailable);
        }

        await At(step).ConfigureAwait(false);
        try
        {
            if (cap is { } most && await CheckCapAsync(data, key, most, measureCappedTtl).ConfigureAwait(false) is { } capped)
            {
                return capped;
            }

            HashEntry[] entries;
            TimeSpan? left;
            if (replica)
            {
                var all = data.Db.HashGetAllAsync(key, CommandFlags.PreferReplica);
                var life = data.Db.KeyTimeToLiveAsync(key, CommandFlags.PreferReplica);
                entries = await all.ConfigureAwait(false);
                left = await life.ConfigureAwait(false);
            }
            else
            {
                var transaction = data.Db.CreateTransaction();
                var all = transaction.HashGetAllAsync(key, Master);
                var life = transaction.KeyTimeToLiveAsync(key, Master);
                if (!await transaction.ExecuteAsync(Master).ConfigureAwait(false))
                {
                    return HashSnap.Of(ReadOutcome.Unavailable);
                }

                entries = await all.ConfigureAwait(false);
                left = await life.ConfigureAwait(false);
            }

            if (entries.Length == 0)
            {
                return HashSnap.Of(ReadOutcome.Absent);
            }

            return new HashSnap(ReadOutcome.Found, entries, TtlMilliseconds(left), parts.Clock.GetUtcNow(), entries.Length);
        }
        catch (RedisServerException ex) when (ex.Message.Contains("WRONGTYPE", StringComparison.OrdinalIgnoreCase))
        {
            return HashSnap.Of(ReadOutcome.Unreadable);
        }
        catch (Exception ex) when (!propagateFailures && (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested))
        {
            return HashSnap.Of(ReadOutcome.Unavailable);
        }
    }

    /// <summary>A hash that holds only the first field a whole read stops at, or the last one where it passes them all; it tells what reads make of the key without the whole hash or its life.</summary>
    public async ValueTask<HashSnap> DecidingFieldAsync(KeyMoveData? data, string key, IKeyMoveHashCodec<T> codec, SchedulePointStep step, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (data is null || !data.IsConnected())
        {
            return HashSnap.Of(ReadOutcome.Unavailable);
        }

        await At(step).ConfigureAwait(false);
        try
        {
            var snap = HashSnap.Of(ReadOutcome.Absent);
            await foreach (var entry in data.Db.HashScanAsync(key, pageSize: DecidingPage, flags: Master).WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                snap = new HashSnap(ReadOutcome.Found, [entry], -1, default, 1);
                if (!Interpret(snap, codec, authoritativeNull: true).FallsThrough)
                {
                    break;
                }
            }

            return snap;
        }
        catch (RedisServerException ex) when (ex.Message.Contains("WRONGTYPE", StringComparison.OrdinalIgnoreCase))
        {
            return HashSnap.Of(ReadOutcome.Unreadable);
        }
        catch (Exception ex) when (RedisUtils.IsPermissionError(ex) || RedisUtils.IsUnsupportedCommand(ex))
        {
            // The whole read needs other commands, which the server may allow.
            return await SnapAsync(data, key, replica: false, step, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return HashSnap.Of(ReadOutcome.Unavailable);
        }
    }

    public ValueTask<bool?> ExistsAsync(KeyMoveData? data, string key, SchedulePointStep step, CancellationToken cancellationToken, bool propagateFailures = false) =>
        KeyExistence.ExistsAsync(null, data, key, parts.Schedule, step, propagateFailures, cancellationToken);

    /// <summary>The type of a key on its primary, <see cref="RedisType.None"/> when it is absent; null when there is no answer.</summary>
    public async ValueTask<RedisType?> TypeAsync(KeyMoveData? data, string key, SchedulePointStep step, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (data is null || !data.IsConnected())
        {
            return null;
        }

        await At(step).ConfigureAwait(false);
        try
        {
            return await data.Db.KeyTypeAsync(key, Master).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    /// <summary>N on a replica, N on the master, then L and N on the master again: a replica miss is never a miss before the primary agrees, and forward N is the destination.</summary>
    public async ValueTask<HashReadStep<T>> ReadUnionAsync(string key, bool withSource, string[]? fields, CancellationToken cancellationToken)
    {
        var n = parts.StandardKey(key);
        var first = Interpret(await SnapAsync(parts.Destination, n, replica: true, SchedulePointStep.ReadDestination, cancellationToken).ConfigureAwait(false), parts.Standard, authoritativeNull: true, fields: fields);
        if (!first.FallsThrough)
        {
            return HashReadStep<T>.Of(first);
        }

        var master = Interpret(await SnapAsync(parts.Destination, n, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), parts.Standard, authoritativeNull: true, fields: fields);
        if (!master.FallsThrough || !withSource)
        {
            return HashReadStep<T>.Of(master);
        }

        var snap = await SnapAsync(parts.Source, parts.InPlaceKey(key), replica: false, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false);
        var source = Interpret(snap, parts.InPlace, fields: fields);
        if (source.Kind != ReadOutcome.Absent)
        {
            return HashReadStep<T>.Of(source.OfInPlace(snap));
        }

        return HashReadStep<T>.Of(Interpret(await SnapAsync(parts.Destination, n, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), parts.Standard, authoritativeNull: true, fields: fields));
    }

    private static DateTimeOffset? Expiration(HashSnap snap) => snap.TtlMs < 0 ? null : snap.At.AddMilliseconds(snap.TtlMs);

    private static long TtlMilliseconds(TimeSpan? life) => life is { } span ? (long)Math.Ceiling(span.TotalMilliseconds) : -1;

    private static DecodedHash<T> Decode(HashSnap snap, IKeyMoveHashCodec<T> codec)
    {
        try
        {
            return codec.DecodeFields(snap.Stored(), capped: false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return DecodedHash<T>.Of(DecodeClass.Unreadable, snap.Entries?.Length ?? 0);
        }
    }

    // A hash with no field is absent, and one above the cap is reported without being read, with the life it had when its fields were counted; null when the hash is to be read.
    private static async ValueTask<HashSnap?> CheckCapAsync(KeyMoveData data, string key, int most, bool measureTtl)
    {
        long length;
        TimeSpan? life = null;
        if (measureTtl)
        {
            var transaction = data.Db.CreateTransaction();
            var counted = transaction.HashLengthAsync(key, Master);
            var left = transaction.KeyTimeToLiveAsync(key, Master);
            if (!await transaction.ExecuteAsync(Master).ConfigureAwait(false))
            {
                return HashSnap.Of(ReadOutcome.Unavailable);
            }

            length = await counted.ConfigureAwait(false);
            life = await left.ConfigureAwait(false);
        }
        else
        {
            length = await data.Db.HashLengthAsync(key, Master).ConfigureAwait(false);
        }

        if (length == 0)
        {
            return HashSnap.Of(ReadOutcome.Absent);
        }

        return length <= most ? null : new HashSnap(ReadOutcome.Found, null, TtlMilliseconds(life), default, length, TooLarge: true);
    }
}
