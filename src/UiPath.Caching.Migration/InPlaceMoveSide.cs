using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed class InPlaceMoveSide<T> : IMoveSide<T>
    where T : class
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private readonly IKeyMovePlane _plane;
    private readonly string _group;
    private readonly Func<string, string> _key;
    private readonly Func<string, bool>? _mappable;
    private readonly TimeProvider _clock;
    private readonly IKeyMoveSource<T>? _layout;
    private readonly bool _cacheNulls;

    public InPlaceMoveSide(IKeyMovePlane plane, string group, Func<string, string> key, IKeyMoveCodec<T> codec, Func<string, bool>? mappable, TimeProvider clock, IKeyMoveSource<T>? layout = null, bool cacheNulls = false)
    {
        _plane = plane ?? throw new ArgumentNullException(nameof(plane));
        _group = group;
        _key = key ?? throw new ArgumentNullException(nameof(key));
        ArgumentNullException.ThrowIfNull(codec);
        _layout = layout;
        _cacheNulls = cacheNulls;
        Codec = layout is null ? codec : new SourceMoveCodec<T>(layout, cacheNulls);
        Layout = layout is null ? null : new MoveScripts.SourceLayout(layout.MoveWriteScript, layout.MoveMatchScript, layout is IKeyMoveSourceExpiry { MoveWriteSetsExpiry: true });
        _mappable = mappable;
        _clock = clock ?? throw new ArgumentNullException(nameof(clock));
    }

    public IKeyMoveCodec<T> Codec { get; }

    public MoveScripts.SourceLayout? Layout { get; }

    public bool IsAvailable => _plane.Data is { } data && data.IsConnected();

    // The data view becomes available when the library starts.
    private KeyMoveData Data => _plane.Data ?? throw new InvalidOperationException("The key move data view is not available.");

    public string Key(string logical) => _key(logical);

    public bool Maps(string logical) => _mappable?.Invoke(logical) != false && _layout?.OwnsMoveKey(Key(logical)) != false;

    public async ValueTask<KeyMoveSnap> SnapshotAsync(string logical, CancellationToken cancellationToken)
    {
        try
        {
            if (_layout is { } layout)
            {
                return await ReadLayoutAsync(layout, logical, cancellationToken).ConfigureAwait(false);
            }

            var data = Data;
            var read = await data.Db.StringGetWithExpiryAsync(Key(logical), Master).ConfigureAwait(false);
            if (read.Value.IsNull)
            {
                return KeyMoveSnap.Of(ReadOutcome.Absent);
            }

            var bytes = (byte[]?)read.Value ?? [];

            // A windowed frame is read again in one transaction, and only that snap is handed on.
            if (KeyMoveFrameRead.Needed(bytes))
            {
                return await KeyMoveFrameRead.AtomicSnapAsync(data.Db, Key(logical), _clock).ConfigureAwait(false);
            }

            var ttl = read.Expiry is { } left ? (long)Math.Ceiling(left.TotalMilliseconds) : MoveScripts.NoExpiry;
            return new KeyMoveSnap(ReadOutcome.Found, bytes, ttl, _clock.GetUtcNow());
        }
        catch (RedisServerException ex) when (ex.Message.Contains("WRONGTYPE", StringComparison.OrdinalIgnoreCase))
        {
            return KeyMoveSnap.Of(ReadOutcome.Unreadable);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return KeyMoveSnap.Of(ReadOutcome.Unavailable);
        }
    }

    public async ValueTask<bool?> ExistsAsync(string logical, CancellationToken cancellationToken)
    {
        try
        {
            return await Data.Db.KeyExistsAsync(Key(logical), Master).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    public Task<RedisValue> ControlIdAsync(string logical)
    {
        var data = Data;
        return data.Db.HashGetAsync(ControlOf(data, Key(logical)), "id", Master);
    }

    public Task<long> SetAsync(string logical, string id, RedisValue bytes, long px, bool onlyIfAbsent)
    {
        var data = Data;
        var key = Key(logical);
        return data.Scripts.SourceSetAsync(key, ControlOf(data, key), id, bytes, px, onlyIfAbsent, Layout);
    }

    public Task<long> DeleteAsync(string logical, string id)
    {
        var data = Data;
        var key = Key(logical);
        return data.Scripts.SourceDeleteAsync(key, ControlOf(data, key), id);
    }

    public Task<long> CompareDeleteAsync(string logical, string id, RedisValue expected, Func<bool>? owned = null)
    {
        var data = Data;
        var key = Key(logical);
        return data.Scripts.CompareDeleteAsync(key, ControlOf(data, key), id, expected, owned, Layout);
    }

    public Task<bool> CreateAsync(string logical, RedisValue bytes, long px) =>
        Data.Db.StringSetAsync(Key(logical), bytes, px < 0 ? null : TimeSpan.FromMilliseconds(px), When.NotExists, Master);

    private async ValueTask<KeyMoveSnap> ReadLayoutAsync(IKeyMoveSource<T> layout, string logical, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var snapshot = await layout.ReadMoveSnapshotAsync(logical, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        return SourceMoveValue<T>.Capture(snapshot, _clock.GetUtcNow(), _cacheNulls);
    }

    private RedisKey ControlOf(KeyMoveData data, string key) => data.Names.ControlFor(_group, key);
}
