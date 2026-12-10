using System.Net;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Redis;

namespace UiPath.Caching.KeyMove;

// Dedicated connections keep WAIT from blocking ordinary operations.
internal sealed class SideConnections : IAsyncDisposable
{
    private readonly IDatabase _src;
    private readonly IDatabase _dst;
    private readonly KeyMoveStateOptions _options;
    private readonly IAsyncDisposable? _owned;
    private readonly Func<RecordSide, EndPoint, CancellationToken, Task<RecoveryWatchConnection>>? _openRecoveryWatch;
    private ConnectionChanges? _changes;

    internal SideConnections(
        IDatabase src,
        IDatabase dst,
        KeyMoveStateOptions options,
        IAsyncDisposable? owned = null,
        Func<RecordSide, EndPoint, CancellationToken, Task<RecoveryWatchConnection>>? openRecoveryWatch = null)
    {
        _src = src;
        _dst = dst;
        _options = options;
        _owned = owned;
        _openRecoveryWatch = openRecoveryWatch;
    }

    public static async Task<SideConnections> OpenAsync(IRedisConnector src, IRedisConnector dst, KeyMoveStateOptions options, string sourcePrefix, string destinationPrefix, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(src);
        ArgumentNullException.ThrowIfNull(dst);
        ArgumentNullException.ThrowIfNull(options);
        var srcMux = await ConnectAsync(src, options, cancellationToken).ConfigureAwait(false);
        try
        {
            var dstMux = await ConnectAsync(dst, options, cancellationToken).ConfigureAwait(false);
            return new SideConnections(
                Prefixed(srcMux.GetDatabase(src.Database.Database), sourcePrefix),
                Prefixed(dstMux.GetDatabase(dst.Database.Database), destinationPrefix),
                options,
                new Owned(srcMux, dstMux),
                OpenRecoveryWatchAsync);
        }
        catch
        {
            await srcMux.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        async Task<RecoveryWatchConnection> OpenRecoveryWatchAsync(RecordSide side, EndPoint endpoint, CancellationToken ct)
        {
            var connector = side == RecordSide.Src ? src : dst;
            var configuration = await ConfigurationOfAsync(connector, ct).ConfigureAwait(false);
            return await RecoveryWatchConnection.OpenAsync(configuration, endpoint, ct).ConfigureAwait(false);
        }
    }

    public IDatabase Barrier(RecordSide side) => side == RecordSide.Src ? _src : _dst;

    public Task<RecoveryWatchConnection> WatchControlAsync(RecordSide side, EndPoint endpoint, CancellationToken cancellationToken) =>
        _openRecoveryWatch?.Invoke(side, endpoint, cancellationToken) ??
        Task.FromException<RecoveryWatchConnection>(new RedisException("The original Redis configuration is unavailable for admitted WATCH."));

    public ClaimStore Claim(RecordSide side, MovePlacement placement, SideCapabilities caps)
    {
        ArgumentNullException.ThrowIfNull(placement);
        ArgumentNullException.ThrowIfNull(caps);
        return new ClaimStore(Barrier(side), placement.Claim(side).Key, caps.UseScripts(SideCapabilities.Label(side)), caps.Version)
        {
            AllowScriptFallback = false,
            BarrierRetries = _options.BarrierRetries,
            BarrierTimeout = _options.BarrierWait,
        };
    }

    public GenerationReader Generations() => new(side => Barrier(side).Multiplexer, () => Volatile.Read(ref _changes));

    public void Attach(ConnectionChanges changes)
    {
        ArgumentNullException.ThrowIfNull(changes);
        changes.Watch(_src.Multiplexer, RecordSide.Src);
        changes.Watch(_dst.Multiplexer, RecordSide.Dst);
        Volatile.Write(ref _changes, changes);
    }

    public ValueTask DisposeAsync() => _owned?.DisposeAsync() ?? ValueTask.CompletedTask;

    internal static async Task<T> AwaitAsync<T>(Task<T> connect, CancellationToken cancellationToken)
        where T : class, IConnectionMultiplexer
    {
        try
        {
            var multiplexer = await connect.WaitAsync(cancellationToken).ConfigureAwait(false);
            await ConnectionHandshake.WaitAsync(multiplexer, null, cancellationToken).ConfigureAwait(false);
            return multiplexer;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _ = DisposeLateAsync(connect);
            throw;
        }
    }

    internal static async Task DisposeLateAsync<T>(Task<T> connect)
        where T : class, IConnectionMultiplexer
    {
        try
        {
            await (await connect.ConfigureAwait(false)).DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The connect failed or the dispose did: there is no connection left to own, and nobody waits for this task.
        }
    }

    // A connect can finish after cancellation, so dispose it when that happens.
    internal static async Task<IConnectionMultiplexer> ConnectAsync(IRedisConnector connector, KeyMoveStateOptions options, CancellationToken cancellationToken)
    {
        var configuration = await ConfigurationOfAsync(connector, cancellationToken).ConfigureAwait(false);
        configuration.AllowAdmin = true;

        // WAIT blocks its connection for the barrier time; a command timeout below that would fail every barrier on a slow replica.
        var milliseconds = (int)(options.BarrierWait + TimeSpan.FromSeconds(5)).TotalMilliseconds;
        configuration.AsyncTimeout = Math.Max(configuration.AsyncTimeout, milliseconds);
        configuration.SyncTimeout = Math.Max(configuration.SyncTimeout, milliseconds);
        return await AwaitAsync(ConnectionMultiplexer.ConnectAsync(configuration), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>A copy of the connector's configuration: the configured options of a <see cref="RedisConnector"/>, or those its connection was made with.</summary>
    internal static async Task<ConfigurationOptions> ConfigurationOfAsync(IRedisConnector connector, CancellationToken cancellationToken) => connector is RedisConnector redis
        ? (await redis.CreateConfigurationAsync(cancellationToken).ConfigureAwait(false)).Clone()
        : ConfigurationOptions.Parse(connector.Database.Multiplexer.Configuration);

    /// <summary>The database under a connector's view, so a key prefix the connector applies is not applied twice.</summary>
    internal static IDatabase Raw(IDatabase database) => database.Multiplexer.GetDatabase(database.Database);

    /// <summary>A database of a connection the move opened, with the connection prefix of its side; a prefix of its own is not added twice.</summary>
    internal static IDatabase Prefixed(IDatabase database, string prefix) => prefix.Length == 0 ? database : database.WithKeyPrefix(prefix);

    private sealed class Owned(IConnectionMultiplexer first, IConnectionMultiplexer second) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await first.DisposeAsync().ConfigureAwait(false);
            await second.DisposeAsync().ConfigureAwait(false);
        }
    }
}
