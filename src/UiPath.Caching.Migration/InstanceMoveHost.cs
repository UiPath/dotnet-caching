using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The data plane of an instance move on this node: the witness, writer and breaker of its caches, each instance on connections of their own, and each group's transport.</summary>
internal sealed class InstanceMoveHost : IInstanceMoveRuntime, IHostedService, IAsyncDisposable
{
    private static readonly TimeSpan FenceLife = TimeSpan.FromHours(1);

    private readonly KeyMoveNode _node;
    private readonly ConnectionChanges _effectChanges;
    private readonly KeyMoveData _srcData;
    private readonly KeyMoveData _dstData;
    private readonly IReadOnlyDictionary<string, InstanceTransport> _transports;
    private readonly Owned _owned;

    private InstanceMoveHost(InstanceHostOptions options, KeyMoveNode node, MovePlacement placement, Parts parts, Connections effects, IReadOnlyDictionary<string, InstanceTransport> transports, Owned owned)
    {
        Options = options;
        _node = node;
        _transports = transports;
        _owned = owned;
        _effectChanges = owned.Add(new ConnectionChanges(Array.Empty<IConnectionMultiplexer>()));
        _effectChanges.Watch(effects.Src, RecordSide.Src);
        _effectChanges.Watch(effects.Dst, RecordSide.Dst);
        _srcData = new KeyMoveData(effects.Database(RecordSide.Src), parts.EffectScripts.Src, placement.Names(RecordSide.Src), () => _effectChanges.SourceCurrent, () => effects.Src.IsConnected);
        _dstData = new KeyMoveData(effects.Database(RecordSide.Dst), parts.EffectScripts.Dst, placement.Names(RecordSide.Dst), () => _effectChanges.DestinationCurrent, () => effects.Dst.IsConnected);
        Witness = parts.Reads;
        Breaker = parts.Breaker;
        Writer = new InstanceWriter(parts.Effects, parts.Breaker, FenceLife);
    }

    public InstanceWitness Witness { get; }

    public InstanceWriter Writer { get; }

    public InstanceSourceBreaker Breaker { get; }

    public InstanceHostOptions Options { get; }

    /// <summary>Opens the connections of both instances, probes them, and builds the parts; the router's own connector is the destination.</summary>
    public static async Task<InstanceMoveHost> OpenAsync(InstanceHostOptions options, KeyMoveNode node, IReadOnlyDictionary<string, InstanceListening> listening, TimeProvider time, CancellationToken cancellationToken)
    {
        var src = options.Move.Source;
        var dst = options.Destination;
        await src.ConnectAsync(cancellationToken).ConfigureAwait(false);
        await dst.ConnectAsync(cancellationToken).ConfigureAwait(false);
        var owned = new Owned();
        try
        {
            var views = owned.Add(await MoveViews.CreateAsync(options.Move, dst, string.Empty, RedisReadFrom.Master, options.DestinationReadFrom, keyMoveConfigured: false, options.Logger, cancellationToken).ConfigureAwait(false));
            var prefix = node.Setup.LibraryPrefix;
            var srcCaps = await SideProbe.ProbeConnectorAsync(src, prefix, prefix + "*", cancellationToken).ConfigureAwait(false);
            var dstCaps = await SideProbe.ProbeConnectorAsync(dst, prefix, prefix + "*", cancellationToken).ConfigureAwait(false);
            var placement = new MovePlacement(views, options.App, prefix, srcCaps, dstCaps, IsCluster(dst), IsCluster(src));
            var barriers = owned.Add(await SideConnections.OpenAsync(src, dst, node.Setup.State, views.SourcePrefix, cancellationToken).ConfigureAwait(false));
            barriers.Attach(views.Changes);
            var generations = barriers.Generations();
            var reads = owned.Add(await Connections.OpenPairAsync(src, dst, views.SourcePrefix, null, cancellationToken).ConfigureAwait(false));
            var effects = owned.Add(await Connections.OpenPairAsync(src, dst, views.SourcePrefix, node.Setup.State, cancellationToken).ConfigureAwait(false));
            var readScripts = SideScripts.On(reads, srcCaps, dstCaps);
            var effectScripts = SideScripts.On(effects, srcCaps, dstCaps);
            InstanceWitness WitnessOn(SideScripts scripts) => new(placement, scripts.Of, generations, time, logger: options.Logger);
            var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions(), time, token => reads.Database(RecordSide.Src).PingAsync().WaitAsync(token), () => reads.Src.IsConnected);
            var transports = listening.ToDictionary(pair => pair.Key, pair => new InstanceTransport(options.DestinationTopics, pair.Value, options.SourceTopics), StringComparer.Ordinal);
            return new InstanceMoveHost(options, node, placement, new Parts(WitnessOn(readScripts), WitnessOn(effectScripts), breaker, effectScripts), effects, transports, owned);
        }
        catch
        {
            await owned.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>The transport of a group of this move; null for any other group.</summary>
    public InstanceTransport? Transport(string group) => _transports.GetValueOrDefault(group);

    /// <summary>This runtime for a group of this move; null for any other group.</summary>
    public IInstanceMoveRuntime? For(string group) => _transports.ContainsKey(group) ? this : null;

    public StateRecord? State(string group) => _node.Monitor.CurrentState(group);

    public InstanceAdmission? Admit(string group) => InstanceAdmission.Enter(_node.Gate, State, group);

    // The control records are sampled by the driver of the move, which this node does not run yet.
    public bool ControlsAgree(string group, string id) => false;

    public KeyMoveData DataOf(RecordSide side) => side == RecordSide.Src ? _srcData : _dstData;

    // Open once built; the router stops it with the library stack.
    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => DisposeAsync().AsTask();

    public ValueTask DisposeAsync() => _owned.DisposeAsync();

    private static bool IsCluster(IRedisConnector connector) =>
        connector.Database.Multiplexer.GetServers().Any(server => server.ServerType == ServerType.Cluster);

    private sealed record Parts(InstanceWitness Reads, InstanceWitness Effects, InstanceSourceBreaker Breaker, SideScripts EffectScripts);

    // The scripts of one connection pair, built once per side.
    private sealed record SideScripts(MoveScripts Src, MoveScripts Dst)
    {
        public static SideScripts On(Connections on, SideCapabilities srcCaps, SideCapabilities dstCaps) => new(
            srcCaps.MoveScriptsOn(on.Database(RecordSide.Src), SideCapabilities.Label(RecordSide.Src)),
            dstCaps.MoveScriptsOn(on.Database(RecordSide.Dst), SideCapabilities.Label(RecordSide.Dst)));

        public MoveScripts Of(RecordSide side) => side == RecordSide.Src ? Src : Dst;
    }

    // A multiplexer per instance, apart from the cache's own; the source database carries the connector prefix.
    private sealed class Connections(IConnectionMultiplexer src, IConnectionMultiplexer dst, int srcDatabase, int dstDatabase, string sourcePrefix) : IAsyncDisposable
    {
        private readonly IDatabase _srcDatabase = sourcePrefix.Length == 0 ? src.GetDatabase(srcDatabase) : src.GetDatabase(srcDatabase).WithKeyPrefix(sourcePrefix);
        private readonly IDatabase _dstDatabase = dst.GetDatabase(dstDatabase);

        public IConnectionMultiplexer Src => src;

        public IConnectionMultiplexer Dst => dst;

        /// <param name="barrier">The state options of the effects, whose replica WAIT needs a command timeout above the barrier wait; null for the reads, which keep the connector's timeouts.</param>
        public static async Task<Connections> OpenPairAsync(IRedisConnector source, IRedisConnector destination, string sourcePrefix, KeyMoveStateOptions? barrier, CancellationToken cancellationToken)
        {
            var srcMux = await ConnectAsync(source, barrier, cancellationToken).ConfigureAwait(false);
            try
            {
                var dstMux = await ConnectAsync(destination, barrier, cancellationToken).ConfigureAwait(false);
                return new Connections(srcMux, dstMux, source.Database.Database, destination.Database.Database, sourcePrefix);
            }
            catch
            {
                await srcMux.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }

        public IDatabase Database(RecordSide side) => side == RecordSide.Src ? _srcDatabase : _dstDatabase;

        public async ValueTask DisposeAsync()
        {
            await src.DisposeAsync().ConfigureAwait(false);
            await dst.DisposeAsync().ConfigureAwait(false);
        }

        private static async Task<IConnectionMultiplexer> ConnectAsync(IRedisConnector connector, KeyMoveStateOptions? barrier, CancellationToken cancellationToken)
        {
            if (barrier is not null)
            {
                return await SideConnections.ConnectAsync(connector, barrier, cancellationToken).ConfigureAwait(false);
            }

            var configuration = await SideConnections.ConfigurationOfAsync(connector, cancellationToken).ConfigureAwait(false);
            return await SideConnections.AwaitAsync(ConnectionMultiplexer.ConnectAsync(configuration), cancellationToken).ConfigureAwait(false);
        }
    }

    // What the host opened, disposed in reverse order.
    private sealed class Owned : IAsyncDisposable
    {
        private readonly List<object> _items = [];

        public T Add<T>(T item)
            where T : class
        {
            _items.Add(item);
            return item;
        }

        public async ValueTask DisposeAsync()
        {
            for (var index = _items.Count - 1; index >= 0; index--)
            {
                if (_items[index] is IAsyncDisposable asynchronous)
                {
                    await asynchronous.DisposeAsync().ConfigureAwait(false);
                }
                else if (_items[index] is IDisposable disposable)
                {
                    disposable.Dispose();
                }
            }

            _items.Clear();
        }
    }
}
