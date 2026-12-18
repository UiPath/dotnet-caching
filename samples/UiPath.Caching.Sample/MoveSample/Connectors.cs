using System.Net;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Sample.MoveSample;

/// <summary>A connector whose database puts the app's hash-tagged prefix before every key; an instance move reads its source through one.</summary>
public sealed class PrefixedConnector(IRedisConnector inner, string prefix) : IRedisConnector, IRedisConnectorDecorator
{
    public event EventHandler? OnConnectionFailed
    {
        add => inner.OnConnectionFailed += value;
        remove => inner.OnConnectionFailed -= value;
    }

    public event EventHandler? OnConnectionRestored
    {
        add => inner.OnConnectionRestored += value;
        remove => inner.OnConnectionRestored -= value;
    }

    public event EventHandler? OnReconnected
    {
        add => inner.OnReconnected += value;
        remove => inner.OnReconnected -= value;
    }

    public IRedisConnector Inner => inner;

    public string Prefix => prefix;

    public bool IsConnected => inner.IsConnected;

    public Version Version => inner.Version;

    public IDatabase Database => inner.Database.WithKeyPrefix(prefix);

    public ISubscriber Subscriber => inner.Subscriber;

    public void ForceReconnect() => inner.ForceReconnect();

    public EndPoint[] GetEndPoints(bool configuredOnly = false) => inner.GetEndPoints(configuredOnly);

    public IEnumerable<IServer> GetPrimaries() => inner.GetPrimaries();

    public ValueTask ConnectAsync(CancellationToken cancellationToken = default) => inner.ConnectAsync(cancellationToken);

    public void Dispose() => inner.Dispose();
}

/// <summary>A connector over a multiplexer the sample opened itself, for the old server.</summary>
public sealed class MultiplexerConnector(IConnectionMultiplexer redis) : IRedisConnector
{
    public event EventHandler? OnConnectionFailed
    {
        add { /* Expected: the multiplexer reconnects on its own, so this connector raises no event. */ }
        remove { /* Expected: nothing is attached. */ }
    }

    public event EventHandler? OnConnectionRestored
    {
        add { /* Expected: this connector raises no event. */ }
        remove { /* Expected: nothing is attached. */ }
    }

    public event EventHandler? OnReconnected
    {
        add { /* Expected: this connector raises no event. */ }
        remove { /* Expected: nothing is attached. */ }
    }

    public bool IsConnected => redis.IsConnected;

    public Version Version => Primaries().First().Version;

    public IDatabase Database => redis.GetDatabase();

    public ISubscriber Subscriber => redis.GetSubscriber();

    public void ForceReconnect()
    {
        // The multiplexer reconnects on its own.
    }

    public EndPoint[] GetEndPoints(bool configuredOnly = false) => redis.GetEndPoints(configuredOnly);

    public IEnumerable<IServer> GetPrimaries() => Primaries();

    public void Dispose()
    {
        // The multiplexer is shared with the older client and disposed with the app.
    }

    private IEnumerable<IServer> Primaries() => redis.GetServers().Where(server => !server.IsReplica);
}
