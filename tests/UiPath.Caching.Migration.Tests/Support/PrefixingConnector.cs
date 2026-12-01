using System.Net;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>An application's own connector whose database prefixes every key, as WithKeyPrefix does.</summary>
internal sealed class PrefixingConnector(IConnectionMultiplexer mux, string prefix) : IRedisConnector
{
    public event EventHandler? OnConnectionFailed
    {
        add { /* Expected: this connector never raises the event. */ }
        remove { /* Expected: nothing is attached. */ }
    }

    public event EventHandler? OnConnectionRestored
    {
        add { /* Expected: this connector never raises the event. */ }
        remove { /* Expected: nothing is attached. */ }
    }

    public event EventHandler? OnReconnected
    {
        add { /* Expected: this connector never raises the event. */ }
        remove { /* Expected: nothing is attached. */ }
    }

    public bool IsConnected => mux.IsConnected;

    public Version Version => mux.GetServers().First(s => !s.IsReplica).Version;

    public IDatabase Database => mux.GetDatabase().WithKeyPrefix(prefix);

    public ISubscriber Subscriber => mux.GetSubscriber();

    public void ForceReconnect()
    {
    }

    public EndPoint[] GetEndPoints(bool configuredOnly = false) => mux.GetEndPoints(configuredOnly);

    public IEnumerable<IServer> GetPrimaries() => mux.GetServers().Where(s => !s.IsReplica);

    public void Dispose()
    {
    }
}
