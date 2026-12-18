using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>An application's own connector that forwards to another one and says so through <see cref="IRedisConnectorDecorator"/>.</summary>
internal sealed class DecoratingConnector(IRedisConnector? inner) : IRedisConnector, IRedisConnectorDecorator
{
    public event EventHandler? OnConnectionFailed
    {
        add => inner!.OnConnectionFailed += value;
        remove => inner!.OnConnectionFailed -= value;
    }

    public event EventHandler? OnConnectionRestored
    {
        add => inner!.OnConnectionRestored += value;
        remove => inner!.OnConnectionRestored -= value;
    }

    public event EventHandler? OnReconnected
    {
        add => inner!.OnReconnected += value;
        remove => inner!.OnReconnected -= value;
    }

    public IRedisConnector Inner => inner!;

    public bool IsConnected => inner!.IsConnected;

    public Version Version => inner!.Version;

    public IDatabase Database => inner!.Database;

    public ISubscriber Subscriber => inner!.Subscriber;

    public void ForceReconnect() => inner!.ForceReconnect();

    public EndPoint[] GetEndPoints(bool configuredOnly = false) => inner!.GetEndPoints(configuredOnly);

    public IEnumerable<IServer> GetPrimaries() => inner!.GetPrimaries();

    public ValueTask ConnectAsync(CancellationToken cancellationToken = default) => inner!.ConnectAsync(cancellationToken);

    public void Dispose()
    {
    }
}
