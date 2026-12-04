using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>A socket for an admitted WATCH transaction. It belongs to one primary and never reconnects or follows a redirect.</summary>
internal sealed class RecoveryWatchConnection(IConnectionMultiplexer connection, IServer server) : IAsyncDisposable
{
    public IServer Server { get; set; } = server;

    public static async Task<RecoveryWatchConnection> OpenAsync(ConfigurationOptions configuration, EndPoint endpoint, CancellationToken cancellationToken)
    {
        // This connection has exactly one local task. Disable topology discovery and subscriptions
        // while keeping the caller's command aliases, credentials and TLS settings.
        configuration.ServiceName = null;
        configuration.ConfigurationChannel = string.Empty;
        configuration.CommandMap = ConfigurationOptions.Parse(configuration.CommandMap + ",$CLUSTER=").CommandMap;
        configuration.EndPoints.Clear();
        configuration.EndPoints.Add(endpoint);
        configuration.BacklogPolicy = BacklogPolicy.FailFast;
        configuration.ConfigCheckSeconds = 0;
        configuration.TopologyRefreshSeconds = 0;
        configuration.AbortOnConnectFail = true;
        configuration.ConnectRetry = 0;
        configuration.AllowAdmin = true;
        var configureSocket = configuration.BeforeSocketConnect;
        var opened = 0;
        configuration.BeforeSocketConnect = (at, type, socket) =>
        {
            if (type != ConnectionType.Interactive || Interlocked.Exchange(ref opened, 1) != 0)
            {
                socket.Dispose();
                return;
            }

            configureSocket?.Invoke(at, type, socket);
        };

        var connecting = ConnectionMultiplexer.ConnectAsync(configuration);
        var mux = await SideConnections.AwaitAsync(connecting, cancellationToken).ConfigureAwait(false);
        try
        {
            return new RecoveryWatchConnection(mux, mux.GetServer(endpoint));
        }
        catch
        {
            await mux.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public ValueTask DisposeAsync() => connection.DisposeAsync();
}
