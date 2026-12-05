using StackExchange.Redis;

namespace UiPath.Caching.Redis;

internal static class ConnectionHandshake
{
    /// <summary>Waits for one reply from each connected server, so the client has left its handshake before a command is sent.</summary>
    public static async ValueTask WaitAsync(IConnectionMultiplexer multiplexer, Action<Exception>? onFailure, CancellationToken cancellationToken)
    {
        // The client reports the connect from inside its reader, so a conditional transaction sent in that gap stalls until the timeout; a reply read after the handshake's closes it.
        try
        {
            List<Task>? pings = null;
            foreach (var endpoint in multiplexer.GetEndPoints())
            {
                var server = multiplexer.GetServer(endpoint);
                if (server.IsConnected)
                {
                    (pings ??= []).Add(server.PingAsync());
                }
            }

            if (pings is null)
            {
                return;
            }

            var replies = Task.WhenAll(pings);
            replies.Forget();
            await replies.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            onFailure?.Invoke(ex);
        }
    }
}
