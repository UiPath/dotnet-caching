namespace UiPath.Caching.Redis;

public sealed partial class RedisConnector
{
    [LoggerMessage(Level = LogLevel.Debug, Message = "The wait for a first reply from the server did not finish.")]
    private static partial void LogHandshakeWaitFailed(ILogger logger, Exception exception);

    /// <summary>Waits for one reply from each connected server, so the client has left its handshake before a command is sent.</summary>
    private async ValueTask WaitForHandshakeEndAsync(IConnectionMultiplexer multiplexer, CancellationToken cancellationToken)
    {
        // The client reports the connect from inside its reader, which then still writes on that connection. A transaction with a
        // condition sent in that gap keeps the write lock while it waits for replies only that reader can bring, until the timeout.
        // A reply is read after the handshake's, so one round trip closes the gap. Any failure ends the wait quietly.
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
            LogHandshakeWaitFailed(_logger, ex);
        }
    }
}
