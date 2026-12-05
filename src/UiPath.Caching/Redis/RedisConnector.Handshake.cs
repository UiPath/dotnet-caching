namespace UiPath.Caching.Redis;

public sealed partial class RedisConnector
{
    [LoggerMessage(Level = LogLevel.Debug, Message = "The wait for a first reply from the server did not finish.")]
    private static partial void LogHandshakeWaitFailed(ILogger logger, Exception exception);

    private ValueTask WaitForHandshakeEndAsync(IConnectionMultiplexer multiplexer, CancellationToken cancellationToken) =>
        ConnectionHandshake.WaitAsync(multiplexer, exception => LogHandshakeWaitFailed(_logger, exception), cancellationToken);
}
