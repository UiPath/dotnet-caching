using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal static class RedisGenerationInfo
{
    public static async Task<string?> ReadAsync(IServer server, CancellationToken cancellationToken)
    {
        if (server.Version.Major >= 7)
        {
            try
            {
                return (string?)await server.ExecuteAsync("INFO", "server", "replication").WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is RedisCommandException or RedisServerException)
            {
                // Some compatible servers restrict INFO to a single section.
            }
        }

        return (string?)await server.ExecuteAsync("INFO").WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    public static ServerGeneration? Parse(string? info) =>
        ConnectionProof.InfoField(info, "run_id:") is { Length: > 0 } process &&
        ConnectionProof.InfoField(info, "master_replid:") is { Length: > 0 } replication
            ? new ServerGeneration(process, replication)
            : null;
}
