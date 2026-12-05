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
                return await ReadInfoAsync(server, ["server", "replication"], cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is RedisCommandException or RedisServerException)
            {
                // Some compatible servers restrict INFO to a single section.
            }
        }

        return await ReadInfoAsync(server, [], cancellationToken).ConfigureAwait(false);
    }

    public static ServerGeneration? Parse(string? info) =>
        ConnectionProof.InfoField(info, "run_id:") is { Length: > 0 } process &&
        ConnectionProof.InfoField(info, "master_replid:") is { Length: > 0 } replication
            ? new ServerGeneration(process, replication)
            : null;

    public static ServerGeneration? ParsePrimary(string? info) =>
        ConnectionProof.InfoField(info, "role:") == "master" ? Parse(info) : null;

    private static async Task<string?> ReadInfoAsync(IServer server, object[] sections, CancellationToken cancellationToken)
    {
        var read = server.ExecuteAsync("INFO", sections);
        read.Forget();
        return (string?)await read.WaitAsync(cancellationToken).ConfigureAwait(false);
    }
}
