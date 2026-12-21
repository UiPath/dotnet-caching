namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Reads the <c>INFO</c> that names a server's process and replication history over the application connection. The client refuses <c>INFO</c> there without allowAdmin, so the same text is then read through a script, which the move needs anyway.</summary>
internal static class ServerIdentity
{
    private const string InfoScript = "return redis.call('INFO', unpack(ARGV))";

    // The connections whose client refused INFO: each asks the script from then on, not the command first.
    private static readonly ConditionalWeakTable<IConnectionMultiplexer, object> Scripted = [];

    /// <summary>The generation of a primary, or null when it is not one or the text names no process or replication history.</summary>
    internal static async Task<ServerGeneration?> GenerationAsync(IServer server, CancellationToken cancellationToken)
    {
        var info = await InfoAsync(server, [], cancellationToken).ConfigureAwait(false);
        return ConnectionProof.InfoField(info, "role:") == "master"
            && ConnectionProof.InfoField(info, "run_id:") is { Length: > 0 } runId
            && ConnectionProof.InfoField(info, "master_replid:") is { Length: > 0 } replicationId
            ? new ServerGeneration(runId, replicationId)
            : null;
    }

    /// <summary>The run id of the server, or null when it does not name one.</summary>
    internal static async Task<string?> RunIdAsync(IServer server, CancellationToken cancellationToken) =>
        ConnectionProof.InfoField(await InfoAsync(server, ["server"], cancellationToken).ConfigureAwait(false), "run_id:") is { Length: > 0 } runId ? runId : null;

    private static async Task<string?> InfoAsync(IServer server, object[] sections, CancellationToken cancellationToken)
    {
        var connection = server.Multiplexer;
        if (!Scripted.TryGetValue(connection, out _))
        {
            try
            {
                return (string?)await server.ExecuteAsync("INFO", sections).WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (RedisUtils.IsAdminModeRequired(ex))
            {
                Scripted.TryAdd(connection, new object());
            }
        }

        object[] arguments = [InfoScript, 0, .. sections];
        return (string?)await server.ExecuteAsync("EVAL", arguments).WaitAsync(cancellationToken).ConfigureAwait(false);
    }
}
