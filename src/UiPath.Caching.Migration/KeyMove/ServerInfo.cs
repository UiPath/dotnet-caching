namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Reads <c>INFO</c> over the application connection. The client refuses the command there without allowAdmin, so the same text is then read through a script, which the move needs anyway. The script is sent to the server being read, with no key, so it runs on that node of a cluster or on a replica as well.</summary>
internal static class ServerInfo
{
    private const string InfoScript = "return redis.call('INFO', unpack(ARGV))";

    // The connections whose client refused INFO, each with that refusal: they ask the script from then on, not the command first.
    private static readonly ConditionalWeakTable<IConnectionMultiplexer, Exception> Scripted = [];

    /// <summary>The generation of a primary, or null when it is not one or the text names no process or replication history.</summary>
    internal static async Task<ServerGeneration?> GenerationAsync(IServer server, CancellationToken cancellationToken)
    {
        var info = await ReadAsync(server, [], cancellationToken).ConfigureAwait(false);
        return ConnectionProof.InfoField(info, "role:") == "master"
            && ConnectionProof.InfoField(info, "run_id:") is { Length: > 0 } runId
            && ConnectionProof.InfoField(info, "master_replid:") is { Length: > 0 } replicationId
            ? new ServerGeneration(runId, replicationId)
            : null;
    }

    /// <summary>The run id of the server, or null when it does not name one.</summary>
    internal static async Task<string?> RunIdAsync(IServer server, CancellationToken cancellationToken) =>
        ConnectionProof.InfoField(await ReadAsync(server, ["server"], cancellationToken).ConfigureAwait(false), "run_id:") is { Length: > 0 } runId ? runId : null;

    /// <summary>
    /// The text <c>INFO</c> gives, of the sections named or of the default ones. When the client refuses the command for want of admin mode the text comes from a script, and when
    /// the server refuses the script too (an ACL, a command map, a service without scripting) the read fails with a <see cref="RedisCommandException"/> that carries the admin
    /// refusal as its inner exception, so <see cref="RedisUtils.IsAdminModeRequired"/> still names it. Every other failure is thrown as it is.
    /// </summary>
    internal static async Task<string?> ReadAsync(IServer server, object[] sections, CancellationToken cancellationToken)
    {
        var connection = server.Multiplexer;
        if (!Scripted.TryGetValue(connection, out var refusal))
        {
            try
            {
                return (string?)await server.ExecuteAsync("INFO", sections).WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (RedisUtils.IsAdminModeRequired(ex))
            {
                refusal = ex;
                Scripted.TryAdd(connection, ex);
            }
        }

        try
        {
            object[] arguments = [InfoScript, 0, .. sections];
            return (string?)await server.ExecuteAsync("EVAL", arguments).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsScriptRefusal(ex))
        {
            throw new RedisCommandException($"INFO needs admin mode and the server refuses the script that reads it too: {ex.Message}", refusal);
        }
    }

    // The client or the server says the script may not run: not a failure of the read, a decision about the connection.
    private static bool IsScriptRefusal(Exception ex) => ex switch
    {
        RedisCommandException => true,
        RedisServerException server => server.Message.StartsWith("NOPERM", StringComparison.Ordinal)
            || server.Message.StartsWith("NOSCRIPT", StringComparison.Ordinal)
            || server.Message.Contains("unknown command", StringComparison.OrdinalIgnoreCase)
            || server.Message.Contains("disabled", StringComparison.OrdinalIgnoreCase)
            || server.Message.Contains("not allowed", StringComparison.OrdinalIgnoreCase),
        _ => false,
    };
}
