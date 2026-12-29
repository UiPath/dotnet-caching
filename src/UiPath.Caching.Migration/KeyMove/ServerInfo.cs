namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Reads <c>INFO</c> over the application connection. The client refuses the command there without allowAdmin, so the same text is then read through a script, which the move needs anyway. The script is sent to the server being read, with no key, so it runs on that node of a cluster or on a replica as well.</summary>
internal static class ServerInfo
{
    private const string InfoScript = "return redis.call('INFO', unpack(ARGV))";

    // The connections whose client refused INFO, each with that refusal: they ask the script from then on, not the command first.
    private static readonly ConditionalWeakTable<IConnectionMultiplexer, Exception> Scripted = [];

    // The connections whose INFO goes over another one with admin mode, since their server may refuse the script.
    private static readonly ConditionalWeakTable<IConnectionMultiplexer, InfoRoute> Routes = [];

    /// <summary>Reads what the application connection of the route may not ask over the move's own connection, and never through a script.</summary>
    internal static void ReadOver(InfoRoute route) => Routes.AddOrUpdate(route.Application, route);

    /// <summary>Ends <see cref="ReadOver"/>, unless another route has taken its place.</summary>
    internal static void EndReadOver(InfoRoute route)
    {
        if (Routes.TryGetValue(route.Application, out var current) && current == route)
        {
            Routes.Remove(route.Application);
        }
    }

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
        RunIdOf(await ReadAsync(server, ["server"], cancellationToken).ConfigureAwait(false));

    /// <summary>
    /// The run id of the process that answers this very connection, for a cursor or a pass that is bound to it. Null also when the run id came over another connection and that one may be on another process, as
    /// during a failover behind one host name. A replica shows nothing that tells its process, so a run id that came over another connection is refused there and the caller goes to the primary.
    /// </summary>
    internal static async Task<string?> BoundRunIdAsync(IServer server, CancellationToken cancellationToken)
    {
        var (info, route) = await ReadRoutedAsync(server, ["server"], cancellationToken).ConfigureAwait(false);
        if (RunIdOf(info) is not { } runId || route is not var (over, own, refusal))
        {
            return RunIdOf(info);
        }

        if (server.IsReplica)
        {
            throw new RedisCommandException("The run id of a replica needs admin mode on the connection that scans it.", refusal);
        }

        return await over.IsSameProcessAsync(server, own, runId, cancellationToken).ConfigureAwait(false) ? runId : null;
    }

    /// <summary>
    /// The text <c>INFO</c> gives, of the sections named or of the default ones. When the client refuses the command for want of admin mode the text comes from a script, and when
    /// the server refuses the script too (an ACL, a command map, a service without scripting) the read fails with a <see cref="RedisCommandException"/> that carries the admin
    /// refusal as its inner exception, so <see cref="RedisUtils.IsAdminModeRequired"/> still names it. Every other failure is thrown as it is.
    /// </summary>
    internal static async Task<string?> ReadAsync(IServer server, object[] sections, CancellationToken cancellationToken) =>
        (await ReadRoutedAsync(server, sections, cancellationToken).ConfigureAwait(false)).Info;

    // The text, with the route when another connection gave it.
    private static async Task<(string? Info, Routed? Route)> ReadRoutedAsync(IServer server, object[] sections, CancellationToken cancellationToken)
    {
        var connection = server.Multiplexer;
        if (!Scripted.TryGetValue(connection, out var refusal))
        {
            try
            {
                return ((string?)await server.ExecuteAsync("INFO", sections).WaitAsync(cancellationToken).ConfigureAwait(false), null);
            }
            catch (Exception ex) when (RedisUtils.IsAdminModeRequired(ex))
            {
                refusal = ex;
                Scripted.TryAdd(connection, ex);
            }
        }

        if (Routes.TryGetValue(connection, out var route) && route.OwnServer(server) is { } own)
        {
            return (await ReadPlainAsync(own, sections, cancellationToken).ConfigureAwait(false), new Routed(route, own, refusal));
        }

        try
        {
            object[] arguments = [InfoScript, 0, .. sections];
            return ((string?)await server.ExecuteAsync("EVAL", arguments).WaitAsync(cancellationToken).ConfigureAwait(false), null);
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            throw new RedisCommandException($"INFO needs admin mode and the server refuses the script that reads it too: {ex.Message}", refusal);
        }
    }

    private static string? RunIdOf(string? info) => ConnectionProof.InfoField(info, "run_id:") is { Length: > 0 } runId ? runId : null;

    private static async Task<string?> ReadPlainAsync(IServer server, object[] sections, CancellationToken cancellationToken)
    {
        try
        {
            return (string?)await server.ExecuteAsync("INFO", sections).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException ex)
        {
            // A new connection took its place during the read, which is a lost connection for the caller.
            throw new RedisConnectionException(ConnectionFailureType.ConnectionDisposed, CommandFlags.None, ex.Message, ex);
        }
    }

    // The refusal is that of the application connection.
    private sealed record Routed(InfoRoute Route, IServer Own, Exception Refusal);
}
