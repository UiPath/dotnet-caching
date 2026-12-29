namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Asks one side whether it gives the run id and the replication id in a plain read, in a transaction and in a script, as the strong evidence needs them.</summary>
internal static class EvidenceProbe
{
    private const string Info = "INFO";
    private const string RunId = "run_id";
    private const string ReplicationId = "master_replid";
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private static readonly string[] LastingCodes = ["ERR ", "EXECABORT"];

    private static readonly TimeSpan AnswerTimeout = TimeSpan.FromSeconds(5);

    /// <summary>The answer of the side; <paramref name="key"/> names the primary that runs the transaction and the script, and nothing is written.</summary>
    public static async Task<EvidenceAnswer> AskAsync(IDatabase database, RedisKey key, TimeProvider time, CancellationToken cancellationToken)
    {
        var asked = AskInTurnAsync(database, key, cancellationToken);
        asked.Forget();
        try
        {
            return await asked.WaitAsync(AnswerTimeout, time, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or ObjectDisposedException || IsRefusal(ex))
        {
            return EvidenceAnswer.None;
        }
    }

    private static async Task<EvidenceAnswer> AskInTurnAsync(IDatabase database, RedisKey key, CancellationToken cancellationToken)
    {
        var plain = await PlainAsync(database, cancellationToken).ConfigureAwait(false);
        if (plain != EvidenceAnswer.Given)
        {
            return plain;
        }

        var transaction = await TransactionAsync(database, key).ConfigureAwait(false);
        return transaction == EvidenceAnswer.Given ? await ScriptAsync(database, key, cancellationToken).ConfigureAwait(false) : transaction;
    }

    private static async Task<EvidenceAnswer> PlainAsync(IDatabase database, CancellationToken cancellationToken)
    {
        var primaries = ClusterServers.Nodes(database.Multiplexer.GetServers()).Where(static server => !server.IsReplica).ToArray();
        if (primaries.Length == 0 || !Array.TrueForAll(primaries, static server => server.IsConnected))
        {
            return EvidenceAnswer.None;
        }

        foreach (var primary in primaries)
        {
            try
            {
                if (Missing(await RedisGenerationInfo.ReadAsync(primary, cancellationToken).ConfigureAwait(false)) is { } field)
                {
                    return Lacks($"{Info} has no {field}");
                }
            }
            catch (Exception ex) when (IsRefusal(ex))
            {
                return Lacks($"{Info} is refused: {ex.Message}");
            }
        }

        return EvidenceAnswer.Given;
    }

    // The commands a barrier sends in its transaction. The read of the key only picks the primary.
    private static async Task<EvidenceAnswer> TransactionAsync(IDatabase database, RedisKey key)
    {
        var transaction = database.CreateTransaction();
        Task route = transaction.KeyExistsAsync(key, Master);
        var client = transaction.ExecuteAsync("CLIENT", "ID");
        var info = transaction.ExecuteAsync(Info);
        Exception? failed = null;
        try
        {
            if (!await transaction.ExecuteAsync(Master).ConfigureAwait(false))
            {
                return EvidenceAnswer.None;
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException || IsRefusal(ex))
        {
            failed = ex;
        }

        // Each one is awaited, so none fails unseen.
        var refused = await RefusalAsync("CLIENT ID", client).ConfigureAwait(false) ?? await RefusalAsync(Info, info).ConfigureAwait(false);
        _ = await RefusalAsync("EXISTS", route).ConfigureAwait(false);
        if (refused is not null)
        {
            return Lacks($"a transaction refuses {refused}");
        }

        if (failed is not null)
        {
            return IsRefusal(failed) ? Lacks($"a transaction with CLIENT ID and {Info} is refused: {failed.Message}") : EvidenceAnswer.None;
        }

        return Missing((string?)await info.ConfigureAwait(false)) is { } field ? Lacks($"{Info} in a transaction has no {field}") : EvidenceAnswer.Given;
    }

    private static async Task<EvidenceAnswer> ScriptAsync(IDatabase database, RedisKey key, CancellationToken cancellationToken)
    {
        try
        {
            return await MoveScripts.ReadsGenerationAsync(database, key, cancellationToken).ConfigureAwait(false)
                ? EvidenceAnswer.Given
                : Lacks($"{Info} in a script has no {RunId} or no {ReplicationId}");
        }
        catch (Exception ex) when (IsRefusal(ex))
        {
            // The simple mode needs scripts too, so it does not help a server that runs none; the gates that need a script refuse that one.
            return await RunsScriptsAsync(database, key, cancellationToken).ConfigureAwait(false) ? Lacks($"a script is refused: {ex.Message}") : EvidenceAnswer.Given;
        }
    }

    private static async Task<bool> RunsScriptsAsync(IDatabase database, RedisKey key, CancellationToken cancellationToken)
    {
        try
        {
            await database.ScriptEvaluateAsync("return 1", [key], flags: Master | CommandFlags.NoRedirect | CommandFlags.NoScriptCache).WaitAsync(cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (IsRefusal(ex))
        {
            return false;
        }
    }

    private static async Task<string?> RefusalAsync(string command, Task queued)
    {
        try
        {
            await queued.ConfigureAwait(false);
            return null;
        }
        catch (Exception ex) when (IsRefusal(ex) && !ex.Message.StartsWith("EXECABORT", StringComparison.OrdinalIgnoreCase))
        {
            return $"{command}: {ex.Message}";
        }
        catch (Exception)
        {
            // The transaction itself failed, and its own answer decides; an aborted one gives that answer for every command.
            return null;
        }
    }

    private static string? Missing(string? info)
    {
        if (ConnectionProof.InfoField(info, RunId + ":") is not { Length: > 0 })
        {
            return RunId;
        }

        return ConnectionProof.InfoField(info, ReplicationId + ":") is { Length: > 0 } ? null : ReplicationId;
    }

    private static EvidenceAnswer Lacks(string reason) => new(true, reason);

    // An answer that stays: not a server that is loading, busy, moved or failing over, and not a call that got no answer.
    private static bool IsRefusal(Exception ex) =>
        ex is RedisCommandException || RedisUtils.IsServerRefusal(ex) || (ex is RedisServerException && Array.Exists(LastingCodes, code => ex.Message.StartsWith(code, StringComparison.OrdinalIgnoreCase)));
}
