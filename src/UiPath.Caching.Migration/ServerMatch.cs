using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>
/// Whether the application's connection reaches a server a move reads or writes, answered from the servers' own identity and not from the names they are reached by: two connections can name one Redis by different DNS names or addresses.
/// The answer is a cached one that a background probe refreshes, so the hold's hot path makes no network call. It says "apart" only while a probe has proved it, recently; an unreachable server, an identity that cannot be read, an error, or no probe yet all say "serves", so a hold is never dropped on a guess.
/// </summary>
internal sealed class ServerMatch(Func<CancellationToken, Task<bool>> probe, TimeProvider time, TimeSpan apartFor, TimeSpan retryEvery, TimeSpan probeBound, Action<Func<Task>>? start = null)
{
    /// <summary>How long a proof that the servers are apart is believed without a fresh one.</summary>
    internal static readonly TimeSpan DefaultApartFor = TimeSpan.FromMinutes(1);

    /// <summary>How soon a probe may run again after the last one.</summary>
    internal static readonly TimeSpan DefaultRetryEvery = TimeSpan.FromSeconds(15);

    internal static readonly TimeSpan DefaultProbeBound = TimeSpan.FromSeconds(10);

    private const string IdentityScript = "return redis.call('INFO', 'server') .. redis.call('INFO', 'replication')";

    private readonly Lock _gate = new();
    private long _apartUntil;
    private long _nextProbe;
    private Task? _current;

    /// <summary>Whether the connection serves the move. True until a probe has proved otherwise, and again once that proof is stale or a later probe fails.</summary>
    public bool Serves
    {
        get
        {
            var now = time.GetUtcNow().UtcTicks;
            if (now >= Volatile.Read(ref _nextProbe) && Volatile.Read(ref _current) is null)
            {
                // The probe runs off this thread, which only asks: a test seam takes the start of it.
                (start ?? (work => _ = Task.Run(work)))(RefreshAsync);
            }

            return now >= Volatile.Read(ref _apartUntil);
        }
    }

    /// <summary>
    /// Whether <paramref name="application"/> may reach a keyspace of any of <paramref name="move"/>: the same database index on a server in common, by an address in common or by a server that identifies as the same process or the same replication history (a replica shares its primary's).
    /// A side on another database index is another keyspace, whatever server it is on. False only when every side has been proved apart; an unreadable identity answers true.
    /// </summary>
    internal static async Task<bool> SharesKeyspaceAsync((IConnectionMultiplexer Connection, int Database) application, IReadOnlyList<(IConnectionMultiplexer Connection, int Database)> move, Func<IServer, CancellationToken, Task<ServerGeneration?>> read, CancellationToken cancellationToken)
    {
        var addresses = application.Connection.GetEndPoints();
        var sameDatabase = move.Where(side => side.Database == application.Database).ToArray();
        if (sameDatabase.Any(side => side.Connection.GetEndPoints().Intersect(addresses).Any()))
        {
            return true;
        }

        if (sameDatabase.Length == 0)
        {
            return false;
        }

        if (await IdentitiesAsync(application.Connection, read, cancellationToken).ConfigureAwait(false) is not { } ours)
        {
            return true;
        }

        foreach (var (connection, _) in sameDatabase)
        {
            if (await IdentitiesAsync(connection, read, cancellationToken).ConfigureAwait(false) is not { } theirs || theirs.Any(other => ours.Any(own => own.RunId == other.RunId || own.ReplicationId == other.ReplicationId)))
            {
                return true;
            }
        }

        return false;
    }
    /// <summary>
    /// One probe, for a check made once at start: whether <paramref name="first"/> may reach the keyspace of <paramref name="second"/>, held to <see cref="DefaultProbeBound"/> however its connections behave. False only when the servers were proved apart; a connection that does not come up, an identity that cannot be read and any error all say true.
    /// </summary>
    internal static async Task<bool> SharesBoundedAsync(IRedisConnector first, IRedisConnector second, TimeProvider time, Func<IServer, CancellationToken, Task<ServerGeneration?>> read, CancellationToken cancellationToken)
    {
        try
        {
            using var bound = new CancellationTokenSource(DefaultProbeBound, time);
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, bound.Token);
            var token = linked.Token;

            // On the pool, so a connection that blocks before it returns a task is still held to the bound.
            return await Task.Run(
                async () =>
                {
                    await first.ConnectAsync(token).AsTask().WaitAsync(token).ConfigureAwait(false);
                    await second.ConnectAsync(token).AsTask().WaitAsync(token).ConfigureAwait(false);
                    return await SharesKeyspaceAsync((first.Database.Multiplexer, first.Database.Database), [(second.Database.Multiplexer, second.Database.Database)], read, token).ConfigureAwait(false);
                },
                token).WaitAsync(token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            return true;
        }
    }

    /// <summary>The identity of a server, or null when it gives none. Read with a script that returns INFO, which an application's connection may run though it may not issue INFO itself (that needs admin mode).</summary>
    internal static async Task<ServerGeneration?> ReadIdentityAsync(IServer server, CancellationToken cancellationToken)
    {
        object[] arguments = [IdentityScript, 0];
        var read = server.ExecuteAsync("EVAL", arguments);
        read.Forget();
        return RedisGenerationInfo.Parse((string?)await read.WaitAsync(cancellationToken).ConfigureAwait(false));
    }

    /// <summary>Runs one probe now, unless one is running, and keeps its answer. A caller while one runs gets that one, whose answer is then the one it reads.</summary>
    internal Task RefreshAsync()
    {
        lock (_gate)
        {
            return _current ??= RunAsync();
        }
    }

    /// <summary>The identity every server of a connection gives, or null when there is none to read or any cannot be read.</summary>
    private static async Task<List<ServerGeneration>?> IdentitiesAsync(IConnectionMultiplexer connection, Func<IServer, CancellationToken, Task<ServerGeneration?>> read, CancellationToken cancellationToken)
    {
        var endpoints = connection.GetEndPoints();
        if (endpoints.Length == 0)
        {
            return null;
        }

        var identities = new List<ServerGeneration>(endpoints.Length);
        foreach (var endpoint in endpoints)
        {
            if (await read(connection.GetServer(endpoint), cancellationToken).ConfigureAwait(false) is not { } identity)
            {
                return null;
            }

            identities.Add(identity);
        }

        return identities;
    }

    private async Task RunAsync()
    {
        // Never completes inside the lock that stores it, so the finally below always finds the task it clears.
        await Task.Yield();
        try
        {
            using var bound = new CancellationTokenSource(probeBound, time);
            // The probe starts on the pool, so one that blocks before it returns a task (a connection read that waits) is still held to the bound.
            var serves = await Task.Run(() => probe(bound.Token), bound.Token).WaitAsync(bound.Token).ConfigureAwait(false);
            Volatile.Write(ref _apartUntil, serves ? 0 : (time.GetUtcNow() + apartFor).UtcTicks);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            Volatile.Write(ref _apartUntil, 0);
        }
        finally
        {
            Volatile.Write(ref _nextProbe, (time.GetUtcNow() + retryEvery).UtcTicks);
            lock (_gate)
            {
                _current = null;
            }
        }
    }
}
