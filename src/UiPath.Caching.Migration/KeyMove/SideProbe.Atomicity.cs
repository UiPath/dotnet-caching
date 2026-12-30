using System.Net;
using StackExchange.Redis.KeyspaceIsolation;

namespace UiPath.Caching.Migration.KeyMove;

internal static partial class SideProbe
{
    internal const string AtomicPeerConnection = "script atomicity peer connection unavailable";
    internal const string AtomicOverlap = "script atomicity probe detected overlapping writes";
    private const string LuaTransactionMode = "lua-transaction-mode";
    private const int ProbeConnectTimeout = 2_000;
    private const int ScriptTries = 3;
    private const int ScriptKeyCount = 3;

    // Both clients check the same fence before writing. A loser must see the winner's data and token together.
    private const string AtomicityScript = """
        -- Key move atomicity probe
        local fence = redis.call('GET', KEYS[1])
        if fence ~= ARGV[1] then
          if fence and redis.call('GET', KEYS[2]) == fence and redis.call('SISMEMBER', KEYS[3], fence) == 1 then
            return 0
          end
          return -1
        end
        local sum = 0
        for i = 1, 2000000 do sum = sum + i end
        if sum ~= 2000001000000 then return -1 end
        if redis.call('GET', KEYS[1]) ~= fence then return 2 end
        redis.call('SET', KEYS[2], ARGV[2], 'PX', 60001)
        redis.call('SADD', KEYS[3], ARGV[2])
        redis.call('PEXPIRE', KEYS[3], 60001)
        redis.call('SET', KEYS[1], ARGV[2], 'PX', 60001)
        return 1
        """;

    private static readonly TimeSpan ScriptPause = TimeSpan.FromSeconds(1);

    /// <summary>Whether a probe failed without an answer about the server: the connection, a timeout, or a server that is loading, busy or failing over.</summary>
    internal static bool Unanswered(Exception ex) =>
        ex is RedisConnectionException or TimeoutException || (ex is RedisServerException && !RedisUtils.IsLastingServerError(ex));

    /// <summary>Whether the server runs the checked script, and as a single step. Only its answer decides: a try with none is made again after a pause, and the last one throws.</summary>
    private static async Task<(bool Scripts, bool Atomic)> AskScriptsAsync(IDatabase database, ProbePeer peer, IServer server, RedisKey[] keys, bool canDelete, List<string> denied, List<EndPoint> uncleaned)
    {
        var attempt = 0;
        while (true)
        {
            attempt++;

            // A command of an earlier try can still run on the server, so no try shares keys with another check.
            var suffix = $":{attempt}";
            RedisKey[] own = [.. keys.Take(ScriptKeyCount).Select(key => key.Append(suffix))];
            try
            {
                var scripts = await ScriptsAsync(database, server, own, denied).ConfigureAwait(false);
                await CleanAsync(database, server.EndPoint, own, canDelete, uncleaned).ConfigureAwait(false);
                var atomic = scripts && canDelete && await ScriptAtomicAsync(database, peer, server, own, denied).ConfigureAwait(false);
                return (scripts, atomic);
            }
            catch (Exception ex) when (attempt < ScriptTries && Unanswered(ex))
            {
                await peer.PauseAsync().ConfigureAwait(false);
            }
            finally
            {
                // After the pause, when a late command of this try has most likely run.
                await CleanAsync(database, server.EndPoint, own, canDelete, uncleaned).ConfigureAwait(false);
            }
        }
    }

    private static async Task<ConnectionMultiplexer> OpenProbePeerAsync(ConfigurationOptions configured, TimeProvider clock, CancellationToken cancellationToken)
    {
        var options = configured.Clone();
        options.AbortOnConnectFail = false;
        options.ConnectTimeout = ProbeConnectTimeout;
        options.ConnectRetry = 0;
        var connect = ConnectionMultiplexer.ConnectAsync(options);
        try
        {
            var peer = await connect.WaitAsync(TimeSpan.FromMilliseconds(ProbeConnectTimeout), clock, cancellationToken).ConfigureAwait(false);
            if (peer.IsConnected)
            {
                return peer;
            }

            await peer.DisposeAsync().ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _ = SideConnections.DisposeLateAsync(connect);
            throw;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            _ = SideConnections.DisposeLateAsync(connect);
            throw PeerUnavailable(ex);
        }

        throw PeerUnavailable(null);
    }

    private static RedisConnectionException PeerUnavailable(Exception? cause) =>
        new(ConnectionFailureType.UnableToConnect, CommandFlags.None, AtomicPeerConnection, cause, CommandStatus.WaitingToBeSent);

    private static async Task<long> RunAtomicScriptAsync(IDatabase database, RedisKey[] keys, RedisValue contender)
    {
        const CommandFlags flags = CommandFlags.DemandMaster | CommandFlags.NoScriptCache;
        return (long)await database.ScriptEvaluateAsync(AtomicityScript, keys, ["initial", contender], flags).ConfigureAwait(false);
    }

    private static async Task<bool> ScriptAtomicAsync(IDatabase database, ProbePeer probePeer, IServer server, RedisKey[] keys, List<string> denied)
    {
        // A server that says no has answered, so it needs no second connection.
        if (!probePeer.Available || await LuaTransactionModeAsync(server).ConfigureAwait(false) == false)
        {
            return false;
        }

        var peer = await probePeer.DatabaseAsync().ConfigureAwait(false);
        if (ReferenceEquals(database.Multiplexer, peer.Multiplexer))
        {
            return false;
        }

        try
        {
            for (var round = 0; round < 8; round++)
            {
                await database.KeyDeleteAsync(keys, CommandFlags.DemandMaster).ConfigureAwait(false);
                await database.StringSetAsync(keys[0], "initial", TimeSpan.FromMilliseconds(ProbeExpiryMilliseconds), flags: CommandFlags.DemandMaster).ConfigureAwait(false);
                var left = RunAtomicScriptAsync(database, keys, "first");
                var right = RunAtomicScriptAsync(peer, keys, "second");
                var replies = await Task.WhenAll(left, right).ConfigureAwait(false);
                var (first, second) = (replies[0], replies[1]);
                if (first == 2 || second == 2 || (first, second) == (1, 1))
                {
                    denied.Add(Denial(AtomicOverlap, server.EndPoint));
                    return false;
                }

                if ((first, second) is not ((1, 0) or (0, 1)))
                {
                    return false;
                }
            }

            return true;
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            denied.Add(Denial($"script:{DeniedCommand(ex.Message) ?? "EVAL"}", server.EndPoint));
            return false;
        }
    }

    private static async Task<bool?> LuaTransactionModeAsync(IServer server)
    {
        try
        {
            var reply = (RedisResult[]?)await server.ExecuteAsync("CONFIG", "GET", LuaTransactionMode).ConfigureAwait(false);
            return reply is [_, var mode] ? ((string?)mode)?.ToLowerInvariant() switch
            {
                "yes" or "true" or "1" => true,
                "no" or "false" or "0" => false,
                _ => null,
            } : null;
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            return null;
        }
    }

    private static async Task<bool> CheckWatchReadsAsync(IDatabase database, EndPoint endpoint, RedisKey control, RedisKey data, RedisKey tokens, List<string> denied)
    {
        var hash = await KeyCommandAsync(database, endpoint, denied, "HGET", control, "id").ConfigureAwait(false);
        var exists = await KeyCommandAsync(database, endpoint, denied, "HEXISTS", control, "id").ConfigureAwait(false);
        var fields = await KeyCommandAsync(database, endpoint, denied, "HMGET", control, "id", "ep").ConfigureAwait(false);
        var value = await KeyCommandAsync(database, endpoint, denied, "GET", data).ConfigureAwait(false);
        var member = await KeyCommandAsync(database, endpoint, denied, "SISMEMBER", tokens, "token").ConfigureAwait(false);
        return hash && exists && fields && value && member;
    }

    private static async Task<bool> CheckTokenWriteAsync(IDatabase database, EndPoint endpoint, RedisKey key, List<string> denied)
    {
        var added = await KeyCommandAsync(database, endpoint, denied, "SADD", key, "token").ConfigureAwait(false);
        var expired = await KeyCommandAsync(database, endpoint, denied, "PEXPIRE", key, ProbeExpiryMilliseconds).ConfigureAwait(false);
        var deleted = await KeyCommandAsync(database, endpoint, denied, "DEL", key).ConfigureAwait(false);
        return added && expired && deleted;
    }

    private static async Task<bool> CheckContractMetadataAsync(IDatabase database, EndPoint endpoint, RedisKey key, List<string> denied)
    {
        var index = await KeyCommandAsync(database, endpoint, denied, "SMEMBERS", key).ConfigureAwait(false);
        var persist = await KeyCommandAsync(database, endpoint, denied, "PERSIST", key).ConfigureAwait(false);
        var scan = await KeyCommandAsync(database, endpoint, denied, "ZSCAN", key, "0").ConfigureAwait(false);
        var add = await KeyCommandAsync(database, endpoint, denied, "ZADD", key, "1", "test").ConfigureAwait(false);
        var removeMember = await KeyCommandAsync(database, endpoint, denied, "ZREM", key, "test").ConfigureAwait(false);
        var remove = await KeyCommandAsync(database, endpoint, denied, "ZREMRANGEBYSCORE", key, "-inf", "+inf").ConfigureAwait(false);
        return index && persist && scan && add && removeMember && remove;
    }

    /// <summary>The second client of the script check: the one the caller gave, or a connection opened when a master first needs it.</summary>
    private sealed class ProbePeer(IDatabase database, IDatabase? given, ConfigurationOptions? options, TimeProvider clock, CancellationToken cancellationToken) : IAsyncDisposable
    {
        private ConnectionMultiplexer? _connection;

        public TimeProvider Clock => clock;

        /// <summary>Whether there is a second client to ask with; opens nothing.</summary>
        public bool Available => given is not null || (options is not null && ConnectorKeyPrefix.TryRead(database, out _));

        /// <summary>Call only when <see cref="Available"/>; throws when its connection does not open.</summary>
        public async Task<IDatabase> DatabaseAsync()
        {
            if (given is not null)
            {
                return given;
            }

            _ = ConnectorKeyPrefix.TryRead(database, out var prefix);
            _connection ??= await OpenProbePeerAsync(options!, clock, cancellationToken).ConfigureAwait(false);
            var raw = _connection.GetDatabase(database.Database);
            return prefix.Length == 0 ? raw : raw.WithKeyPrefix(prefix);
        }

        /// <summary>Waits before the next try, which opens a new connection.</summary>
        public async Task PauseAsync()
        {
            await DisposeAsync().ConfigureAwait(false);
            await Task.Delay(ScriptPause, clock, cancellationToken).ConfigureAwait(false);
        }

        public async ValueTask DisposeAsync()
        {
            if (_connection is { } opened)
            {
                _connection = null;
                await opened.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
