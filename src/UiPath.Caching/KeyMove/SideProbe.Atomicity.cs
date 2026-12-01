using System.Net;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Redis;

namespace UiPath.Caching.KeyMove;

internal static partial class SideProbe
{
    private const string LuaTransactionMode = "lua-transaction-mode";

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
        redis.call('SET', KEYS[2], ARGV[2], 'PX', 60001)
        redis.call('SADD', KEYS[3], ARGV[2])
        redis.call('PEXPIRE', KEYS[3], 60001)
        redis.call('SET', KEYS[1], ARGV[2], 'PX', 60001)
        return 1
        """;

    private static async Task<ConnectionMultiplexer?> OpenProbePeerAsync(IDatabase database, CancellationToken cancellationToken)
    {
        if (database.Multiplexer is not ConnectionMultiplexer)
        {
            return null;
        }

        var options = ConfigurationOptions.Parse(database.Multiplexer.Configuration);
        return await SideConnections.AwaitAsync(ConnectionMultiplexer.ConnectAsync(options), cancellationToken).ConfigureAwait(false);
    }

    private static IDatabase? PeerDatabase(IDatabase database, ConnectionMultiplexer? peer)
    {
        if (peer is null || !ConnectorKeyPrefix.TryRead(database, out var prefix))
        {
            return null;
        }

        var raw = peer.GetDatabase(database.Database);
        return prefix.Length == 0 ? raw : raw.WithKeyPrefix(prefix);
    }

    private static async Task<bool> ScriptAtomicAsync(IDatabase database, IDatabase? peer, IServer server, RedisKey[] keys, List<string> denied)
    {
        var setting = await LuaTransactionModeAsync(server).ConfigureAwait(false);
        if (setting == false || peer is null || ReferenceEquals(database.Multiplexer, peer.Multiplexer))
        {
            return false;
        }

        try
        {
            for (var round = 0; round < 8; round++)
            {
                await database.KeyDeleteAsync(keys, CommandFlags.DemandMaster).ConfigureAwait(false);
                await database.StringSetAsync(keys[0], "initial", TimeSpan.FromMilliseconds(ProbeExpiryMilliseconds), flags: CommandFlags.DemandMaster).ConfigureAwait(false);
                const CommandFlags flags = CommandFlags.DemandMaster | CommandFlags.NoScriptCache;
                var left = database.ScriptEvaluateAsync(AtomicityScript, keys, ["initial", "first"], flags);
                var right = peer.ScriptEvaluateAsync(AtomicityScript, keys, ["initial", "second"], flags);
                var replies = await Task.WhenAll(left, right).ConfigureAwait(false);
                var (first, second) = ((long)replies[0], (long)replies[1]);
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
        try
        {
            await database.SetAddAsync(key, "token", CommandFlags.DemandMaster).ConfigureAwait(false);
            await database.KeyExpireAsync(key, TimeSpan.FromMilliseconds(ProbeExpiryMilliseconds), CommandFlags.DemandMaster).ConfigureAwait(false);
            await database.KeyDeleteAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            denied.Add(Denial("transaction:SADD", endpoint));
            return false;
        }
    }
}
