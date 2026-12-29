using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

internal static partial class SideProbe
{
    private const string FieldsKeyword = "FIELDS";

    private static async Task<bool> KeyCommandAsync(IDatabase database, EndPoint endpoint, List<string> denied, string command, params object[] args)
    {
        try
        {
            await database.ExecuteAsync(command, args, CommandFlags.DemandMaster).ConfigureAwait(false);
            return true;
        }
        catch (RedisServerException ex) when (ExpectedStreamReply(command, ex.Message))
        {
            return true;
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            ReportCapabilityDenial(ex, command, endpoint, denied);
            return false;
        }
    }

    private static async Task<bool> HashFieldTtlAsync(IDatabase database, EndPoint endpoint, RedisKey absent, List<string> denied)
    {
        // These commands do not create a missing hash, including the two expiry setters.
        var seconds = await KeyCommandAsync(database, endpoint, denied, "HEXPIRE", absent, 60, FieldsKeyword, 1, "f").ConfigureAwait(false);
        var milliseconds = await KeyCommandAsync(database, endpoint, denied, "HPEXPIRE", absent, 60000, FieldsKeyword, 1, "f").ConfigureAwait(false);
        var persist = await KeyCommandAsync(database, endpoint, denied, "HPERSIST", absent, FieldsKeyword, 1, "f").ConfigureAwait(false);
        var ttl = await KeyCommandAsync(database, endpoint, denied, "HTTL", absent, FieldsKeyword, 1, "f").ConfigureAwait(false);
        return seconds && milliseconds && persist && ttl;
    }

    private static async Task<bool> StreamsAsync(IDatabase database, EndPoint endpoint, RedisKey absent, List<string> denied)
    {
        // NOMKSTREAM and a group read on an absent key cannot create a stream or a consumer. Redis before 6.2 takes NOMKSTREAM for the id and refuses it.
        var add = await KeyCommandAsync(database, endpoint, denied, "XADD", absent, "NOMKSTREAM", "*", "f", "v").ConfigureAwait(false);
        var read = await KeyCommandAsync(database, endpoint, denied, "XREADGROUP", "GROUP", "probe", "probe", "COUNT", 1, "STREAMS", absent, ">").ConfigureAwait(false);
        return add && read;
    }

    private static bool ExpectedStreamReply(string command, string message) =>
        (command == "XREADGROUP" && message.StartsWith("NOGROUP", StringComparison.OrdinalIgnoreCase))
        || (command == "XADD" && message.Contains("Invalid stream ID", StringComparison.OrdinalIgnoreCase));

    private static async Task<bool?> ProbeAppendOnlyPersistenceAsync(IServer server, List<string> denied)
    {
        try
        {
            var config = (RedisResult[]?)await server.ExecuteAsync("CONFIG", "GET", "appendonly").ConfigureAwait(false);
            if (config is { Length: 2 } && string.Equals((string?)config[0], "appendonly", StringComparison.OrdinalIgnoreCase))
            {
                if ((string?)config[1] is "yes")
                {
                    return true;
                }

                if ((string?)config[1] is "no")
                {
                    return false;
                }
            }
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            ReportCapabilityDenial(ex, "CONFIG GET appendonly", server.EndPoint, denied);
        }

        try
        {
            var info = (string?)await server.ExecuteAsync("INFO", "persistence").ConfigureAwait(false);
            var line = info?.Split('\n').FirstOrDefault(static l => l.StartsWith("aof_enabled:", StringComparison.Ordinal));
            return line?.TrimEnd() switch
            {
                "aof_enabled:1" => true,
                "aof_enabled:0" => false,
                _ => null,
            };
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            ReportCapabilityDenial(ex, "INFO persistence", server.EndPoint, denied);
            return null;
        }
    }

    // Sample one routed subscriber connection and scratch channel per side. Individual primaries can have different channel ACLs.
    private static async Task<(bool Publish, bool Subscribe, bool ShardedPublish)> PubSubAsync(
        IConnectionMultiplexer multiplexer, EndPoint endpoint, string probeChannel, List<string> denied)
    {
        var subscriber = multiplexer.GetSubscriber();
        var plain = RedisChannel.Literal(probeChannel);
        var publish = await PublishAsync(subscriber, endpoint, plain, "PUBLISH", denied).ConfigureAwait(false);
        var subscribe = await SubscribeAsync(subscriber, endpoint, plain, denied).ConfigureAwait(false);
        var sharded = await PublishAsync(subscriber, endpoint, RedisChannel.Sharded(probeChannel), "SPUBLISH", denied).ConfigureAwait(false);
        return (publish, subscribe, sharded);
    }

    private static async Task<bool> PublishAsync(ISubscriber subscriber, EndPoint endpoint, RedisChannel channel, string command, List<string> denied)
    {
        try
        {
            await subscriber.PublishAsync(channel, "probe", CommandFlags.DemandMaster).ConfigureAwait(false);
            return true;
        }
        catch (RedisServerException ex) when (command == "SPUBLISH" && ex.Message.Equals("ERR This instance has cluster support disabled", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            ReportCapabilityDenial(ex, command, endpoint, denied);
            return false;
        }
    }

    private static async Task<bool> SubscribeAsync(ISubscriber subscriber, EndPoint endpoint, RedisChannel channel, List<string> denied)
    {
        static void Observe(RedisChannel channel, RedisValue value)
        {
            // The subscription acknowledgement is the probe result. Any messages on the scratch channel can be discarded.
        }

        try
        {
            await subscriber.SubscribeAsync(channel, Observe, CommandFlags.DemandMaster).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            ReportCapabilityDenial(ex, "SUBSCRIBE", endpoint, denied);
            return false;
        }
        finally
        {
            try
            {
                await subscriber.UnsubscribeAsync(channel, Observe, CommandFlags.DemandMaster).ConfigureAwait(false);
            }
            catch (Exception ex) when (CapabilityRefused(ex))
            {
                ReportCapabilityDenial(ex, "UNSUBSCRIBE", endpoint, denied);
            }
        }
    }

    private static bool CapabilityRefused(Exception ex) => ex switch
    {
        RedisServerException server => RedisUtils.IsDenied(server)
            || server.Message.StartsWith("ERR unknown command", StringComparison.OrdinalIgnoreCase)
            || server.Message.StartsWith("unknown command", StringComparison.OrdinalIgnoreCase),
        RedisCommandException command => command.Message.StartsWith("This operation has been disabled in the command-map", StringComparison.Ordinal)
            || command.Message.StartsWith("This operation is not available unless admin mode is enabled", StringComparison.Ordinal),
        _ => false,
    };

    private static void ReportCapabilityDenial(Exception ex, string command, EndPoint endpoint, List<string> denied)
    {
        if (RedisUtils.IsDenied(ex))
        {
            denied.Add(Denial(command, endpoint));
        }
    }
}
