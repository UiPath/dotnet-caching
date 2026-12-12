using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.Tests.Redis;

public sealed class RedisContainerFixture : IAsyncLifetime
{
    public const string StreamsSkipReason = "Needs the Redis Streams commands, which this server lacks or runs differently (no stream commands, or a deleted stream that keeps its groups).";

    private IConnectionMultiplexer? _clockConnection;

    public bool Enabled { get; private set; }

    public string ConnectionString { get; private set; } = string.Empty;

    public DateTimeOffset TimeOrigin => _clockConnection is { } connection
        ? new DateTimeOffset(DateTime.SpecifyKind(connection.GetServer(connection.GetEndPoints()[0]).Time(), DateTimeKind.Utc))
        : DateTimeOffset.UnixEpoch;

    /// <summary>The version of the server the tests run against; 0.0 when they do not run.</summary>
    public Version ServerVersion { get; private set; } = new(0, 0);

    public bool SupportsAcl { get; private set; }

    /// <summary>Whether XGROUP CREATE with MKSTREAM works; Garnet has no stream commands.</summary>
    public bool SupportsStreams { get; private set; }

    /// <summary>The Kvrocks quirk: a deleted stream still has its groups, so XREADGROUP after DEL and XADD does not answer NOGROUP.</summary>
    public bool StreamsKeepGroupsAfterDelete { get; private set; }

    /// <summary>Whether the Streams commands behave as Redis's do, which the Streams-only tests need.</summary>
    public bool StreamsUsable => SupportsStreams && !StreamsKeepGroupsAfterDelete;

    /// <summary>Whether XINFO GROUPS reports the count a group was made with by XGROUP CREATE ENTRIESREAD; Dragonfly takes the option and reports nil.</summary>
    public bool ReportsEntriesRead { get; private set; }

    public bool SupportsShardedPubSub { get; private set; }

    public bool SupportsEvalRo { get; private set; }

    /// <summary>Whether INFO commandstats answers with a count for a command just sent, through a connection with allowAdmin=true.</summary>
    public bool ReportsCommandStats { get; private set; }

    /// <summary>Whether CLIENT KILL TYPE is understood.</summary>
    public bool SupportsClientKillByType { get; private set; }

    /// <summary>Whether ACL LOG answers a refused command with the entry fields (count, reason, username) a test counts refusals by.</summary>
    public bool ReportsAclLog { get; private set; }

    /// <summary>Whether the server is a cluster: a key lives on one shard, ACL users and scripts are per node, and a test that reads one server sees a part.</summary>
    public bool IsCluster { get; private set; }

    /// <summary>Whether <c>PUBSUB NUMSUB</c>, summed over the primaries, counts one for one connection subscribed; Azure Managed Redis answers a cluster-wide number that is not a client count.</summary>
    public bool CountsSubscribersPerClient { get; private set; }

    /// <summary>The server's own INFO, which says what it is: its kind is Garnet, Kvrocks or Dragonfly, or none of them.</summary>
    public string ServerKind { get; private set; } = string.Empty;

    /// <summary>Redis or Valkey, which every probe must pass on.</summary>
    public bool IsReferenceServer { get; private set; }

    public ValueTask InitializeAsync()
    {
        if (!string.Equals(Environment.GetEnvironmentVariable("RUN_REDIS_INTEGRATION_TESTS"), "1", StringComparison.Ordinal))
        {
            return ValueTask.CompletedTask;
        }

        var connectionString = Environment.GetEnvironmentVariable("REDIS_CONNECTION_STRING");
        return InitializeAsync(
            string.IsNullOrWhiteSpace(connectionString) ? "127.0.0.1:6379" : connectionString,
            static async options => await ConnectionMultiplexer.ConnectAsync(options));
    }

    public ValueTask DisposeAsync() => _clockConnection?.DisposeAsync() ?? ValueTask.CompletedTask;

    internal static async Task<bool> TryAsync(Func<Task<RedisResult>> command)
    {
        try
        {
            await command();
            return true;
        }
        catch (RedisServerException ex) when (Unsupported(ex))
        {
            return false;
        }
    }

    internal static async Task<bool> ReportsCommandStatsAsync(IConnectionMultiplexer admin)
    {
        try
        {
            var key = (RedisKey)$"it-probe:{Guid.NewGuid():N}";
            var server = admin.GetServer(key, flags: CommandFlags.DemandMaster);
            var directBefore = GetCalls(await server.ExecuteAsync("INFO", "commandstats"));

            // EXEC keeps other clients' GETs out of the measured interval.
            var transaction = admin.GetDatabase().CreateTransaction();
            var before = transaction.ExecuteAsync("INFO", "commandstats");
            var read = transaction.StringGetAsync(key);
            var after = transaction.ExecuteAsync("INFO", "commandstats");
            if (!await transaction.ExecuteAsync(CommandFlags.DemandMaster))
            {
                return false;
            }

            await Task.WhenAll(before, read, after);
            var beforeRead = GetCalls(await before);
            var afterRead = GetCalls(await after);

            // Tests use INFO on the server directly. Check that its count brackets the transaction's
            // snapshots to check that it sees the same counter update immediately.
            var directAfter = GetCalls(await server.ExecuteAsync("INFO", "commandstats"));
            return afterRead - beforeRead == 1 && directBefore <= beforeRead && directAfter >= afterRead;
        }
        catch (Exception ex) when (ex is RedisCommandException || ex is RedisServerException serverError && Unsupported(serverError))
        {
            return false;
        }
    }

    internal async ValueTask InitializeAsync(string connectionString, Func<ConfigurationOptions, Task<IConnectionMultiplexer>> connect)
    {
        ConnectionString = connectionString;
        var options = ConfigurationOptions.Parse(ConnectionString);
        options.AllowAdmin = true;
        options.AbortOnConnectFail = false;
        var admin = await connect(options);
        _clockConnection = admin;
        var db = admin.GetDatabase();

        // The multiplexer may finish its initial connect while Redis is unavailable.
        // Its backlog holds this ping until a connection is ready, within the configured command timeout.
        await db.PingAsync();
        Enabled = true;
        var adminServer = admin.GetServer(admin.GetEndPoints()[0]);
        ServerVersion = adminServer.Version;
        SupportsAcl = await CanSetAclUserAsync(adminServer);
        var scratch = $"it-probe:{Guid.NewGuid():N}";
        try
        {
            IsCluster = admin.GetServers().Any(static server => server.ServerType == ServerType.Cluster);
            CountsSubscribersPerClient = await CountsSubscribersPerClientAsync(admin);
            SupportsStreams = await TryAsync(() => db.ExecuteAsync("XGROUP", "CREATE", scratch + ":s", "g", "$", "MKSTREAM"));
            StreamsKeepGroupsAfterDelete = SupportsStreams && await KeepsGroupsAfterDeleteAsync(db, scratch + ":q");
            ReportsEntriesRead = SupportsStreams && await ReportsEntriesReadAsync(db, scratch + ":e");
            SupportsShardedPubSub = await TryAsync(() => db.ExecuteAsync("SPUBLISH", scratch + ":c", "x"));
            SupportsEvalRo = await TryAsync(() => db.ExecuteAsync("EVAL_RO", "return 1", "0"));
            SupportsClientKillByType = await TryAsync(() => adminServer.ExecuteAsync("CLIENT", "KILL", "TYPE", "pubsub", "ID", long.MaxValue));
            ReportsCommandStats = await ReportsCommandStatsAsync(admin);
            ReportsAclLog = SupportsAcl && await ReportsAclLogAsync(options, adminServer);
            var info = await adminServer.InfoAsync();
            var fields = info.SelectMany(group => group).ToList();
            ServerKind = fields.Exists(pair => pair.Key == "kvrocks_version") ? "kvrocks"
                : fields.Exists(pair => pair.Key == "dragonfly_version") ? "dragonfly"
                : fields.Exists(pair => pair.Key == "garnet_version") || fields.Exists(pair => pair.Key == "redis_version" && pair.Value.StartsWith("garnet", StringComparison.OrdinalIgnoreCase)) ? "garnet"
                : string.Empty;
            IsReferenceServer = ServerKind.Length == 0 && ServerVersion.Major >= 7;
        }
        finally
        {
            await db.KeyDeleteAsync(scratch + ":s");
            await db.KeyDeleteAsync(scratch + ":q");
            await db.KeyDeleteAsync(scratch + ":e");
        }
    }

    private static long GetCalls(RedisResult info)
    {
        const string prefix = "cmdstat_get:calls=";
        var stat = ((string?)info)?.Split('\n').FirstOrDefault(line => line.StartsWith(prefix, StringComparison.OrdinalIgnoreCase));
        return stat is null ? 0 : long.Parse(stat.Split(',')[0].AsSpan(prefix.Length), CultureInfo.InvariantCulture);
    }

    // A server reply is a definite answer, unless the server says it is in a temporary state.
    private static bool Unsupported(RedisServerException error) =>
        !(error.Message.Contains("LOADING", StringComparison.Ordinal)
          || error.Message.Contains("BUSY", StringComparison.Ordinal)
          || error.Message.Contains("TRYAGAIN", StringComparison.Ordinal)
          || error.Message.Contains("MASTERDOWN", StringComparison.Ordinal));

    private static async Task<bool> CountsSubscribersPerClientAsync(IConnectionMultiplexer admin)
    {
        var channel = RedisChannel.Literal($"it-probe:{Guid.NewGuid():N}");
        var subscriber = admin.GetSubscriber();
        try
        {
            await subscriber.SubscribeAsync(channel, static (_, _) => { });
            var sum = 0L;
            foreach (var server in RedisTestKeys.Primaries(admin))
            {
                var reply = (RedisResult[]?)await server.ExecuteAsync("PUBSUB", "NUMSUB", channel.ToString());
                sum += (long)reply![1];
            }
            return sum == 1;
        }
        catch (RedisServerException ex) when (Unsupported(ex))
        {
            return false;
        }
        finally
        {
            await subscriber.UnsubscribeAllAsync();
        }
    }

    private static async Task<bool> KeepsGroupsAfterDeleteAsync(IDatabase db, string key)
    {
        try
        {
            await db.ExecuteAsync("XGROUP", "CREATE", key, "g", "$", "MKSTREAM");
            await db.KeyDeleteAsync(key);
            await db.ExecuteAsync("XADD", key, "*", "f", "v");
            await db.ExecuteAsync("XREADGROUP", "GROUP", "g", "c", "COUNT", "1", "STREAMS", key, ">");
            return true;
        }
        catch (RedisServerException ex) when (ex.Message.Contains("NOGROUP", StringComparison.Ordinal))
        {
            return false;
        }
        catch (RedisServerException ex) when (Unsupported(ex))
        {
            return false;
        }
    }

    private static async Task<bool> ReportsEntriesReadAsync(IDatabase db, string key)
    {
        try
        {
            await db.StreamAddAsync(key, "f", "v");
            await db.ExecuteAsync("XGROUP", "CREATE", key, "g", "$", "ENTRIESREAD", "1");
            var group = Array.Find(await db.StreamGroupInfoAsync(key), g => g.Name == "g");
            return group.EntriesRead == 1;
        }
        catch (RedisServerException ex) when (Unsupported(ex))
        {
            return false;
        }
    }

    private static async Task<bool> ReportsAclLogAsync(ConfigurationOptions options, IServer admin)
    {
        var user = $"it-probe-{Guid.NewGuid():N}"[..20];
        try
        {
            await admin.ExecuteAsync("ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-dbsize");
            var denied = (ConfigurationOptions)options.Clone();
            denied.User = user;
            denied.Password = "pw";
            denied.AllowAdmin = false;
            denied.AbortOnConnectFail = false;
            await using var connection = await ConnectionMultiplexer.ConnectAsync(denied);
            try
            {
                await connection.GetDatabase().ExecuteAsync("DBSIZE");
            }
            catch (RedisServerException ex) when (Unsupported(ex))
            {
                // The refusal is what the log is to hold.
            }

            var log = (RedisResult[]?)await admin.ExecuteAsync("ACL", "LOG");
            return log is { Length: > 0 } && log.Any(entry =>
            {
                var fields = ((RedisResult[]?)entry)?.Select(field => field.ToString()).ToList() ?? [];
                return fields.Contains("count") && fields.Contains("reason");
            });
        }
        catch (RedisServerException ex) when (Unsupported(ex))
        {
            return false;
        }
        finally
        {
            try
            {
                await admin.ExecuteAsync("ACL", "DELUSER", user);
            }
            catch (RedisServerException ex) when (Unsupported(ex))
            {
                // The user is gone or never was.
            }
        }
    }

    private static async Task<bool> CanSetAclUserAsync(IServer server)
    {
        var probe = $"it-probe-{Guid.NewGuid():N}"[..20];
        try
        {
            await server.ExecuteAsync("ACL", "SETUSER", probe, "off");
            await server.ExecuteAsync("ACL", "DELUSER", probe);
            return true;
        }
        catch (RedisServerException ex) when (Unsupported(ex))
        {
            return false;
        }
    }
}

[CollectionDefinition("RedisIntegration")]
public sealed class RedisIntegrationCollection : ICollectionFixture<RedisContainerFixture>;

/// <summary>Redis tests that measure allocated bytes, run alone as <see cref="AllocationCollection"/> does, with the same fixture.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class RedisAllocationCollection : ICollectionFixture<RedisContainerFixture>
{
    public const string Name = "RedisAllocation";
}
