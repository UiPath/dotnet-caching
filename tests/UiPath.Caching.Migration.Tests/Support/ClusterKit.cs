using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

// The faults of a replica-backed cluster that eng/keymove-kit.sh started, made with Redis commands only: a failover, a restart and a pause.
internal sealed class ClusterKit : IAsyncDisposable
{
    private const string PasswordSetting = "requirepass";
    private const int KeyCandidates = 64;

    private static readonly TimeSpan Settle = TimeSpan.FromSeconds(30);

    // Twice the election timeout of the kit: 2 x 2 x cluster-node-timeout.
    private static readonly TimeSpan ElectionCooldown = TimeSpan.FromSeconds(8);

    // Redis gives up a manual failover after 5 s, and the OK it answered does not change.
    private static readonly TimeSpan AskAgain = TimeSpan.FromSeconds(6);

    // When each node was last seen promoted, across the kits of one test run, and the masters seen at the last settle (null before the first).
    private static readonly ConcurrentDictionary<string, long> Promoted = new();
    private static readonly Lock MastersLock = new();

    private static readonly string LostWritePassword = "lost-" + Guid.NewGuid().ToString("N");
    private static HashSet<string>? Masters;
    private SlotMigration? _migration;

    private ClusterKit(ConnectionMultiplexer mux) => Mux = mux;

    public ConnectionMultiplexer Mux { get; }

    /// <summary>Skips the test unless the integration tests run against a cluster with a replica for every master.</summary>
    public static async Task<ClusterKit> CreateAsync()
    {
        Assert.SkipUnless(string.Equals(Environment.GetEnvironmentVariable("RUN_REDIS_INTEGRATION_TESTS"), "1", StringComparison.Ordinal), "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.");
        var connection = Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(connection), "Set REDIS_CLUSTER_CONNECTION_STRING to run the cluster fault tests.");
        Assert.SkipUnless(Environment.GetEnvironmentVariable("REDIS_CLUSTER_REPLICAS") == "1", "Start the cluster with eng/keymove-kit.sh, which gives every master a replica.");
        var mux = await ConnectionMultiplexer.ConnectAsync(connection + ",allowAdmin=true");
        return await CreateAsync(mux, static kit => kit.WaitSettledAsync());
    }

    /// <summary>Holds every client command on <paramref name="server"/> for <paramref name="span"/>.</summary>
    public static Task PauseAsync(IServer server, TimeSpan span) => server.ExecuteAsync("CLIENT", "PAUSE", ((long)span.TotalMilliseconds).ToString(System.Globalization.CultureInfo.InvariantCulture));

    /// <summary>The master that serves the slot of <paramref name="key"/>.</summary>
    public IServer MasterOf(RedisKey key)
    {
        var slot = Mux.HashSlot(key);
        var node = Nodes().Single(n => !n.IsReplica && n.Slots.Any(r => r.From <= slot && slot <= r.To));
        return Mux.GetServer(node.EndPoint);
    }

    public IServer ReplicaOf(IServer master)
    {
        var id = Nodes().Single(n => Equals(n.EndPoint, master.EndPoint)).NodeId;
        return Mux.GetServer(Nodes().Single(n => n.IsReplica && n.ParentNodeId == id).EndPoint);
    }

    /// <summary>The replica of the master of <paramref name="key"/> takes over its slots; with <paramref name="takeover"/> it does not wait for the master to agree.</summary>
    public async Task<IServer> FailoverAsync(RedisKey key, bool takeover = false)
    {
        var replica = ReplicaOf(MasterOf(key));
        await AskUntilAsync(
            () => takeover ? replica.ExecuteAsync("CLUSTER", "FAILOVER", "TAKEOVER") : replica.ExecuteAsync("CLUSTER", "FAILOVER"),
            async () => await RoleAsync(replica) == "master" && Equals(await ServingAsync(key), replica.EndPoint));
        await WaitSettledAsync();
        return replica;
    }

    /// <summary>A new key with <paramref name="prefix"/> on a shard that <see cref="OnRestedShard"/> picks.</summary>
    public RedisKey RestedKey(string prefix) =>
        OnRestedShard(Enumerable.Range(0, KeyCandidates).Select(_ => (RedisKey)(prefix + Guid.NewGuid().ToString("N"))));

    /// <summary>The first of <paramref name="keys"/> on a shard with no node promoted in the last 8 s, so its next election is not refused; when every shard has one, the key of the shard promoted longest ago.</summary>
    public RedisKey OnRestedShard(IEnumerable<RedisKey> keys)
    {
        var nodes = Nodes();
        var best = (Key: default(RedisKey), Age: TimeSpan.MinValue);
        foreach (var key in keys)
        {
            var master = MasterOf(key).EndPoint;
            var id = nodes.Single(n => Equals(n.EndPoint, master)).NodeId;
            var shard = nodes.Where(n => n.NodeId == id || n.ParentNodeId == id);
            var age = shard.Select(n => Promoted.TryGetValue(n.NodeId, out var at) ? TimeProvider.System.GetElapsedTime(at) : TimeSpan.MaxValue).Min();
            if (age >= ElectionCooldown)
            {
                return key;
            }

            if (age > best.Age)
            {
                best = (key, age);
            }
        }

        return best.Key;
    }

    /// <summary>Stops <paramref name="server"/> with SHUTDOWN NOSAVE and waits for a new Redis process and a settled cluster; the result is the run id of the new process.</summary>
    public async Task<string> RestartAsync(IServer server)
    {
        var runId = await ReadRunIdAsync(server);
        try
        {
            await server.ExecuteAsync("SHUTDOWN", "NOSAVE");
        }
        catch (RedisConnectionException ex) when (ClosedByShutdown(ex))
        {
            // The server closes the connection as it stops.
        }

        var restarted = runId;
        await UntilAsync(async () =>
        {
            restarted = await ReadRunIdAsync(server);
            return restarted != runId;
        });
        await WaitSettledAsync();
        return restarted;
    }

    /// <summary>Runs <paramref name="writes"/> on the master of <paramref name="key"/> while its replica cannot follow, then lets the replica take over, so those writes are acknowledged and then lost, as in a failover that drops what it had not replicated.</summary>
    public Task<IServer> LoseWritesAsync(RedisKey key, Func<Task> writes)
    {
        var master = MasterOf(key);
        return LoseWritesAsync(master, ReplicaOf(master), writes);
    }

    /// <summary>Starts moving <paramref name="slot"/> to another master and migrates only <paramref name="keys"/> of it, so the slot is split between the two.</summary>
    public async Task<SlotMigration> BeginMigrationAsync(int slot, params RedisKey[] keys)
    {
        var nodes = Nodes();
        var source = nodes.Single(n => !n.IsReplica && n.Slots.Any(r => r.From <= slot && slot <= r.To));
        var target = nodes.First(n => !n.IsReplica && n.Slots.Count > 0 && n.NodeId != source.NodeId);
        var (from, to) = (Mux.GetServer(source.EndPoint!), Mux.GetServer(target.EndPoint!));
        var migration = new SlotMigration(slot, from, to, source.NodeId, target.NodeId);
        await to.ExecuteAsync("CLUSTER", "SETSLOT", slot, "IMPORTING", source.NodeId);
        _migration = migration;
        await from.ExecuteAsync("CLUSTER", "SETSLOT", slot, "MIGRATING", target.NodeId);
        await MigrateAsync(migration, keys);
        return migration;
    }

    /// <summary>Migrates the rest of the slot and gives it to the new master on every master.</summary>
    public async Task FinishMigrationAsync(SlotMigration migration)
    {
        while (true)
        {
            var left = (RedisResult[]?)await migration.From.ExecuteAsync("CLUSTER", "GETKEYSINSLOT", migration.Slot, 100) ?? [];
            if (left.Length == 0)
            {
                break;
            }

            await MigrateAsync(migration, [.. left.Select(k => (RedisKey)(string?)k)]);
        }

        foreach (var master in Nodes().Where(n => !n.IsReplica && n.Slots.Count > 0).Select(n => Mux.GetServer(n.EndPoint!)).Append(migration.To).Distinct())
        {
            await master.ExecuteAsync("CLUSTER", "SETSLOT", migration.Slot, "NODE", migration.TargetId);
        }

        _migration = null;
        await WaitSettledAsync();
    }

    /// <summary>Waits until every master reports the cluster ok, every master has a linked replica, and every node sees the same masters, slots and replicas.</summary>
    public Task WaitSettledAsync() => UntilAsync(async () =>
    {
        await Mux.ConfigureAsync();
        var nodes = Nodes();
        if (nodes.Any(n => n.EndPoint is null))
        {
            return false;
        }

        var masters = nodes.Where(n => !n.IsReplica && n.Slots.Count > 0).ToList();
        var replicas = nodes.Where(n => n.IsReplica).ToList();
        if (masters.Count == 0 || masters.Any(m => !replicas.Any(r => r.ParentNodeId == m.NodeId)))
        {
            return false;
        }

        foreach (var master in masters)
        {
            var info = (string?)await Mux.GetServer(master.EndPoint).ExecuteAsync("CLUSTER", "INFO");
            if (info?.Contains("cluster_state:ok", StringComparison.Ordinal) != true)
            {
                return false;
            }
        }

        foreach (var replica in replicas)
        {
            if (!replica.IsConnected || !await ReplicaIsReadyAsync(Mux.GetServer(replica.EndPoint)))
            {
                return false;
            }
        }

        // A node that has not yet learned of a failover drops the next manual failover of its shard, and a replica that has not yet learned of a moved slot
        // sends its readers back to the old master, so every node must agree with the client's view.
        var view = new ShardView(masters.ToDictionary(m => m.NodeId, m => string.Join(' ', m.Slots)), replicas.ToDictionary(r => r.NodeId, r => r.ParentNodeId!));
        foreach (var node in nodes)
        {
            // Over RESP3 the reply is a verbatim string, and ToString(out _) drops its "txt:" prefix.
            var reply = await Mux.GetServer(node.EndPoint).ExecuteAsync("CLUSTER", "NODES");
            if (!view.Matches(ShardView.Parse(reply.ToString(out _))))
            {
                return false;
            }
        }

        NotePromotions(masters);
        return true;
    });

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (_migration is { } migration)
            {
                await FinishMigrationAsync(migration);
            }
        }
        finally
        {
            await Mux.DisposeAsync();
        }
    }

    internal static async Task<ClusterKit> CreateAsync(ConnectionMultiplexer mux, Func<ClusterKit, Task> settle)
    {
        var kit = new ClusterKit(mux);
        try
        {
            await settle(kit);
            return kit;
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }

    // A stop closes the socket, or resets it when the server exits with unread input, such as a heartbeat sent with the SHUTDOWN.
    internal static bool ClosedByShutdown(RedisConnectionException ex) =>
        ex.FailureType == ConnectionFailureType.SocketClosed
        || (ex.FailureType == ConnectionFailureType.SocketFailure && ex.InnerException is IOException { InnerException: SocketException { SocketErrorCode: SocketError.ConnectionReset } });

    internal static async Task<string> ReadRunIdAsync(IServer server) =>
        (await server.InfoAsync("server")).SelectMany(section => section).Single(field => field.Key == "run_id").Value;

    internal static async Task UntilAsync(Func<Task<bool>> condition, TimeProvider? time = null)
    {
        time ??= TimeProvider.System;
        var started = time.GetTimestamp();
        while (true)
        {
            try
            {
                if (await condition())
                {
                    return;
                }
            }
            catch (Exception ex) when (ex is RedisException or RedisTimeoutException)
            {
                // A node that is restarting or failing over answers again shortly.
            }

            if (time.GetElapsedTime(started) > Settle)
            {
                throw new TimeoutException("The cluster did not settle in time.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(200), time);
        }
    }

    /// <summary>Asks for a failover, and asks again when Redis gave it up, until <paramref name="done"/>.</summary>
    internal static async Task AskUntilAsync(Func<Task> ask, Func<Task<bool>> done, TimeProvider? time = null)
    {
        time ??= TimeProvider.System;
        await ask();
        var asked = time.GetTimestamp();
        await UntilAsync(
            async () =>
            {
                if (await done())
                {
                    return true;
                }

                if (time.GetElapsedTime(asked) > AskAgain)
                {
                    try
                    {
                        await ask();
                    }
                    finally
                    {
                        asked = time.GetTimestamp();
                    }
                }

                return false;
            },
            time);
    }

    internal async Task<IServer> LoseWritesAsync(IServer master, IServer replica, Func<Task> writes)
    {
        var endpoint = master.EndPoint;
        try
        {
            // Existing clients stay authenticated. Redis rejects the replica's next connection.
            await master.ConfigSetAsync(PasswordSetting, LostWritePassword);
            await master.ExecuteAsync("CLIENT", "KILL", "TYPE", "replica");
            await writes();
            await replica.ExecuteAsync("CLUSTER", "FAILOVER", "TAKEOVER");
            await UntilAsync(async () => await RoleAsync(replica) == "master");
        }
        finally
        {
            await ResetPasswordAsync(master, endpoint);
        }

        await WaitSettledAsync();

        // The old master serves reads as a replica only once it has synced from the new one and dropped what it alone held.
        await UntilAsync(async () => await RoleAsync(master) == "slave" && await ReplicaIsReadyAsync(master));
        return replica;
    }

    private static async Task ResetPasswordAsync(IServer master, EndPoint endpoint)
    {
        if (master.IsConnected)
        {
            try
            {
                await master.ConfigSetAsync(PasswordSetting, string.Empty);
                return;
            }
            catch (Exception ex) when (ex is RedisException or RedisTimeoutException or ObjectDisposedException)
            {
                // A reconnected client needs the temporary password.
            }
        }

        var options = new ConfigurationOptions { AllowAdmin = true, Password = LostWritePassword };
        options.EndPoints.Add(endpoint);
        await using var connection = await ConnectionMultiplexer.ConnectAsync(options);
        await connection.GetServer(endpoint).ConfigSetAsync(PasswordSetting, string.Empty);
    }

    private static void NotePromotions(List<ClusterNode> masters)
    {
        var now = TimeProvider.System.GetTimestamp();
        lock (MastersLock)
        {
            foreach (var master in masters.Where(m => Masters?.Contains(m.NodeId) == false))
            {
                Promoted[master.NodeId] = now;
            }

            Masters = [.. masters.Select(m => m.NodeId)];
        }
    }

    private static async Task<bool> ReplicaIsReadyAsync(IServer server)
    {
        var info = (await server.InfoAsync("replication")).SelectMany(section => section).ToDictionary();
        return info.GetValueOrDefault("master_link_status") == "up" && info.GetValueOrDefault("master_sync_in_progress") == "0";
    }

    private static async Task<string?> RoleAsync(IServer server)
    {
        var role = await server.ExecuteAsync("ROLE");
        return ((RedisResult[]?)role)?[0].ToString();
    }

    private static async Task MigrateAsync(SlotMigration migration, RedisKey[] keys)
    {
        if (keys.Length == 0)
        {
            return;
        }

        var target = (IPEndPoint)migration.To.EndPoint;
        object[] args = ["MIGRATE", target.Address.ToString(), target.Port, string.Empty, 0, 5000, "KEYS", .. keys.Select(k => (object)k.ToString())];
        await migration.From.ExecuteAsync((string)args[0], args[1..]);
    }

    private async Task<EndPoint?> ServingAsync(RedisKey key)
    {
        await Mux.ConfigureAsync();
        var slot = Mux.HashSlot(key);
        return Nodes().SingleOrDefault(n => !n.IsReplica && n.Slots.Any(r => r.From <= slot && slot <= r.To))?.EndPoint;
    }

    private ICollection<ClusterNode> Nodes() =>
        Mux.GetServers().First(s => s.IsConnected).ClusterConfiguration?.Nodes ?? throw new InvalidOperationException("The servers are not a cluster.");
}

// The slots of each master that serves some and the master of each replica, by node id, as one node sees them.
internal sealed record ShardView(Dictionary<string, string> Masters, Dictionary<string, string> Replicas)
{
    private const int FlagsField = 2;
    private const int MasterField = 3;
    private const int FirstSlotField = 8;
    private const string MasterFlag = "master";
    private const string ReplicaFlag = "slave";

    public static ShardView Parse(string? nodes)
    {
        var view = new ShardView([], []);
        foreach (var fields in (nodes ?? string.Empty).Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).Select(line => line.Split(' ')))
        {
            var flags = fields[FlagsField].Split(',');
            if (flags.Contains(ReplicaFlag))
            {
                view.Replicas[fields[0]] = fields[MasterField];
            }
            else if (flags.Contains(MasterFlag) && fields.Length > FirstSlotField)
            {
                // A node marks a slot on its way in or out in brackets, and no other node shows the mark.
                view.Masters[fields[0]] = string.Join(' ', fields[FirstSlotField..].Where(slots => slots[0] != '['));
            }
        }

        return view;
    }

    public bool Matches(ShardView other) =>
        Same(Masters, other.Masters) && Same(Replicas, other.Replicas);

    private static bool Same(Dictionary<string, string> one, Dictionary<string, string> other) =>
        one.Count == other.Count && one.All(pair => other.GetValueOrDefault(pair.Key) == pair.Value);
}

// A slot on its way from one master to another.
internal sealed record SlotMigration(int Slot, IServer From, IServer To, string SourceId, string TargetId);
