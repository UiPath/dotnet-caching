using System.Net;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Probes one side of a move: every master its view reaches, then scan, slot enforcement, and every command it denies.</summary>
internal static partial class SideProbe
{
    // A key is created
    // by SET ... PX or followed at once by PEXPIRE (after PERSIST and after HSET), so a command that fails halfway leaves a key that expires.
    private const string ProbeScript = """
        local function check(command, ...)
          local reply = redis.pcall(command, ...)
          if type(reply) == 'table' and reply.err then
            error("probe command '" .. command .. "': " .. reply.err)
          end
          return reply
        end
        local t = check('TIME')
        check('SET', KEYS[1], 'v', 'PX', 60000)
        check('GET', KEYS[1])
        check('EXISTS', KEYS[1])
        check('PEXPIRE', KEYS[1], 60001)
        check('PEXPIREAT', KEYS[1], (tonumber(t[1]) + 60) * 1000 + 1)
        check('PERSIST', KEYS[1])
        check('PEXPIRE', KEYS[1], 60001)
        check('HSET', KEYS[2], 'f', 'v')
        check('PEXPIRE', KEYS[2], 60001)
        check('HSETNX', KEYS[2], 'g', 'v')
        check('HGET', KEYS[2], 'f')
        check('HMGET', KEYS[2], 'f', 'g')
        check('HEXISTS', KEYS[2], 'f')
        check('HGETALL', KEYS[2])
        check('HKEYS', KEYS[2])
        check('HLEN', KEYS[2])
        check('HINCRBY', KEYS[2], 'counter', 1)
        check('HDEL', KEYS[2], 'f', 'g', 'counter')
        check('SISMEMBER', KEYS[3], 'token')
        check('SADD', KEYS[3], 'token')
        check('PEXPIRE', KEYS[3], 60001)
        check('DEL', KEYS[3])
        return 1
        """;

    private const string TwoKeyScript = "return redis.call('EXISTS', KEYS[1], KEYS[2])";
    private const int WaitAttempts = 5;
    private const long WaitMilliseconds = 3000;
    private const long UnlistedWaitMilliseconds = 500;
    private const long ProbeExpiryMilliseconds = 60001;
    private const int DefaultScanCount = 1000;
    private const int FirstProbeSlot = 0;
    private const int SecondProbeSlot = 8000;
    private const int SecondProbeTries = 16;
    private const int CandidateRanges = 3;
    private static readonly TimeSpan DefaultScanBudget = TimeSpan.FromSeconds(30);

    private enum ReplicaAnswer
    {
        NotAsked,
        Unanswered,
        Confirmed,
    }

    /// <summary>Probes the side behind <paramref name="connector"/>; <paramref name="connectorPrefix"/> is the key prefix the connector adds, empty for none.</summary>
    public static async Task<SideCapabilities> ProbeConnectorAsync(IRedisConnector connector, string probePrefix, string scanPattern, string connectorPrefix, IDatabase? unlistedWaitOn, CancellationToken cancellationToken)
    {
        var options = await SideConnections.ConfigurationOfAsync(connector, cancellationToken).ConfigureAwait(false);
        return await ProbeAsync(connector.Database, probePrefix, scanPattern, DefaultScanBudget, peerOptions: options, connectorPrefix: connectorPrefix, unlistedWaitOn: unlistedWaitOn, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    public static Task<SideCapabilities> ProbeAsync(
        IDatabase database,
        string probePrefix,
        string scanPattern,
        bool? slotEnforced = null,
        int scanCount = DefaultScanCount,
        TimeProvider? timeProvider = null,
        IDatabase? competingDatabase = null,
        ConfigurationOptions? peerOptions = null,
        CancellationToken cancellationToken = default) =>
        ProbeAsync(database, probePrefix, scanPattern, DefaultScanBudget, slotEnforced, scanCount, timeProvider, competingDatabase, peerOptions, cancellationToken: cancellationToken);

    public static async Task<SideCapabilities> ProbeAsync(
        IDatabase database,
        string probePrefix,
        string scanPattern,
        TimeSpan? scanBudget,
        bool? slotEnforced = null,
        int scanCount = DefaultScanCount,
        TimeProvider? timeProvider = null,
        IDatabase? competingDatabase = null,
        ConfigurationOptions? peerOptions = null,
        string connectorPrefix = "",
        IDatabase? unlistedWaitOn = null,
        CancellationToken cancellationToken = default)
    {
        var clock = timeProvider ?? TimeProvider.System;
        var nonce = MoveScripts.NewNonce();
        var denied = new List<string>();
        var (targets, unreachable) = await MastersAsync(database, probePrefix, nonce, cancellationToken).ConfigureAwait(false);
        var (connection, failed) = competingDatabase is null && peerOptions is not null
            ? await OpenProbePeerAsync(peerOptions, clock, cancellationToken).ConfigureAwait(false)
            : (null, false);
        await using var ownedPeer = connection;
        var peer = competingDatabase ?? PeerDatabase(database, ownedPeer);
        if (failed)
        {
            foreach (var target in targets)
            {
                denied.Add(Denial(AtomicPeerConnection, target.EndPoint));
            }
        }
        var masters = new List<MasterCapabilities>();
        var uncleaned = new List<EndPoint>();
        foreach (var (endpoint, key) in targets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            masters.Add(await MasterAsync(database, peer, database.Multiplexer.GetServer(endpoint), key, denied, uncleaned, clock, unlistedWaitOn, cancellationToken).ConfigureAwait(false));
        }

        var first = database.Multiplexer.GetServer(targets[0].EndPoint);
        var enforced = slotEnforced ?? (!masters.TrueForAll(static m => m.Scripts) || await SlotEnforcedAsync(first, SlotProbeKeys(connectorPrefix, probePrefix, nonce), denied).ConfigureAwait(false));
        var cluster = first.ServerType == ServerType.Cluster;
        var proxy = first.ServerType is ServerType.Twemproxy or ServerType.Envoyproxy || (!cluster && enforced);
        var units = proxy ? [first] : ClusterServers.Nodes(database.Multiplexer.GetServers()).Where(static s => !s.IsReplica && s.IsConnected).ToList();
        var index = database.Database;
        var scan = await ScanAsync(units, index, scanPattern, proxy, denied, scanCount, scanBudget, clock, cancellationToken).ConfigureAwait(false);
        var typedScan = scan != ScanMode.None && await TypedScanAsync(units, index, scanPattern, scanCount, denied, cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        var (publish, subscribe, shardedPublish) = await PubSubAsync(database.Multiplexer, first.EndPoint, targets[0].Key, denied).ConfigureAwait(false);
        return new SideCapabilities(masters, scan, enforced, denied, unreachable)
        {
            Uncleaned = uncleaned,
            TypedScan = typedScan,
            PubSub = publish && subscribe,
            ShardedPublish = shardedPublish,
        };
    }

    // The slot probe goes to the server without the connector's prefix, so an ACL that allows only the prefix's keys would deny it.
    // The probe keys take the prefix when two of them can fall in two slots with it. A tagged prefix would put every key in its own slot.
    // The keys are compared with their nonce: an empty brace pair in the prefix makes Redis hash the whole key, so the second key tries
    // other tags until the two slots differ.
    internal static (string First, string Second) SlotProbeKeys(string connectorPrefix, string probePrefix, string nonce)
    {
        if (connectorPrefix.Length > 0)
        {
            var first = SlotProbeKey(connectorPrefix + probePrefix, FirstProbeSlot, nonce);
            for (var slot = SecondProbeSlot; slot < SecondProbeSlot + SecondProbeTries; slot++)
            {
                var second = SlotProbeKey(connectorPrefix + probePrefix, slot, nonce);
                if (HashSlot.Of(first) != HashSlot.Of(second))
                {
                    return (first, second);
                }
            }
        }

        return (SlotProbeKey(probePrefix, FirstProbeSlot, nonce), SlotProbeKey(probePrefix, SecondProbeSlot, nonce));
    }

    /// <summary>The connected primaries the view reaches, each with a probe key base it owns, and the primaries that are not connected.</summary>
    internal static async Task<(List<(EndPoint EndPoint, string Key)> Masters, List<EndPoint> Unreachable)> MastersAsync(IDatabase database, string probePrefix, string nonce, CancellationToken cancellationToken)
    {
        var primaries = ClusterServers.Nodes(database.Multiplexer.GetServers()).Where(static s => !s.IsReplica).ToList();
        var unreachable = primaries.Where(static s => !s.IsConnected).Select(static s => s.EndPoint).ToList();
        var servers = primaries.Where(static s => s.IsConnected).ToList();
        var connected = servers.ConvertAll(static s => s.EndPoint);
        var found = await SlotOwnersAsync(database, servers, connected, probePrefix, nonce, cancellationToken).ConfigureAwait(false)
            ?? await SlotWalkAsync(database, connected, probePrefix, nonce, cancellationToken).ConfigureAwait(false);

        return found.Count > 0 ? (found, unreachable) : throw new RedisException($"The probe keys have no reachable master (unreachable: {string.Join(", ", unreachable)}).");
    }

    // A walk is a round trip per slot, so only a few slots that the cluster's own map gives each primary are asked. Null when they do not settle it: there is no map, or it is stale.
    private static async Task<List<(EndPoint EndPoint, string Key)>?> SlotOwnersAsync(IDatabase database, List<IServer> servers, List<EndPoint> connected, string probePrefix, string nonce, CancellationToken cancellationToken)
    {
        if (ClusterServers.SlotMaps(servers) is not { Count: > 0 } maps)
        {
            return null;
        }

        var owners = maps.SelectMany(static map => map).OrderBy(static range => range.From).GroupBy(static range => range.Owner).ToList();
        var asked = owners.Where(owner => connected.Contains(owner.Key)).ToList();
        var found = new List<(EndPoint EndPoint, string Key)>();
        foreach (var owner in asked)
        {
            foreach (var slot in owner.Select(static range => range.From).Distinct().Take(CandidateRanges))
            {
                if (IsFound(found, owner.Key))
                {
                    break;
                }

                await AskSlotAsync(database, connected, found, probePrefix, slot, nonce, cancellationToken).ConfigureAwait(false);
            }
        }

        if (found.Count == 0)
        {
            return null;
        }

        return asked.TrueForAll(owner => IsFound(found, owner.Key)) || await PinsSlotAsync(database, probePrefix, nonce).ConfigureAwait(false) ? found : null;
    }

    // Whether the prefix, with the connection's own, puts the probe keys of different slots in one, as a hash tag does. False when the connection's prefix cannot be read.
    private static async Task<bool> PinsSlotAsync(IDatabase database, string probePrefix, string nonce)
    {
        var prefix = ConnectorKeyPrefix.TryRead(database, out var read) ? read : await ConnectorKeyPrefix.EchoAsync(database).ConfigureAwait(false);
        return prefix is not null && SlotOf(FirstProbeSlot) == SlotOf(SecondProbeSlot);

        int SlotOf(int slot) => HashSlot.Of([.. prefix, .. Encoding.UTF8.GetBytes(SlotProbeKey(probePrefix, slot, nonce))]);
    }

    private static async Task<List<(EndPoint EndPoint, string Key)>> SlotWalkAsync(IDatabase database, List<EndPoint> connected, string probePrefix, string nonce, CancellationToken cancellationToken)
    {
        var found = new List<(EndPoint EndPoint, string Key)>();
        for (var slot = 0; slot < HashSlot.Count; slot++)
        {
            await AskSlotAsync(database, connected, found, probePrefix, slot, nonce, cancellationToken).ConfigureAwait(false);
            if (found.Count > 0 && (database.Multiplexer.GetServer(found[0].EndPoint).ServerType != ServerType.Cluster || connected.TrueForAll(c => IsFound(found, c))))
            {
                break;
            }
        }

        return found;
    }

    private static async Task AskSlotAsync(IDatabase database, List<EndPoint> connected, List<(EndPoint EndPoint, string Key)> found, string probePrefix, int slot, string nonce, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var key = SlotProbeKey(probePrefix, slot, nonce);
        var endpoint = await database.IdentifyEndpointAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false);
        if (endpoint is not null && connected.Contains(endpoint) && !IsFound(found, endpoint))
        {
            found.Add((endpoint, key));
        }
    }

    private static bool IsFound(List<(EndPoint EndPoint, string Key)> found, EndPoint endpoint) => found.Exists(f => Equals(f.EndPoint, endpoint));

    private static async Task<MasterCapabilities> MasterAsync(IDatabase database, IDatabase? peer, IServer server, string key, List<string> denied, List<EndPoint> uncleaned, TimeProvider clock, IDatabase? unlistedWaitOn, CancellationToken cancellationToken)
    {
        RedisKey first = $"{key}:a";
        RedisKey second = $"{key}:b";
        RedisKey absent = $"{key}:caps";
        RedisKey[] keys = [first, second, $"{key}:t", $"{key}:f", $"{key}:m", absent];
        var (canDelete, canExpire) = await PreflightAsync(database, server.EndPoint, keys, denied).ConfigureAwait(false);
        var safe = canDelete || canExpire;
        try
        {
            var (hashes, scripts, transactions, atomic) = safe
                ? await ControlCommandsAsync(database, peer, server, keys, canDelete, denied, uncleaned, clock).ConfigureAwait(false)
                : (false, false, false, false);
            var replicas = await ReplicasAsync(server, denied).ConfigureAwait(false);
            // Only the start of a host gives a connection to ask on.
            var atStart = unlistedWaitOn is not null;
            var wait = ReplicaAnswer.NotAsked;
            if (safe && unlistedWaitOn is not null && replicas is null or 0)
            {
                wait = await UnlistedWaitAsync(unlistedWaitOn, server.EndPoint, first, canDelete, denied, uncleaned, cancellationToken).ConfigureAwait(false);
            }
            else if (safe && replicas != 0)
            {
                wait = await WaitAsync(database, server, first, replicas, atStart, denied, cancellationToken).ConfigureAwait(false);
            }

            var eviction = await EvictionPolicyAsync(server).ConfigureAwait(false);
            var (clientIdDenied, infoDenied, needsAdmin) = await ProofAsync(server, denied).ConfigureAwait(false);
            var hashScan = await KeyCommandAsync(database, server.EndPoint, denied, "HSCAN", absent, "0").ConfigureAwait(false);
            return new MasterCapabilities(server.EndPoint, server.Version, scripts, transactions, hashes, wait == ReplicaAnswer.Confirmed, replicas, eviction)
            {
                WaitUnanswered = wait == ReplicaAnswer.Unanswered,
                ClientIdDenied = clientIdDenied,
                ScriptAtomic = atomic,
                InfoDenied = infoDenied,
                NeedsAdmin = needsAdmin,
                DeleteUnavailable = !canDelete,
                UnsafeProbeWrites = !safe,
                KeyType = await KeyCommandAsync(database, server.EndPoint, denied, "TYPE", absent).ConfigureAwait(false),
                PExpireTime = await KeyCommandAsync(database, server.EndPoint, denied, "PEXPIRETIME", absent).ConfigureAwait(false),
                ExpireTime = await KeyCommandAsync(database, server.EndPoint, denied, "EXPIRETIME", absent).ConfigureAwait(false),
                PTtl = await KeyCommandAsync(database, server.EndPoint, denied, "PTTL", absent).ConfigureAwait(false),
                PExpire = canExpire,
                HashScan = hashScan,
                HashFieldTtl = await HashFieldTtlAsync(database, server.EndPoint, absent, denied).ConfigureAwait(false),
                Streams = await StreamsAsync(database, server.EndPoint, absent, denied).ConfigureAwait(false),
                AppendOnlyPersistence = await ProbeAppendOnlyPersistenceAsync(server, denied).ConfigureAwait(false),
                ContractMetadata = !safe || !canDelete || (await CheckContractMetadataAsync(database, server.EndPoint, absent, denied).ConfigureAwait(false) && hashScan),
            };
        }
        finally
        {
            if (safe)
            {
                await CleanAsync(database, server.EndPoint, keys, canDelete, uncleaned).ConfigureAwait(false);
            }
        }
    }

    private static async Task<(bool Hashes, bool Scripts, bool Transactions, bool Atomic)> ControlCommandsAsync(
        IDatabase database,
        IDatabase? peer,
        IServer server,
        RedisKey[] keys,
        bool canDelete,
        List<string> denied,
        List<EndPoint> uncleaned,
        TimeProvider clock)
    {
        var hashes = await HashesAsync(database, server.EndPoint, keys[0], denied).ConfigureAwait(false);
        await CleanAsync(database, server.EndPoint, keys, canDelete, uncleaned).ConfigureAwait(false);
        var scripts = await ScriptsAsync(database, server, keys[..3], denied).ConfigureAwait(false);
        await CleanAsync(database, server.EndPoint, keys, canDelete, uncleaned).ConfigureAwait(false);
        var atomic = scripts && canDelete && await ScriptAtomicAsync(database, peer, server, [keys[0], keys[1], keys[2]], denied).ConfigureAwait(false);
        await CleanAsync(database, server.EndPoint, keys, canDelete, uncleaned).ConfigureAwait(false);
        var transactions = canDelete && await TransactionsAsync(database, server.EndPoint, keys, denied, clock).ConfigureAwait(false);
        await CleanAsync(database, server.EndPoint, keys, canDelete, uncleaned).ConfigureAwait(false);
        return (hashes, scripts, transactions, atomic);
    }

    /// <summary>DEL and PEXPIRE on keys that do not exist, before the first write: whether the probe keys can be deleted, and whether a key can be given an expiry.</summary>
    private static async Task<(bool CanDelete, bool CanExpire)> PreflightAsync(IDatabase database, EndPoint endpoint, RedisKey[] keys, List<string> denied)
    {
        var canDelete = true;
        var canExpire = true;
        try
        {
            await database.KeyDeleteAsync(keys, CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            canDelete = false;
            ReportCapabilityDenial(ex, "DEL", endpoint, denied);
        }

        try
        {
            await database.KeyExpireAsync(keys[0], TimeSpan.FromMilliseconds(ProbeExpiryMilliseconds), CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            canExpire = false;
            ReportCapabilityDenial(ex, "PEXPIRE", endpoint, denied);
        }

        return (canDelete, canExpire);
    }

    /// <summary>Deletes the probe keys, so a script that stopped halfway on a denial does not leave a key of the wrong type for the next probe.</summary>
    private static async Task CleanAsync(IDatabase database, EndPoint endpoint, RedisKey[] keys, bool canDelete, List<EndPoint> uncleaned)
    {
        try
        {
            if (canDelete)
            {
                await database.KeyDeleteAsync(keys, CommandFlags.DemandMaster).ConfigureAwait(false);
                return;
            }
        }
        catch (Exception ex) when (ex is RedisException or RedisTimeoutException or RedisCommandException)
        {
            // Reported below, never dropped.
        }

        if (!uncleaned.Contains(endpoint))
        {
            uncleaned.Add(endpoint);
        }
    }

    private static bool Denies(Exception ex) =>
        ex is RedisServerException server
        && (server.Message.Contains("NOPERM", StringComparison.OrdinalIgnoreCase)
            || server.Message.Contains("unknown command", StringComparison.OrdinalIgnoreCase)
            || server.Message.Contains("ACL failure", StringComparison.OrdinalIgnoreCase));

    private static string Denial(string command, EndPoint endpoint) => $"{command}@{endpoint}";

    /// <summary>The command a denial names (<c>... to run the 'hdel' command</c>); null when the message does not name one.</summary>
    private static string? DeniedCommand(string message)
    {
        var probe = CommandAfter(message, "probe command '");
        return probe ?? CommandAfter(message, "run the '");
    }

    private static string? CommandAfter(string message, string marker)
    {
        var start = message.IndexOf(marker, StringComparison.OrdinalIgnoreCase);
        if (start < 0)
        {
            return null;
        }

        start += marker.Length;
        var end = message.IndexOf('\'', start);
        return end > start ? message[start..end] : null;
    }

    /// <summary>HSET, HSETNX, HGETALL, HKEYS, HLEN and HDEL on the control-like key, outside a script.</summary>
    private static async Task<bool> HashesAsync(IDatabase database, EndPoint endpoint, RedisKey key, List<string> denied)
    {
        try
        {
            if (!await CreateHashAsync(database, key).ConfigureAwait(false))
            {
                denied.Add(Denial("HASH", endpoint));
                return false;
            }

            await database.HashSetAsync(key, "g", "v", When.NotExists, CommandFlags.DemandMaster).ConfigureAwait(false);
            await database.HashGetAllAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false);
            await database.HashKeysAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false);
            await database.HashLengthAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false);
            await database.HashDeleteAsync(key, ["f", "g"], CommandFlags.DemandMaster).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (Denies(ex) || RedisUtils.RefusesScript(ex))
        {
            denied.Add(Denial("HASH", endpoint));
            return false;
        }
    }

    /// <summary>HSET and PEXPIRE together: one script, else one transaction, else the two commands one after the other; false when the transaction ran but did not commit.</summary>
    private static async Task<bool> CreateHashAsync(IDatabase database, RedisKey key)
    {
        try
        {
            await database.ScriptEvaluateAsync(
                $"redis.call('HSET', KEYS[1], 'f', 'v') redis.call('PEXPIRE', KEYS[1], {ProbeExpiryMilliseconds}) return 1",
                [key],
                flags: CommandFlags.DemandMaster).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            // Scripts are refused or the denial is inside this one: the transaction decides.
        }

        try
        {
            var transaction = database.CreateTransaction();
            var set = transaction.HashSetAsync(key, "f", "v");
            var expire = transaction.KeyExpireAsync(key, TimeSpan.FromMilliseconds(ProbeExpiryMilliseconds));
            var executed = await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false);
            await Task.WhenAll(set, expire).ConfigureAwait(false);
            return executed;
        }
        catch (Exception ex) when (Denies(ex) || (ex is RedisServerException && (ex.Message.Contains("EXEC without MULTI", StringComparison.OrdinalIgnoreCase) || ex.Message.StartsWith("EXECABORT", StringComparison.OrdinalIgnoreCase))))
        {
            // Transactions are refused as well.
        }

        await database.HashSetAsync(key, "f", "v", flags: CommandFlags.DemandMaster).ConfigureAwait(false);
        await database.KeyExpireAsync(key, TimeSpan.FromMilliseconds(ProbeExpiryMilliseconds), CommandFlags.DemandMaster).ConfigureAwait(false);
        return true;
    }

    /// <summary>Runs the control commands with EVAL and EVALSHA and verifies that the server permits SCRIPT LOAD.</summary>
    private static async Task<bool> ScriptsAsync(IDatabase database, IServer server, RedisKey[] keys, List<string> denied)
    {
        try
        {
            await database.ScriptEvaluateAsync(ProbeScript, keys, flags: CommandFlags.DemandMaster | CommandFlags.NoScriptCache).ConfigureAwait(false);
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            return ReportRefusal(ex, "EVAL");
        }

        byte[] hash;
        try
        {
            hash = await server.ScriptLoadAsync(ProbeScript, CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            return ReportRefusal(ex, "SCRIPT LOAD");
        }

        try
        {
            await database.ScriptEvaluateAsync(hash, keys, flags: CommandFlags.DemandMaster).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            return ReportRefusal(ex, "EVALSHA");
        }

        bool ReportRefusal(Exception exception, string command)
        {
            var message = exception.Message;
            denied.Add(Denial(InsideScript(message) ? $"script:{DeniedCommand(message) ?? message.Split('\n')[0].Trim()}" : command, server.EndPoint));
            return false;
        }
    }

    private static bool InsideScript(string message) =>
        message.Contains("Error running script", StringComparison.OrdinalIgnoreCase)
        || message.Contains("user_script", StringComparison.OrdinalIgnoreCase)
        || message.Contains("ACL failure in script", StringComparison.OrdinalIgnoreCase);

    /// <summary>Exercises the checked fallback with its control, fence, data, marker and token keys in one slot.</summary>
    private static async Task<bool> TransactionsAsync(IDatabase database, EndPoint endpoint, RedisKey[] keys, List<string> denied, TimeProvider clock)
    {
        var (control, data, tokens, fence, marker) = (keys[0], keys[1], keys[2], keys[3], keys[4]);
        var life = TimeSpan.FromMilliseconds(ProbeExpiryMilliseconds);
        var reads = await CheckWatchReadsAsync(database, endpoint, control, data, tokens, denied).ConfigureAwait(false);
        var tokenWrite = await CheckTokenWriteAsync(database, endpoint, tokens, denied).ConfigureAwait(false);
        if (!reads || !tokenWrite)
        {
            return false;
        }

        List<Task> queued = [];
        try
        {
            var transaction = database.CreateTransaction();
            transaction.AddCondition(Condition.HashNotExists(control, "id"));
            transaction.AddCondition(Condition.StringEqual(fence, RedisValue.Null));
            transaction.AddCondition(Condition.StringEqual(data, RedisValue.Null));
            transaction.AddCondition(Condition.StringEqual(marker, RedisValue.Null));
            transaction.AddCondition(Condition.SetNotContains(tokens, "token"));
            var atSecond = clock.GetUtcNow().UtcDateTime.AddMinutes(1);
            Task[] commands =
            [
                transaction.StringSetAsync(data, "v", life),
                transaction.StringGetAsync(data),
                transaction.KeyExistsAsync(data),
                transaction.KeyExpireAsync(data, life),
                transaction.KeyExpireAsync(data, new DateTime(atSecond.Ticks - (atSecond.Ticks % TimeSpan.TicksPerSecond) + (TimeSpan.TicksPerMillisecond * 500), DateTimeKind.Utc)),
                transaction.KeyPersistAsync(data),
                transaction.KeyExpireAsync(data, life),
                transaction.ExecuteAsync("TIME"),
                transaction.HashSetAsync(control, "f", "v"),
                transaction.KeyExpireAsync(control, life),
                transaction.HashSetAsync(control, "g", "v", When.NotExists),
                transaction.HashGetAllAsync(control),
                transaction.HashKeysAsync(control),
                transaction.HashLengthAsync(control),
                transaction.HashIncrementAsync(control, "counter"),
                transaction.HashDeleteAsync(control, ["f", "g", "counter"]),
                transaction.KeyDeleteAsync(marker),
                transaction.SetAddAsync(tokens, "token"),
                transaction.KeyExpireAsync(tokens, life),
            ];
            queued.AddRange(commands);
            var executed = await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false);
            if (executed)
            {
                await Task.WhenAll(queued).ConfigureAwait(false);
            }
            else if (await QueuedDenialAsync(queued).ConfigureAwait(false) is { } command)
            {
                denied.Add(Denial(command, endpoint));
            }

            return executed;
        }
        catch (Exception ex) when (Denies(ex) || (ex is RedisServerException && (ex.Message.Contains("EXEC without MULTI", StringComparison.OrdinalIgnoreCase) || ex.Message.StartsWith("EXECABORT", StringComparison.OrdinalIgnoreCase))))
        {
            // A server that refuses MULTI answers the EXEC that follows with this error; a refused queued command aborts the EXEC.
            denied.Add(Denial(await QueuedDenialAsync(queued).ConfigureAwait(false) ?? DeniedCommand(ex.Message) ?? "MULTI/WATCH", endpoint));
            return false;
        }
    }

    /// <summary>The queued command the server denied, as <c>transaction:command</c>; unnamed when the server only aborted the EXEC; null when no queued task failed so. Every queued task is observed here.</summary>
    private static async Task<string?> QueuedDenialAsync(List<Task> queued)
    {
        string? found = null;
        foreach (var task in queued)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (Exception ex) when (Denies(ex) && DeniedCommand(ex.Message) is { } command && command is not ("multi" or "exec" or "watch"))
            {
                found = $"transaction:{command}";
            }
            catch (RedisServerException ex) when (ex.Message.StartsWith("EXECABORT", StringComparison.OrdinalIgnoreCase))
            {
                // The server aborted the EXEC after it refused a queued command, and does not say which.
                found ??= "transaction:a queued command";
            }
            catch (Exception)
            {
                // Observed so a denied queue does not surface later; the execute result decides.
            }
        }

        return found;
    }

    private static async Task<int?> ReplicasAsync(IServer server, List<string> denied)
    {
        try
        {
            return await server.RoleAsync().ConfigureAwait(false) is Role.Master master ? master.Replicas.Count : null;
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            ReportCapabilityDenial(ex, "ROLE", server.EndPoint, denied);
            return null;
        }
        catch (RedisTimeoutException)
        {
            return null;
        }
    }

    /// <summary><c>CLIENT ID</c> and plain <c>INFO</c> on the master's own server: what proves a WAIT ran on the connection that sent the write.</summary>
    private static async Task<(bool ClientIdDenied, bool InfoDenied, bool NeedsAdmin)> ProofAsync(IServer server, List<string> denied)
    {
        var (clientIdDenied, clientIdNeedsAdmin) = await ProofCommandAsync(server, "CLIENT ID", denied, "CLIENT", "ID").ConfigureAwait(false);
        var (infoDenied, infoNeedsAdmin) = await ProofCommandAsync(server, "INFO", denied, "INFO").ConfigureAwait(false);
        return (clientIdDenied, infoDenied, clientIdNeedsAdmin || infoNeedsAdmin);
    }

    private static async Task<(bool Denied, bool NeedsAdmin)> ProofCommandAsync(IServer server, string name, List<string> denied, string command, params object[] args)
    {
        try
        {
            await server.ExecuteAsync(command, args).ConfigureAwait(false);
            return (false, false);
        }
        catch (RedisCommandException ex) when (ex.Message.Contains("admin", StringComparison.OrdinalIgnoreCase))
        {
            return (false, true);
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            ReportCapabilityDenial(ex, name, server.EndPoint, denied);
            return (true, false);
        }
        catch (Exception ex) when (ex is RedisException or RedisTimeoutException)
        {
            // Inconclusive, like every other transient error of the probe: BUSY, LOADING, a timeout or a dropped connection.
            return (false, false);
        }
    }

    // The write and its WAIT stay off the connection the application uses. The key is deleted where it was written, as that database has its own prefix.
    private static async Task<ReplicaAnswer> UnlistedWaitAsync(IDatabase dedicated, EndPoint endpoint, RedisKey key, bool canDelete, List<string> denied, List<EndPoint> uncleaned, CancellationToken cancellationToken)
    {
        try
        {
            return await WaitAsync(dedicated, dedicated.Multiplexer.GetServer(endpoint), key, replicas: 0, atStart: true, denied, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await CleanAsync(dedicated, endpoint, [key], canDelete, uncleaned).ConfigureAwait(false);
        }
    }

    /// <summary>Up to five writes, each with a bounded WAIT; one short one when the count is 0.</summary>
    private static async Task<ReplicaAnswer> WaitAsync(IDatabase database, IServer server, RedisKey key, int? replicas, bool atStart, List<string> denied, CancellationToken cancellationToken)
    {
        // A primary that lists no replica most often has none, and one that hides its count cannot say: the start asks each once, briefly.
        var (attempts, milliseconds) = replicas == 0 ? (1, UnlistedWaitMilliseconds) : (WaitAttempts, WaitMilliseconds);
        for (var attempt = 0; attempt < attempts; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await database.StringSetAsync(key, attempt, TimeSpan.FromMinutes(1), flags: CommandFlags.DemandMaster).ConfigureAwait(false);
            }
            catch (Exception ex) when (CapabilityRefused(ex))
            {
                ReportCapabilityDenial(ex, "SET", server.EndPoint, denied);
                return ReplicaAnswer.NotAsked;
            }

            try
            {
                if ((long)await server.ExecuteAsync("WAIT", 1, milliseconds).ConfigureAwait(false) >= 1)
                {
                    return ReplicaAnswer.Confirmed;
                }
            }
            catch (RedisTimeoutException) when (atStart || attempt + 1 < attempts)
            {
                // Retry a timed-out WAIT on a fresh probe write; at the start of a host one that never answers is a result, not a failed start.
            }
            catch (Exception ex) when (CapabilityRefused(ex))
            {
                // An operator can allow WAIT while the host runs, so the side is tried again like an unanswered one.
                ReportCapabilityDenial(ex, "WAIT", server.EndPoint, denied);
                return ReplicaAnswer.Unanswered;
            }
        }

        return ReplicaAnswer.Unanswered;
    }

    private static string SlotProbeKey(string prefix, int slot, string nonce) => $"{prefix}probe:{{{SlotTags.For(slot)}}}:{nonce}";

    /// <summary>A two-key script across two slots, sent to one server: CROSSSLOT means the server enforces slots.</summary>
    private static async Task<bool> SlotEnforcedAsync(IServer server, (string First, string Second) keys, List<string> denied)
    {
        var (first, second) = keys;
        try
        {
            await server.ExecuteAsync("EVAL", TwoKeyScript, 2, first, second).ConfigureAwait(false);
            return false;
        }
        catch (RedisServerException ex) when (ex.Message.Contains("CROSSSLOT", StringComparison.OrdinalIgnoreCase) || ex.Message.StartsWith("MOVED", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }
        catch (Exception ex) when (Denies(ex))
        {
            denied.Add(Denial("EVAL", server.EndPoint));
            return true;
        }
    }

    /// <summary><c>SCAN 0 MATCH pattern COUNT n</c> answers on every scan unit, and its loop ends.</summary>
    private static async Task<ScanMode> ScanAsync(List<IServer> units, int database, string pattern, bool proxy, List<string> denied, int count, TimeSpan? budget, TimeProvider clock, CancellationToken cancellationToken)
    {
        if (units.Count == 0)
        {
            return ScanMode.None;
        }

        var current = units[0];
        try
        {
            var cursors = new List<string>();
            foreach (var unit in units)
            {
                current = unit;
                cancellationToken.ThrowIfCancellationRequested();
                cursors.Add(await ScanStepAsync(unit, database, "0", pattern, count).ConfigureAwait(false));
            }

            var started = clock.GetTimestamp();
            var incomplete = false;
            for (var i = 0; i < units.Count && !incomplete; i++)
            {
                current = units[i];
                incomplete = !await CompleteScanAsync(current, database, cursors[i], pattern, count, budget, clock, started, cancellationToken).ConfigureAwait(false);
            }

            if (incomplete)
            {
                return ScanMode.Incomplete;
            }

            return proxy ? ScanMode.ProxySingleUnit : ScanMode.PerShard;
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            ReportCapabilityDenial(ex, "SCAN", current.EndPoint, denied);
            return ScanMode.None;
        }
    }

    // The mover scans only strings and hashes.
    private static async Task<bool> TypedScanAsync(List<IServer> units, int database, string pattern, int count, List<string> denied, CancellationToken cancellationToken)
    {
        var supported = true;
        foreach (var unit in units)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await ScanStepAsync(unit, database, "0", pattern, count, "string").ConfigureAwait(false);
                await ScanStepAsync(unit, database, "0", pattern, count, "hash").ConfigureAwait(false);
            }
            catch (Exception ex) when (CapabilityRefused(ex) || ex is RedisServerException && ex.Message.Equals("ERR syntax error", StringComparison.OrdinalIgnoreCase))
            {
                ReportCapabilityDenial(ex, "SCAN TYPE", unit.EndPoint, denied);
                supported = false;
            }
        }

        return supported;
    }

    private static async Task<bool> CompleteScanAsync(IServer unit, int database, string cursor, string pattern, int count, TimeSpan? budget, TimeProvider clock, long started, CancellationToken cancellationToken)
    {
        while (cursor != "0")
        {
            if (budget is { } limit && clock.GetElapsedTime(started) >= limit)
            {
                return false;
            }

            cancellationToken.ThrowIfCancellationRequested();
            cursor = await ScanStepAsync(unit, database, cursor, pattern, count).ConfigureAwait(false);
        }

        return true;
    }

    private static async Task<string> ScanStepAsync(IServer unit, int database, string cursor, string pattern, int count, string? type = null)
    {
        var reply = await SideScan.ReadAsync(unit, database, cursor, pattern, count, type).ConfigureAwait(false);
        return ((string?)reply[0])!;
    }

    /// <summary>From <c>CONFIG GET</c> on the master where allowed, else from <c>INFO memory</c>; null when the server tells neither (a managed service blocks CONFIG).</summary>
    private static async Task<string?> EvictionPolicyAsync(IServer server)
    {
        try
        {
            var reply = ((RedisResult[]?)await server.ExecuteAsync("CONFIG", "GET", "maxmemory-policy").ConfigureAwait(false))!;
            if (reply.Length == 2)
            {
                return (string?)reply[1];
            }
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            // INFO can still report the policy when CONFIG is unavailable.
        }

        try
        {
            var info = (string?)await server.ExecuteAsync("INFO", "memory").ConfigureAwait(false);
            var line = info?.Split('\n').FirstOrDefault(l => l.StartsWith("maxmemory_policy:", StringComparison.Ordinal));
            return line?["maxmemory_policy:".Length..].Trim();
        }
        catch (Exception ex) when (CapabilityRefused(ex))
        {
            return null;
        }
    }
}
