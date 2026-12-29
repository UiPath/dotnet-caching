using System.Globalization;
using System.Net;
using System.Runtime.ExceptionServices;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Checks every master before a forward transition.</summary>
internal sealed class PreflightChecker(IStateTopology topology, KeyMoveStateOptions options, TimeProvider? time = null, MoveMarks? marks = null)
{
    internal const string ReplicasMismatch = "replicas_mismatch";
    internal const string ServerIdentityUnreadable = "server_identity_admin_or_script_required";
    private const string ReplicaUnhealthy = "replica_unhealthy";
    private const string ClockSkew = "clock_skew";
    private const string EvictionPolicy = "eviction_policy";
    private const string EvictionPolicyMismatch = "eviction_policy_mismatch";
    private const string EvictionPolicyUnknown = "eviction_policy_unknown";
    private const string SourceLayoutInvalid = "source_layout_invalid";
    private const string SourceLayoutRequiresScripts = "source_layout_requires_scripts";

    /// <summary>The configured capacity per primary of the side of an instance move; null when only the server can give a limit.</summary>
    public long? CapacityBytes { get; init; }

    public Task<PreflightResult> CheckAsync(bool replicasOnly, CancellationToken cancellationToken) =>
        CheckAsync(replicasOnly, readMemoryLimit: true, cancellationToken);

    /// <summary>With <paramref name="destinationConfirms"/> the server is the destination of an instance move, its replicas are judged by <see cref="JudgeReplicasAsync"/>, and a refused WAIT is no failure.</summary>
    public async Task<PreflightResult> CheckAsync(bool replicasOnly, bool readMemoryLimit, CancellationToken cancellationToken, IReadOnlyList<string>? sourceLayoutScripts = null, bool drainCaches = false, Func<ValueTask<bool>>? destinationConfirms = null)
    {
        var failures = new List<PreflightFailure>();
        var memory = new List<PrimaryMemory>();
        var layout = await topology.ReadLayoutAsync(cancellationToken).ConfigureAwait(false);
        foreach (var master in layout.Masters)
        {
            var probe = await topology.ProbeAsync(master.Endpoint, cancellationToken).ConfigureAwait(false);
            if (destinationConfirms is not null)
            {
                await CheckDestinationReplicasAsync(failures, master, probe, destinationConfirms).ConfigureAwait(false);
            }
            else
            {
                if (probe.RoleRefusal is { } refusal)
                {
                    ExceptionDispatchInfo.Throw(refusal);
                }

                CheckReplicas(failures, master, probe);
            }

            if (!replicasOnly && !await topology.IdentityReadableAsync(master.Endpoint, cancellationToken).ConfigureAwait(false))
            {
                // The mover binds each scan cursor to the run id of its server, and never scans a server whose run id it cannot read.
                failures.Add(new PreflightFailure(ServerIdentityUnreadable, $"{master.Endpoint}: the run id cannot be read over the application connection, which needs allowAdmin=true or permission to run scripts"));
            }

            var (info, limit) = await CheckProtocolAsync(failures, master.Endpoint, !replicasOnly && readMemoryLimit, sourceLayoutScripts, drainCaches, mayRefuseWait: destinationConfirms is not null, cancellationToken).ConfigureAwait(false);
            CheckEviction(failures, master.Endpoint, probe.MaxmemoryPolicy ?? MultiplexerTopology.EvictionPolicyFromInfo(info), replicasOnly);
            if (!replicasOnly)
            {
                memory.Add(PrimaryMemory.FromInfo(master.Endpoint, info, limit));
            }

            await CheckClockAsync(failures, master.Endpoint, time ?? TimeProvider.System, cancellationToken).ConfigureAwait(false);
        }

        return new PreflightResult(failures, memory);
    }

    /// <summary>Reads one instance without probing WAIT, which is verified separately when a cache opts in to it.</summary>
    public async Task<InstanceMovePreflight> CheckInstanceAsync(
        RecordSide side, TimeProvider clock, CancellationToken cancellationToken, IConnectionMultiplexer? admin = null)
    {
        var failures = new List<PreflightFailure>();
        if (await TryReadLayoutAsync(failures, cancellationToken).ConfigureAwait(false) is not { } layout)
        {
            return new InstanceMovePreflight(failures, []);
        }

        if (!layout.IsSettledAndComplete())
        {
            return new InstanceMovePreflight([new PreflightFailure("cluster_layout_incomplete", "the primary slot layout is incomplete or moving")], []);
        }

        var memory = new List<InstanceMemoryReading>();
        var channels = new List<IMasterChannel>();
        var identities = new List<(EndPoint Master, IServer Server, ServerGeneration? Before)>();
        try
        {
            foreach (var master in layout.Masters)
            {
                try
                {
                    var probe = await topology.ProbeAsync(master.Endpoint, cancellationToken).ConfigureAwait(false);
                    var server = await ReadAdminServerAsync(master.Endpoint, admin, channels, cancellationToken).ConfigureAwait(false);
                    identities.Add((master.Endpoint, server, await ReadIdentityAsync(side, server, cancellationToken).ConfigureAwait(false)));
                    var (reading, infoPolicy) = await ReadPrimaryAsync(failures, side, server, probe, CapacityBytes, clock, cancellationToken).ConfigureAwait(false);
                    // The gate that has the mode of the side judges the replicas.
                    memory.Add(reading with { ExpectedReplicas = Known(master.ConfiguredReplicas), ExpectedFromSettings = options.ExpectedReplicasFromSettings });
                    CheckEviction(failures, master.Endpoint, probe.MaxmemoryPolicy ?? infoPolicy, replicasOnly: false);
                    await CheckClockAsync(failures, master.Endpoint, clock, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (IsUnreadable(ex))
                {
                    failures.Add(new PreflightFailure("evidence_unreadable", $"{master.Endpoint}: {ex.Message}"));
                }
            }

            if (await TryReadLayoutAsync(failures, cancellationToken).ConfigureAwait(false) is { } after && !IsSameLayout(layout, after))
            {
                failures.Add(new PreflightFailure("cluster_layout_changed", "the primary slot layout changed during preflight"));
            }

            foreach (var (master, server, before) in identities)
            {
                await CheckIdentityAsync(failures, side, master, server, before, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            foreach (var channel in channels)
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }
        }

        return new InstanceMovePreflight(failures, memory);
    }

    /// <summary>The replica verdict on a primary of an instance move; <paramref name="confirms"/> says whether WAIT counts a replica the server does not list, and is asked only then.</summary>
    internal static async ValueTask<PreflightFailure?> JudgeReplicasAsync(EndPoint master, int? listed, int? expected, bool fromSettings, Func<ValueTask<bool>> confirms)
    {
        if (expected is not { } wanted)
        {
            return null;
        }

        // A server that lists no replica, or refuses ROLE, may hide the ones it has.
        if (listed is null or 0 && wanted > 0)
        {
            return await confirms().ConfigureAwait(false)
                ? null
                : new PreflightFailure(ReplicaUnhealthy, $"{master}: no replica of {wanted} is listed, and none confirmed a write");
        }

        if (listed < wanted)
        {
            return new PreflightFailure(ReplicaUnhealthy, $"{master}: {listed} of {wanted} replicas connected");
        }

        return fromSettings && listed > wanted
            ? new PreflightFailure(ReplicasMismatch, $"{master}: {listed} replicas connected but {wanted} configured")
            : null;
    }

    /// <summary>The evidence of one instance with the replica verdict on each primary it read, for the gate that has the mode of the side.</summary>
    internal static async Task<InstanceMovePreflight> WithReplicaVerdictsAsync(InstanceMovePreflight evidence, Func<ValueTask<bool>> confirms)
    {
        var failures = evidence.Failures.ToList();
        foreach (var reading in evidence.Memory)
        {
            if (await JudgeReplicasAsync(reading.Memory.Endpoint, reading.ConnectedReplicas, reading.ExpectedReplicas, reading.ExpectedFromSettings, confirms).ConfigureAwait(false) is { } failure)
            {
                failures.Add(failure);
            }
        }

        return evidence with { Failures = failures };
    }

    /// <summary>An enabled append-only file counts once its first rewrite is done and its last write and rewrite succeeded.</summary>
    internal static bool AppendOnlyHealthy(string? info) =>
        ConnectionProof.InfoField(info, "aof_enabled:") == "1" &&
        ConnectionProof.InfoField(info, "aof_last_write_status:") == "ok" &&
        ConnectionProof.InfoField(info, "aof_last_bgrewrite_status:") == "ok" &&
        ConnectionProof.InfoField(info, "aof_rewrite_in_progress:") == "0" &&
        ConnectionProof.InfoField(info, "aof_rewrite_scheduled:") == "0";

    /// <summary>The used bytes and the limit of one primary, for the mover's headroom guard.</summary>
    internal static async Task<PrimaryMemory> ReadMemoryAsync(IServer server, CancellationToken cancellationToken)
    {
        var limit = await ReadMemoryLimitAsync(server, cancellationToken).ConfigureAwait(false);
        var info = await server.InfoRawAsync("memory", CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        return PrimaryMemory.FromInfo(server.EndPoint, info, limit);
    }

    private static bool IsUnreadable(Exception ex) => ex is RedisException or RedisCommandException or TimeoutException or FormatException;

    private static bool IsSameLayout(ClusterLayout before, ClusterLayout after) =>
        after.IsSettledAndComplete() && after.HasSamePrimaryIdentities(before) && after.SamePrimaries(before) &&
        before.Masters.All(master => after.MasterAt(master.Endpoint).ConfiguredReplicas == master.ConfiguredReplicas);

    // The reading, and the maxmemory-policy the admin INFO memory names: a connection without admin commands probes none.
    private static async Task<(InstanceMemoryReading Reading, string? Policy)> ReadPrimaryAsync(
        List<PreflightFailure> failures, RecordSide side, IServer server, MasterProbe probe, long? capacityBytes, TimeProvider clock, CancellationToken cancellationToken)
    {
        var limit = await ReadMemoryLimitAsync(server, cancellationToken).ConfigureAwait(false);
        var info = await server.InfoRawAsync("memory", CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        var at = clock.GetUtcNow();
        var memory = PrimaryMemory.FromInfo(server.EndPoint, info, limit);
        if (MemoryRefusal(side, memory, capacityBytes) is { } refusal)
        {
            failures.Add(new PreflightFailure("memory_unreadable", $"{server.EndPoint}: {refusal}"));
        }

        var (persistenceRead, appendOnly) = await ReadAppendOnlyAsync(server, cancellationToken).ConfigureAwait(false);
        if (!persistenceRead)
        {
            failures.Add(new PreflightFailure("persistence_unreadable", $"{server.EndPoint}: the persistence state could not be read"));
        }

        var reading = new InstanceMemoryReading(side, at, memory, probe.ConnectedReplicas, appendOnly);
        var policy = MultiplexerTopology.EvictionPolicyFromInfo(info);
        if (side != RecordSide.Src)
        {
            return (reading, policy);
        }

        var keyspace = await server.InfoRawAsync("keyspace", CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        // used_memory_dataset is not read, since not every server reports it: this size is never smaller.
        return (reading with
        {
            DatasetBytes = PrimaryMemory.DatasetBytesFromInfo(info),
            DatasetKeys = InstanceKeyspace.Parse(keyspace).Values.Sum(),
        }, policy);
    }

    private static int? Known(int configured) => configured == MasterLayout.UnknownReplicas ? null : configured;

    private static string? MemoryRefusal(RecordSide side, PrimaryMemory memory, long? capacityBytes)
    {
        if (memory.UsedBytes is null)
        {
            return "the used memory could not be read";
        }

        if (memory.MaxBytes is not null || capacityBytes is not null)
        {
            return null;
        }

        var setting = side == RecordSide.Src ? "InstanceMove:Source:MemoryCapacityBytes" : "InstanceMove:Destination:MemoryCapacityBytes or KeyMove:MemoryCapacityBytes";
        return $"no memory limit could be read from the server; set {setting} in the router's section";
    }

    private static bool IsSafePolicy(string policy) =>
        policy.Equals("noeviction", StringComparison.OrdinalIgnoreCase) || policy.StartsWith("volatile-", StringComparison.OrdinalIgnoreCase);

    // Read is false when the persistence section could not be read; AppendOnly is also null when the server does not say whether the file is on.
    private static async Task<(bool Read, bool? AppendOnly)> ReadAppendOnlyAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            var info = await server.InfoRawAsync("persistence", CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
            return (true, ConnectionProof.InfoField(info, "aof_enabled:") is null ? null : AppendOnlyHealthy(info));
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            return (false, null);
        }
    }

    private static async Task<long?> ReadMemoryLimitAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            var setting = await server.ConfigGetAsync("maxmemory").WaitAsync(cancellationToken).ConfigureAwait(false);
            return long.TryParse(setting.FirstOrDefault().Value, NumberStyles.None, CultureInfo.InvariantCulture, out var limit) ? limit : null;
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            return null;
        }
    }

    private static async Task CheckSourceLayoutScriptsAsync(List<PreflightFailure> failures, IServer server, IReadOnlyList<string> scripts, CancellationToken token)
    {
        foreach (var script in scripts)
        {
            try
            {
                var hash = await server.ScriptLoadAsync(script, CommandFlags.DemandMaster).WaitAsync(token).ConfigureAwait(false);
                var result = await server.ExecuteAsync("EVALSHA", Convert.ToHexStringLower(hash), 0).WaitAsync(token).ConfigureAwait(false);
                if ((long)result != 1)
                {
                    failures.Add(new PreflightFailure(SourceLayoutInvalid, $"{server.EndPoint}: the source layout must define write_move and matches_move."));
                }
            }
            catch (Exception ex) when (IsUnreadable(ex))
            {
                failures.Add(new PreflightFailure(SourceLayoutInvalid, $"{server.EndPoint}: {ex.Message}"));
            }
        }
    }

    private async Task<IServer> ReadAdminServerAsync(
        EndPoint master, IConnectionMultiplexer? admin, List<IMasterChannel> channels, CancellationToken cancellationToken)
    {
        if (admin is not null)
        {
            return admin.GetServer(master);
        }

        var channel = await topology.OpenAsync(master, cancellationToken).ConfigureAwait(false);
        channels.Add(channel);
        return channel.StateDatabase.Multiplexer.GetServer(master);
    }

    private async Task<ClusterLayout?> TryReadLayoutAsync(List<PreflightFailure> failures, CancellationToken cancellationToken)
    {
        try
        {
            return await topology.ReadInstanceLayoutAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsUnreadable(ex))
        {
            failures.Add(new PreflightFailure("cluster_layout_unreadable", ex.Message));
            return null;
        }
    }

    private async Task CheckDestinationReplicasAsync(List<PreflightFailure> failures, MasterLayout master, MasterProbe probe, Func<ValueTask<bool>> confirms)
    {
        var side = options.For(RecordSide.Dst);
        if (await JudgeReplicasAsync(master.Endpoint, probe.ConnectedReplicas, options.DestinationExpectedReplicasPerMaster ?? Known(master.ConfiguredReplicas), side.ExpectedReplicasFromSettings, confirms).ConfigureAwait(false) is { } failure)
        {
            failures.Add(failure);
        }
    }

    private void CheckReplicas(List<PreflightFailure> failures, MasterLayout master, MasterProbe probe)
    {
        if (master.ConfiguredReplicas == MasterLayout.UnknownReplicas)
        {
            failures.Add(new PreflightFailure("replicas_unknown", $"{master.Endpoint}: the number of replicas is not configured"));
        }
        else if (probe.ConnectedReplicas < master.ConfiguredReplicas)
        {
            failures.Add(new PreflightFailure(ReplicaUnhealthy, $"{master.Endpoint}: {probe.ConnectedReplicas} of {master.ConfiguredReplicas} replicas connected"));
        }
        else if (options.ExpectedReplicasFromSettings && probe.ConnectedReplicas > master.ConfiguredReplicas)
        {
            // A set count below the real one would let a barrier wait for fewer replicas than the primary has, or for none.
            failures.Add(new PreflightFailure(ReplicasMismatch, $"{master.Endpoint}: {probe.ConnectedReplicas} replicas connected but {master.ConfiguredReplicas} configured"));
        }
    }

    // The policy the server reports, by the probe or by the admin INFO, counts; the attested one stands in only when the server tells none, and is never trusted over a read.
    private void CheckEviction(List<PreflightFailure> failures, EndPoint master, string? read, bool replicasOnly)
    {
        if (replicasOnly)
        {
            return;
        }

        var attested = options.EvictionPolicy;
        if (read is not null && attested is not null && !read.Equals(attested, StringComparison.OrdinalIgnoreCase))
        {
            failures.Add(new PreflightFailure(EvictionPolicyMismatch, $"{master}: the server reports {read} but configuration attests {attested}"));
        }

        var policy = read ?? attested;
        if (policy is null)
        {
            failures.Add(new PreflightFailure(EvictionPolicyUnknown, $"{master}: neither CONFIG GET nor INFO reads maxmemory-policy and nothing attests it"));
        }
        else if (!IsSafePolicy(policy))
        {
            failures.Add(new PreflightFailure(EvictionPolicy, read is null ? $"{master}: the attested {policy} can evict control records" : $"{master}: {policy} can evict control records"));
        }
    }

    private async Task CheckClockAsync(List<PreflightFailure> failures, EndPoint master, TimeProvider clock, CancellationToken cancellationToken)
    {
        if (!options.ClockSkewChecked)
        {
            return;
        }

        // A read that is still out is joined, so this wait has its own bound.
        using var timeout = new CancellationTokenSource(options.ClockSkewReadTimeout, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
        try
        {
            if (await topology.ClockAsync(master, linked.Token).ConfigureAwait(false) is not { } reading)
            {
                failures.Add(new PreflightFailure(ClockSkew, $"{master}: the server clock gave no usable reading"));
            }
            else if (reading.Exceeds(options.ClockSkewBound))
            {
                failures.Add(new PreflightFailure(ClockSkew, $"{master}: the server clock is {reading.Offset.TotalSeconds:0.###}s from this node's, within {reading.Uncertainty.TotalSeconds:0.###}s, past the {options.ClockSkewBound.TotalSeconds:0.###}s bound"));
            }
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            failures.Add(new PreflightFailure(ClockSkew, $"{master}: the server clock was not read within {options.ClockSkewReadTimeout.TotalSeconds:0.###}s"));
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            failures.Add(new PreflightFailure(ClockSkew, $"{master}: the server clock could not be read: {ex.Message}"));
        }
    }

    private async Task<ServerGeneration?> ReadIdentityAsync(RecordSide side, IServer server, CancellationToken cancellationToken)
    {
        try
        {
            return marks is null
                ? RedisGenerationInfo.ParsePrimary(await RedisGenerationInfo.ReadAsync(server, cancellationToken).ConfigureAwait(false))
                : await marks.ReadPrimaryAsync(side, server, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsUnreadable(ex))
        {
            return null;
        }
    }

    private async Task CheckIdentityAsync(List<PreflightFailure> failures, RecordSide side, EndPoint master, IServer server, ServerGeneration? before, CancellationToken cancellationToken)
    {
        var after = await ReadIdentityAsync(side, server, cancellationToken).ConfigureAwait(false);
        if (before is null || after is null)
        {
            failures.Add(new PreflightFailure("primary_identity_unreadable", $"{master}: the process and replication identity could not be read"));
        }
        else if (before != after)
        {
            failures.Add(new PreflightFailure("primary_identity_changed", $"{master}: the process or replication identity changed during preflight"));
        }
    }

    // Scripts or the 6.0.9 fallback, and a WAIT that answers on a dedicated connection together with the CLIENT ID and INFO that prove it ran on the connection that wrote. The destination of an instance move may refuse the WAIT.
    private async Task<(string? Info, long? Limit)> CheckProtocolAsync(List<PreflightFailure> failures, EndPoint master, bool readMemoryLimit, IReadOnlyList<string>? sourceLayoutScripts, bool drainCaches, bool mayRefuseWait, CancellationToken cancellationToken)
    {
        try
        {
            await using var channel = await topology.OpenAsync(master, cancellationToken).ConfigureAwait(false);
            var scripts = await channel.State.ScriptSupportAsync().ConfigureAwait(false);
            if (scripts != ScriptSupport.Scripts && sourceLayoutScripts is { Count: > 0 })
            {
                failures.Add(new PreflightFailure(SourceLayoutRequiresScripts, $"{master}: a registered source layout requires Redis scripting."));
            }
            else if (scripts != ScriptSupport.Scripts && drainCaches)
            {
                failures.Add(new PreflightFailure(DrainScriptsRequiredException.Reason, $"{master}: a set cache of the group switches sides only through Redis scripting."));
            }
            else if (scripts == ScriptSupport.Unsupported)
            {
                failures.Add(new PreflightFailure("scripts_unsupported", $"{master}: scripts are refused and the server is older than {MoveScripts.FallbackMinimum}"));
            }

            var server = channel.StateDatabase.Multiplexer.GetServer(master);
            if (scripts == ScriptSupport.Scripts && sourceLayoutScripts is not null)
            {
                await CheckSourceLayoutScriptsAsync(failures, server, sourceLayoutScripts, cancellationToken).ConfigureAwait(false);
            }

            try
            {
                await server.ExecuteAsync("WAIT", 0, 1L).WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (mayRefuseWait && ServerBarrier.Denies(ex))
            {
                // The durability probe judges the side unconfirmed, and refuses a cache that needs a confirmed write.
            }

            await server.ExecuteAsync("CLIENT", "ID").WaitAsync(cancellationToken).ConfigureAwait(false);
            var limit = readMemoryLimit ? await ReadMemoryLimitAsync(server, cancellationToken).ConfigureAwait(false) : null;
            var info = (string?)await server.ExecuteAsync("INFO").WaitAsync(cancellationToken).ConfigureAwait(false);
            return (info, limit);
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            failures.Add(new PreflightFailure("wait_unavailable", $"{master}: {ex.Message}"));
            return (null, null);
        }
    }
}
