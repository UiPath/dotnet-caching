using System.Globalization;
using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Checks every master before a forward transition.</summary>
internal sealed class PreflightChecker(IStateTopology topology, KeyMoveStateOptions options, TimeProvider? time = null)
{
    private const string ClockSkew = "clock_skew";

    public Task<PreflightResult> CheckAsync(bool replicasOnly, CancellationToken cancellationToken) =>
        CheckAsync(replicasOnly, readMemoryLimit: true, cancellationToken);

    /// <param name="replicasOnly">The step only uses the replication verdict.</param>
    /// <param name="readMemoryLimit">Whether to query Redis for the limit when the step uses the memory verdict.</param>
    /// <param name="cancellationToken">Cancels the primary checks.</param>
    public async Task<PreflightResult> CheckAsync(bool replicasOnly, bool readMemoryLimit, CancellationToken cancellationToken)
    {
        var failures = new List<PreflightFailure>();
        var memory = new List<PrimaryMemory>();
        var layout = await topology.ReadLayoutAsync(cancellationToken).ConfigureAwait(false);
        foreach (var master in layout.Masters)
        {
            var probe = await topology.ProbeAsync(master.Endpoint, cancellationToken).ConfigureAwait(false);
            CheckReplicas(failures, master, probe);
            CheckEviction(failures, master.Endpoint, probe, replicasOnly);
            var (info, limit) = await CheckProtocolAsync(failures, master.Endpoint, !replicasOnly && readMemoryLimit, cancellationToken).ConfigureAwait(false);
            if (!replicasOnly)
            {
                memory.Add(PrimaryMemory.FromInfo(master.Endpoint, info, limit));
            }

            await CheckClockAsync(failures, master.Endpoint, time ?? TimeProvider.System, cancellationToken).ConfigureAwait(false);
        }

        return new PreflightResult(failures, memory);
    }

    /// <summary>Reads one instance without probing WAIT, which is verified separately when a cache opts in to it.</summary>
    public async Task<InstanceMovePreflight> CheckInstanceAsync(RecordSide side, TimeProvider clock, CancellationToken cancellationToken)
    {
        var layout = await topology.ReadInstanceLayoutAsync(cancellationToken).ConfigureAwait(false);
        if (!layout.IsSettledAndComplete())
        {
            return new InstanceMovePreflight([new PreflightFailure("cluster_layout_incomplete", "the primary slot layout is incomplete or moving")], []);
        }

        var failures = new List<PreflightFailure>();
        var memory = new List<InstanceMemoryReading>();
        foreach (var master in layout.Masters)
        {
            var probe = await topology.ProbeAsync(master.Endpoint, cancellationToken).ConfigureAwait(false);
            CheckReplicas(failures, master, probe);
            CheckEviction(failures, master.Endpoint, probe, replicasOnly: false);
            var at = clock.GetUtcNow();
            await using var channel = await topology.OpenAsync(master.Endpoint, cancellationToken).ConfigureAwait(false);
            var server = channel.StateDatabase.Multiplexer.GetServer(master.Endpoint);
            var limit = await ReadMemoryLimitAsync(server, cancellationToken).ConfigureAwait(false);
            var info = await server.InfoRawAsync("memory", CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
            var appendOnly = await ReadAppendOnlyAsync(server, cancellationToken).ConfigureAwait(false);
            var reading = new InstanceMemoryReading(side, at, PrimaryMemory.FromInfo(master.Endpoint, info, limit), probe.ConnectedReplicas, appendOnly);
            if (side == RecordSide.Src)
            {
                var keyspace = await server.InfoRawAsync("keyspace", CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
                reading = reading with
                {
                    DatasetBytes = PrimaryMemory.DatasetBytesFromInfo(info),
                    DatasetKeys = InstanceKeyspace.Parse(keyspace).Values.Sum(),
                };
            }

            memory.Add(reading);
            await CheckClockAsync(failures, master.Endpoint, clock, cancellationToken).ConfigureAwait(false);
        }

        var after = await topology.ReadInstanceLayoutAsync(cancellationToken).ConfigureAwait(false);
        if (!after.IsSettledAndComplete() || !after.HasSamePrimaryIdentities(layout) || !after.SamePrimaries(layout) ||
            layout.Masters.Any(master => after.MasterAt(master.Endpoint).ConfiguredReplicas != master.ConfiguredReplicas))
        {
            failures.Add(new PreflightFailure("cluster_layout_changed", "the primary slot layout changed during preflight"));
        }

        return new InstanceMovePreflight(failures, memory);
    }

    internal static bool AppendOnlyHealthy(string? info) =>
        ConnectionProof.InfoField(info, "aof_enabled:") == "1" && ConnectionProof.InfoField(info, "aof_last_write_status:") == "ok";

    private static void CheckReplicas(List<PreflightFailure> failures, MasterLayout master, MasterProbe probe)
    {
        if (master.ConfiguredReplicas == MasterLayout.UnknownReplicas)
        {
            failures.Add(new PreflightFailure("replicas_unknown", $"{master.Endpoint}: the number of replicas is not configured"));
        }
        else if (probe.ConnectedReplicas < master.ConfiguredReplicas)
        {
            failures.Add(new PreflightFailure("replica_unhealthy", $"{master.Endpoint}: {probe.ConnectedReplicas} of {master.ConfiguredReplicas} replicas connected"));
        }
    }

    private static bool IsSafePolicy(string policy) =>
        policy.Equals("noeviction", StringComparison.OrdinalIgnoreCase) || policy.StartsWith("volatile-", StringComparison.OrdinalIgnoreCase);

    private static async Task<bool> ReadAppendOnlyAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            var info = await server.InfoRawAsync("persistence", CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
            return AppendOnlyHealthy(info);
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            return false;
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

    private void CheckEviction(List<PreflightFailure> failures, EndPoint master, MasterProbe probe, bool replicasOnly)
    {
        if (replicasOnly)
        {
            return;
        }

        if (probe.MaxmemoryPolicy is null)
        {
            if (!options.EvictionPolicyAttested)
            {
                failures.Add(new PreflightFailure("eviction_policy_unknown", $"{master}: the connection cannot read maxmemory-policy and nothing attests it"));
            }
        }
        else if (!IsSafePolicy(probe.MaxmemoryPolicy))
        {
            failures.Add(new PreflightFailure("eviction_policy", $"{master}: {probe.MaxmemoryPolicy} can evict control records"));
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
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            failures.Add(new PreflightFailure(ClockSkew, $"{master}: the server clock could not be read: {ex.Message}"));
        }
    }

    // Scripts or the 6.0.9 fallback, and a WAIT that answers on a dedicated connection together with the CLIENT ID and INFO that prove it ran on the connection that wrote.
    private async Task<(string? Info, long? Limit)> CheckProtocolAsync(List<PreflightFailure> failures, EndPoint master, bool readMemoryLimit, CancellationToken cancellationToken)
    {
        try
        {
            await using var channel = await topology.OpenAsync(master, cancellationToken).ConfigureAwait(false);
            if (await channel.State.ScriptSupportAsync().ConfigureAwait(false) == ScriptSupport.Unsupported)
            {
                failures.Add(new PreflightFailure("scripts_unsupported", $"{master}: scripts are refused and the server is older than {MoveScripts.FallbackMinimum}"));
            }

            var server = channel.StateDatabase.Multiplexer.GetServer(master);
            await server.ExecuteAsync("WAIT", 0, 1L).WaitAsync(cancellationToken).ConfigureAwait(false);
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
