using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

// A primary that fails its checks gets no write. A lost lease, a new generation or a moved slot map keeps no proof.
/// <summary>The lease holder's check that every primary of a side has a replica and a healthy append-only file and acknowledges a probe write.</summary>
internal sealed class InstanceDurabilityProbe(
    RecordSide side, string group, MoveKeyNames names, IStateTopology topology, IGenerationSource generations, Func<bool> holdsLease, InstanceDurabilityProbeOptions options, TimeProvider time)
    : IAsyncDisposable
{
    internal const string LeaseLost = "lease_lost";
    internal const string GenerationUnreadable = "generation_unreadable";
    internal const string GenerationChanged = "generation_changed";
    internal const string TopologyChanged = "topology_changed";
    internal const string NoPrimary = "no_primary";
    internal const string NoReplica = "no_replica";
    internal const string WaitUnconfirmed = "wait_unconfirmed";
    internal const string AppendOnlyOff = "aof_off";
    internal const string ProbeFailed = "probe_failed";
    internal const string ProbeKeyValue = "1";
    private const string InfoCommand = "INFO";
    private const string PersistenceSection = "persistence";

    private readonly Dictionary<EndPoint, IMasterChannel> _channels = [];
    private readonly SemaphoreSlim _probeGate = new(1, 1);
    private InstanceDurabilityReading? _last;

    /// <summary>The proof of the last probe that confirmed every primary, while this node holds the lease; the gate checks its age and generation.</summary>
    public Task<InstanceWaitProof?> ReadWaitProofAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(holdsLease() ? Volatile.Read(ref _last)?.Proof : null);
    }

    public async Task<InstanceDurabilityReading> ProbeAsync(CancellationToken cancellationToken)
    {
        await _probeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var reading = await ReadAsync(cancellationToken).ConfigureAwait(false);
            Volatile.Write(ref _last, reading);
            return reading;
        }
        finally
        {
            _probeGate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        Volatile.Write(ref _last, null);
        await _probeGate.WaitAsync().ConfigureAwait(false);
        try
        {
            foreach (var channel in _channels.Values)
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }

            _channels.Clear();
        }
        finally
        {
            _probeGate.Release();
        }
    }

    /// <summary>Whether a reading's reason says WAIT fails on the side, rather than that the probe learned nothing about it.</summary>
    internal static bool SaysWaitFails(string? reason) =>
        reason is not null && (reason.StartsWith(WaitUnconfirmed, StringComparison.Ordinal) || reason.StartsWith(NoReplica, StringComparison.Ordinal));

    /// <summary>Whether a reading's reason says the append-only file is off or unhealthy on the side.</summary>
    internal static bool SaysAppendOnlyFails(string? reason) => reason is not null && reason.StartsWith(AppendOnlyOff, StringComparison.Ordinal);

    // A reason that says WAIT fails names the reading before one about the append-only file, and both before one that says nothing.
    private static int ReasonRank(string reason) => reason switch
    {
        _ when SaysWaitFails(reason) => 0,
        _ when SaysAppendOnlyFails(reason) => 1,
        _ => 2,
    };

    private static bool SameOwners(ClusterLayout before, ClusterLayout after) =>
        before.Masters.Count == after.Masters.Count &&
        before.Masters.All(master => after.Masters.Any(other => EndPointMatch.Same(other.Endpoint, master.Endpoint) && other.Slots.SequenceEqual(master.Slots)));

    private async Task<InstanceDurabilityReading> ReadAsync(CancellationToken cancellationToken)
    {
        var at = time.GetUtcNow();
        if (!holdsLease())
        {
            return Failed(at, LeaseLost, wait: false, appendOnly: false);
        }

        if (await generations.ReadAsync(side, cancellationToken).ConfigureAwait(false) is not { } generation)
        {
            return Failed(at, GenerationUnreadable, wait: false, appendOnly: false);
        }

        var layout = await topology.ReadInstanceLayoutAsync(cancellationToken).ConfigureAwait(false);
        if (layout.Masters.Count == 0)
        {
            return Failed(at, NoPrimary, wait: false, appendOnly: false);
        }

        using var concurrency = new SemaphoreSlim(Math.Max(1, options.Concurrency));
        var results = await Task.WhenAll(layout.Masters.Select(master => ProbeLimitedAsync(master, generation, concurrency, cancellationToken))).ConfigureAwait(false);
        var wait = results.All(result => result.Wait);
        var appendOnly = results.All(result => result.AppendOnly);
        var reason = results.Select(result => result.Reason).OfType<string>().OrderBy(ReasonRank).FirstOrDefault();
        if (reason is not null)
        {
            return Failed(at, reason, wait, appendOnly);
        }

        return await StillCurrentAsync(layout, generation, cancellationToken).ConfigureAwait(false) is { } changed
            ? Failed(at, changed, wait: false, appendOnly)
            : new InstanceDurabilityReading(side, at, true, true, null, new InstanceWaitProof(side, generation, at, [.. layout.Masters.Select(master => master.Endpoint)]));
    }

    private async Task<string?> StillCurrentAsync(ClusterLayout before, ServerGeneration generation, CancellationToken cancellationToken)
    {
        if (!holdsLease())
        {
            return LeaseLost;
        }

        if (await generations.ReadAsync(side, cancellationToken).ConfigureAwait(false) != generation)
        {
            return GenerationChanged;
        }

        var after = await topology.ReadInstanceLayoutAsync(cancellationToken).ConfigureAwait(false);
        return SameOwners(before, after) ? null : TopologyChanged;
    }

    private async Task<PrimaryResult> ProbeLimitedAsync(MasterLayout master, ServerGeneration generation, SemaphoreSlim concurrency, CancellationToken cancellationToken)
    {
        await concurrency.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await ProbePrimaryAsync(master, generation, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            await DropChannelAsync(master.Endpoint).ConfigureAwait(false);
            return new PrimaryResult(false, false, $"{ProbeFailed}:{master.Endpoint}");
        }
        finally
        {
            concurrency.Release();
        }
    }

    private async Task<PrimaryResult> ProbePrimaryAsync(MasterLayout master, ServerGeneration generation, CancellationToken cancellationToken)
    {
        var endpoint = master.Endpoint;
        var replicas = (await topology.ProbeAsync(endpoint, cancellationToken).ConfigureAwait(false)).ConnectedReplicas;
        var channel = await ChannelAsync(endpoint, cancellationToken).ConfigureAwait(false);
        var server = channel.StateDatabase.Multiplexer.GetServer(endpoint);
        var persistence = (string?)await server.ExecuteAsync(InfoCommand, PersistenceSection).WaitAsync(cancellationToken).ConfigureAwait(false);
        var appendOnly = PreflightChecker.AppendOnlyHealthy(persistence);
        if (Ineligible(replicas, appendOnly) is { } reason)
        {
            return new PrimaryResult(false, appendOnly, $"{reason}:{endpoint}");
        }

        // A primary with no slot holds no data of the move: its checks are enough.
        if (names.Cluster && master.Slots.Count == 0)
        {
            return new PrimaryResult(true, true, null);
        }

        var key = names.DurabilityProbe(group, names.Cluster ? master.Slots[0].From : 0);
        if (await channel.StateOwnerAsync(key).ConfigureAwait(false) is not { } owner || !EndPointMatch.Same(owner, endpoint))
        {
            return new PrimaryResult(false, true, $"{TopologyChanged}:{endpoint}");
        }

        var life = options.KeyLife;
        var barrier = new ServerBarrier(channel.StateDatabase, key, time, replicaFree: false) { Retries = 0, Timeout = options.Wait };
        var outcome = await barrier.WriteAndWaitAsync(transaction => _ = transaction.StringSetAsync(key, ProbeKeyValue, life), wayBack: false).ConfigureAwait(false);
        var confirmed = outcome == BarrierOutcome.Confirmed && barrier.LastProof is { } proof && generations.MatchesProof(side, generation, proof);
        return confirmed ? new PrimaryResult(true, true, null) : new PrimaryResult(false, true, $"{WaitUnconfirmed}:{endpoint}");
    }

    private string? Ineligible(int replicas, bool appendOnly)
    {
        if (replicas < 1)
        {
            return NoReplica;
        }

        if (!appendOnly)
        {
            return AppendOnlyOff;
        }

        return holdsLease() ? null : LeaseLost;
    }

    private async Task<IMasterChannel> ChannelAsync(EndPoint endpoint, CancellationToken cancellationToken)
    {
        lock (_channels)
        {
            if (_channels.TryGetValue(endpoint, out var open))
            {
                return open;
            }
        }

        var channel = await topology.OpenAsync(endpoint, cancellationToken).ConfigureAwait(false);
        lock (_channels)
        {
            _channels[endpoint] = channel;
        }

        return channel;
    }

    private async Task DropChannelAsync(EndPoint endpoint)
    {
        IMasterChannel? channel;
        lock (_channels)
        {
            _channels.Remove(endpoint, out channel);
        }

        if (channel is not null)
        {
            await channel.DisposeAsync().ConfigureAwait(false);
        }
    }

    private InstanceDurabilityReading Failed(DateTimeOffset at, string reason, bool wait, bool appendOnly) => new(side, at, wait, appendOnly, reason, null);

    private readonly record struct PrimaryResult(bool Wait, bool AppendOnly, string? Reason);
}
