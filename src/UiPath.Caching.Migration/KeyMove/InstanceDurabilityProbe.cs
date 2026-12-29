using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

// A primary with its append-only file off still gets the write, so its WAIT is reported. A lost lease, a new generation or a moved slot map keeps no proof.
/// <summary>The lease holder's check that every primary of a side has a healthy append-only file and acknowledges a probe write.</summary>
internal sealed class InstanceDurabilityProbe(
    RecordSide side, string group, MoveKeyNames names, IStateTopology topology, IGenerationSource generations, Func<bool> holdsLease, InstanceDurabilityProbeOptions options, TimeProvider time, RedisKey? mark = null)
    : IAsyncDisposable
{
    internal const string LeaseLost = "lease_lost";
    internal const string GenerationUnreadable = "generation_unreadable";
    internal const string GenerationChanged = "generation_changed";
    internal const string TopologyChanged = "topology_changed";
    internal const string NoPrimary = "no_primary";
    internal const string WaitUnconfirmed = "wait_unconfirmed";
    internal const string AppendOnlyOff = "aof_off";
    internal const string ProbeFailed = "probe_failed";
    internal const string Closed = "probe_closed";
    internal const string ProbeKeyValue = "1";
    private const string InfoCommand = "INFO";
    private const string PersistenceSection = "persistence";
    private const int ProbeSlotTries = 64;

    private readonly Dictionary<EndPoint, IMasterChannel> _channels = [];
    private readonly SemaphoreSlim _probeGate = new(1, 1);
    private InstanceDurabilityReading? _last;
    private bool _closed;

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
            return _closed ? Failed(time.GetUtcNow(), Closed, wait: false, appendOnly: false) : await ReadAndKeepAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _probeGate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _probeGate.WaitAsync().ConfigureAwait(false);
        try
        {
            _closed = true;
            Volatile.Write(ref _last, null);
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
    internal static bool SaysWaitFails(string? reason) => reason is not null && reason.StartsWith(WaitUnconfirmed, StringComparison.Ordinal);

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

    private static bool Owns(MasterLayout master, int slot) => master.Slots.Any(range => range.From <= slot && slot <= range.To);

    // A probe key that, under the connector's prefix, falls in a slot of the primary; null when none of the slots tried does.
    private RedisKey? ProbeKey(IMasterChannel channel, MasterLayout master)
    {
        if (!names.Cluster || names.PrefixSlot is not null)
        {
            return names.DurabilityProbe(group, names.PrefixSlot ?? 0);
        }

        foreach (var slot in master.Slots.SelectMany(range => Enumerable.Range(range.From, range.To - range.From + 1)).Take(ProbeSlotTries))
        {
            var key = names.DurabilityProbe(group, slot);
            if (Owns(master, channel.StateSlotOf(key)))
            {
                return key;
            }
        }

        return null;
    }

    // A probe that throws keeps no earlier proof: it may have seen a WAIT fail.
    private async Task<InstanceDurabilityReading> ReadAndKeepAsync(CancellationToken cancellationToken)
    {
        InstanceDurabilityReading? reading = null;
        try
        {
            return reading = await ReadAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            Volatile.Write(ref _last, reading);
        }
    }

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

        return (await ReadPrimariesAsync(at, generation, cancellationToken).ConfigureAwait(false)) with { Generation = generation };
    }

    private async Task<InstanceDurabilityReading> ReadPrimariesAsync(DateTimeOffset at, ServerGeneration generation, CancellationToken cancellationToken)
    {
        var layout = await topology.ReadInstanceLayoutAsync(cancellationToken).ConfigureAwait(false);
        if (layout.Masters.Count == 0)
        {
            return Failed(at, NoPrimary, wait: false, appendOnly: false);
        }

        // Every primary would pass on its other checks alone.
        if (names.PrefixSlot is { } fixedSlot && !layout.Masters.Any(master => Owns(master, fixedSlot)))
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
            var waitFails = SaysWaitFails(reason);
            var moved = wait || waitFails ? await StillCurrentAsync(layout, generation, cancellationToken).ConfigureAwait(false) : null;

            // A primary that lost its slots during the probe says nothing about the side, so its WAIT is not reported as failing.
            return waitFails && moved is not null
                ? Failed(at, moved, wait: false, appendOnly)
                : Failed(at, reason, wait && moved is null, appendOnly);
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
        var channel = await ChannelAsync(endpoint, cancellationToken).ConfigureAwait(false);
        var server = channel.StateDatabase.Multiplexer.GetServer(endpoint);
        var persistence = (string?)await server.ExecuteAsync(InfoCommand, PersistenceSection).WaitAsync(cancellationToken).ConfigureAwait(false);
        var appendOnly = PreflightChecker.AppendOnlyHealthy(persistence);
        if (!holdsLease())
        {
            return new PrimaryResult(false, appendOnly, $"{LeaseLost}:{endpoint}");
        }

        var appendOnlyReason = appendOnly ? null : $"{AppendOnlyOff}:{endpoint}";

        // A primary with no slot holds no data of the move: its checks are enough.
        if (names.Cluster && master.Slots.Count == 0)
        {
            return new PrimaryResult(true, appendOnly, appendOnlyReason);
        }

        // A tagged connector prefix puts every key of the application in one slot, so only the primary that owns it can be probed.
        if (names.PrefixSlot is { } fixedSlot && !Owns(master, fixedSlot))
        {
            return new PrimaryResult(true, appendOnly, appendOnlyReason);
        }

        if (ProbeKey(channel, master) is not { } key)
        {
            return new PrimaryResult(false, appendOnly, appendOnlyReason ?? $"{ProbeFailed}:{endpoint}");
        }

        if (await channel.StateOwnerAsync(key).ConfigureAwait(false) is not { } owner || !EndPointMatch.Same(owner, endpoint))
        {
            return new PrimaryResult(false, appendOnly, $"{TopologyChanged}:{endpoint}");
        }

        var life = options.KeyLife;
        var barrier = new ServerBarrier(channel.StateDatabase, key, time, static () => Task.FromResult(ReplicaRule.Acknowledged), mark) { Retries = options.Attempts - 1, Timeout = options.Wait };
        var outcome = await barrier.WriteAndWaitAsync(transaction => _ = transaction.StringSetAsync(key, ProbeKeyValue, life), wayBack: false).ConfigureAwait(false);
        var confirmed = outcome == BarrierOutcome.Confirmed && barrier.LastProof is { } proof && generations.MatchesProof(side, generation, proof);
        if (confirmed)
        {
            return new PrimaryResult(true, appendOnly, appendOnlyReason);
        }

        if (!barrier.LastWaitFailed)
        {
            return new PrimaryResult(false, appendOnly, appendOnlyReason ?? $"{ProbeFailed}:{endpoint}");
        }

        if (barrier.FailedWaitProof is { } unanswered && generations.MatchesProof(side, generation, unanswered))
        {
            return new PrimaryResult(false, appendOnly, $"{WaitUnconfirmed}:{endpoint}");
        }

        // The probe's own connection still reaches a server the generation no longer names: its answer says nothing about the current one.
        await DropChannelAsync(endpoint).ConfigureAwait(false);
        return new PrimaryResult(false, appendOnly, $"{GenerationChanged}:{endpoint}");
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
