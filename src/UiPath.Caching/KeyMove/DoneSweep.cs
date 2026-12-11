using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Collects the two sweep passes of the done stage and confirms their deletes before publishing the state marker.</summary>
internal sealed class DoneSweep(IScanUnits units, IStateTopology topology, IDatabase database, MoveKeyNames names, IGroupKeySpace space, KeyMoveStateOptions options, TimeProvider time)
{
    public const string Replica = "sweep";
    public const string Confirm = "sweep-confirm";

    private readonly ConcurrentDictionary<string, (string Plan, long Since)> _observed = new(StringComparer.Ordinal);

    public static bool Applies(StateRecord? state) =>
        state is { State: KeyMoveStates.Done, Durable: true, HoldOp.Length: 0, HasContractHold: false, ContractJournalUnavailable: false }
        && state.Field(StateFields.ColdStart).Length == 0;

    public async Task<Work?> WorkAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (!Applies(state) || state.Swept == state.Id || await ReadViewAsync(cancellationToken).ConfigureAwait(false) is not { } view)
        {
            _observed.TryRemove(group, out _);
            return null;
        }

        var (phase, plan) = await PhaseAsync(group, state, view, cancellationToken).ConfigureAwait(false);
        if (phase is null)
        {
            return null;
        }

        var (missing, _) = await ReadPassesAsync(group, state, view, phase, plan, cancellationToken).ConfigureAwait(false);
        return new Work(phase, plan, missing);
    }

    public async Task<bool> CompleteAsync(string group, StateRecord state, LeaseFence fence, CancellationToken cancellationToken)
    {
        if (!Applies(state))
        {
            return false;
        }

        var key = names.State(group);
        var layout = state.Swept == state.Id
            ? await topology.ReadLayoutAsync(cancellationToken).ConfigureAwait(false)
            : await ConfirmDeletesAsync(group, state, cancellationToken).ConfigureAwait(false);
        var slot = HashSlot.Of(key.ToString());
        if (layout is null || layout.Unsettled.Contains(slot))
        {
            return false;
        }

        var master = layout.MasterAt(layout.OwnerOf(slot));
        void Write(ITransaction transaction)
        {
            transaction.AddCondition(Condition.HashEqual(key, StateFields.Id, state.Id));
            transaction.AddCondition(Condition.HashEqual(key, StateFields.State, KeyMoveStates.Done));
            transaction.AddCondition(Condition.HashEqual(key, StateFields.Durable, "1"));
            transaction.AddCondition(Condition.StringEqual(fence.Key, fence.Token));
            transaction.AddCondition(state.FieldNames?.Contains(StateFields.HoldOp) == true
                ? Condition.HashEqual(key, StateFields.HoldOp, string.Empty)
                : Condition.HashNotExists(key, StateFields.HoldOp));
            transaction.AddCondition(Condition.HashNotExists(key, StateFields.ColdStart));
            if (state.Swept == state.Id)
            {
                transaction.AddCondition(Condition.HashEqual(key, StateFields.Swept, state.Id));
            }

            _ = transaction.HashSetAsync(key, StateFields.Swept, state.Id, When.Always, CommandFlags.DemandMaster);
        }

        return await ConfirmWriteAsync(master, key, control: false, Write, generation: null, cancellationToken).ConfigureAwait(false);
    }

    internal static async Task<ServerGeneration?> GenerationAsync(IServer server, CancellationToken cancellationToken)
    {
        var info = (string?)await server.ExecuteAsync("INFO").WaitAsync(cancellationToken).ConfigureAwait(false);
        return ConnectionProof.InfoField(info, "role:") == "master"
            && ConnectionProof.InfoField(info, "run_id:") is { Length: > 0 } runId
            && ConnectionProof.InfoField(info, "master_replid:") is { Length: > 0 } replicationId
            ? new ServerGeneration(runId, replicationId)
            : null;
    }

    private static string Hash(string value) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private async Task<ClusterLayout?> ConfirmDeletesAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (await ReadViewAsync(cancellationToken).ConfigureAwait(false) is not { } view)
        {
            _observed.TryRemove(group, out _);
            return null;
        }

        var (phase, plan) = await PhaseAsync(group, state, view, cancellationToken).ConfigureAwait(false);
        if (phase != Confirm || (await ReadPassesAsync(group, state, view, phase, plan, cancellationToken).ConfigureAwait(false)).Missing.Count != 0)
        {
            return null;
        }

        var controls = names.SlotSet().GroupBy(view.Layout.OwnerOf);
        foreach (var slots in controls)
        {
            var master = view.Layout.MasterAt(slots.Key);
            var generation = view.Units.Single(u => EndPointMatch.Same(u.Scan.Primary.EndPoint, master.Endpoint)).Generation;
            var key = names.Control(group, slots.First());

            // Rewrite the same control identity on the verified scan generation. Its replication offset follows all
            // SRCDELs on this master, so WAIT on the dedicated writer covers the deletes too.
            void Write(ITransaction transaction)
            {
                transaction.AddCondition(Condition.HashEqual(key, StateFields.Id, state.Id));
                _ = transaction.HashSetAsync(key, StateFields.Id, state.Id, When.Always, CommandFlags.DemandMaster);
            }

            if (!await ConfirmWriteAsync(master, key, control: true, Write, generation, cancellationToken).ConfigureAwait(false))
            {
                return null;
            }
        }

        return await ReadViewAsync(cancellationToken).ConfigureAwait(false) is { } current && current.Signature == view.Signature
            ? current.Layout
            : null;
    }

    private async Task<bool> ConfirmWriteAsync(MasterLayout master, RedisKey key, bool control, Action<ITransaction> write, ServerGeneration? generation, CancellationToken cancellationToken)
    {
        for (var attempt = 0; attempt < options.BarrierRetries; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await using var channel = await topology.OpenAsync(master.Endpoint, cancellationToken).ConfigureAwait(false);
                var connection = control ? channel.ControlDatabase : channel.StateDatabase;
                var barrier = new ServerBarrier(connection, key, time, replicaFree: master.ConfiguredReplicas == 0)
                {
                    Retries = 0,
                    Timeout = options.BarrierWait,
                };
                var outcome = await barrier.WriteAndWaitAsync(write, wayBack: false).ConfigureAwait(false);
                if (outcome is BarrierOutcome.Confirmed or BarrierOutcome.NoReplica
                    && barrier.LastProof is { } proof)
                {
                    return generation is null || generation.Value.Includes(proof.RunId, proof.ReplicationId);
                }

                if (barrier.LastError is not null)
                {
                    return false;
                }
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                // Retry using a fresh dedicated connection.
            }
        }

        return false;
    }

    private async Task<(string? Phase, string Plan)> PhaseAsync(string group, StateRecord state, View view, CancellationToken cancellationToken)
    {
        var scan = MoveScan.HashOf(MoveScan.SweepFor(space, group));
        var initial = Hash($"{Replica}|{view.Signature}|{scan}");
        var (missing, evidence) = await ReadPassesAsync(group, state, view, Replica, initial, cancellationToken).ConfigureAwait(false);
        if (missing.Count > 0)
        {
            _observed.TryRemove(group, out _);
            return (Replica, initial);
        }

        var now = time.GetTimestamp();
        var (_, since) = _observed.AddOrUpdate(group, (evidence, now), (_, seen) => seen.Plan == evidence ? seen : (evidence, now));
        return time.GetElapsedTime(since, now) >= options.ReplicaLagMax ? (Confirm, Hash($"{Confirm}|{initial}|{evidence}")) : (null, string.Empty);
    }

    private async Task<(IReadOnlyList<ScanUnit> Missing, string Evidence)> ReadPassesAsync(string group, StateRecord state, View view, string phase, string plan, CancellationToken cancellationToken)
    {
        var missing = new List<ScanUnit>();
        var evidence = new StringBuilder(state.Identity);
        foreach (var scan in view.Units.Select(static unit => unit.Scan))
        {
            var record = (string?)await database.StringGetAsync(names.UnitPass(group, scan.Id, phase, state.Ep), CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
            if (PassRecord.IsCleanFor(record, state.Id, state.Ep, plan))
            {
                evidence.Append('|').Append(scan.Id).Append('=').Append(record);
            }
            else
            {
                missing.Add(scan);
            }
        }

        return (missing, Hash(evidence.ToString()));
    }

    private async Task<View?> ReadViewAsync(CancellationToken cancellationToken)
    {
        var layout = await topology.ReadLayoutAsync(cancellationToken).ConfigureAwait(false);
        var covered = layout.Masters.SelectMany(m => m.Slots).Sum(r => r.To - r.From + 1);
        if (layout.Unsettled.Count != 0 || covered != HashSlot.Count)
        {
            return null;
        }

        var current = await units.ListAsync(cancellationToken).ConfigureAwait(false);
        if (current.Count != layout.Masters.Count)
        {
            return null;
        }

        var bound = new List<Unit>(current.Count);
        var text = new StringBuilder();
        foreach (var unit in current.OrderBy(u => u.Id, StringComparer.Ordinal))
        {
            var master = layout.Masters.FirstOrDefault(m => EndPointMatch.Same(m.Endpoint, unit.Primary.EndPoint));
            if (master is null || await GenerationAsync(unit.Primary, cancellationToken).ConfigureAwait(false) is not { } generation)
            {
                return null;
            }

            bound.Add(new Unit(unit, generation));
            text.Append('|').Append(unit.Id).Append('@').Append(unit.Primary.EndPoint).Append('@').Append(generation.RunId).Append('@').Append(generation.ReplicationId);
            foreach (var slot in master.Slots.OrderBy(s => s.From))
            {
                text.Append(CultureInfo.InvariantCulture, $":{slot.From}-{slot.To}");
            }
        }

        return new View(layout, bound, Hash(text.ToString()));
    }

    internal sealed record Work(string Phase, string Plan, IReadOnlyList<ScanUnit> Units);

    private sealed record Unit(ScanUnit Scan, ServerGeneration Generation);

    private sealed record View(ClusterLayout Layout, IReadOnlyList<Unit> Units, string Signature);
}
