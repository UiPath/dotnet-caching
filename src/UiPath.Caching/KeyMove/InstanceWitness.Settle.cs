using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceWitness
{
    internal const int DefaultDedupeLimit = 100_000;

    private const int WitnessBatchSize = 32;

    internal static async Task<bool> EveryShardAsync(IReadOnlyCollection<int> slots, Func<int, Task<bool>> operation, CancellationToken cancellationToken)
    {
        foreach (var batch in slots.Chunk(WitnessBatchSize))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var results = await Task.WhenAll(batch.Select(operation)).ConfigureAwait(false);
            if (Array.IndexOf(results, false) >= 0)
            {
                return false;
            }
        }

        return slots.Count > 0;
    }

    /// <summary>Settles every checkpoint on a single control slot source, then both directions for every witnessed key, under the leader's current identity.</summary>
    /// <remarks>Call it only once the writes of the group are closed; see <see cref="SettleKeyAsync"/>.</remarks>
    internal Task<bool> SettleAsync(string group, string id, Func<bool> holdsLease, CancellationToken cancellationToken) =>
        PassAsync(group, id, holdsLease, retire: false, cancellationToken);

    /// <summary>Settles every witnessed key and records it on both instances, then deletes its evidence, fences, index entries and checkpoint sets; a rerun resumes with what is left. Call it once effects are fenced and no two-copy stage still writes checkpoints.</summary>
    internal Task<bool> CompleteAsync(string group, string id, Func<bool> holdsLease, CancellationToken cancellationToken) =>
        PassAsync(group, id, holdsLease, retire: true, cancellationToken);

    private static Task<bool> SettleCheckpointDirectionAsync(MoveScripts scripts, CheckpointKeys keys, string id, RedisValue[] tokens, Func<bool> holdsLease)
    {
        if (!holdsLease())
        {
            return Task.FromResult(false);
        }

        return tokens.Length == 0 ? Task.FromResult(true) : scripts.WriteWitnessAsync(keys.Control, keys.PeerWitnesses, id, tokens);
    }

    private static async Task<bool> VisitWitnessIndexAsync(
        MoveScripts scripts, RedisKey index, Func<string, Task<bool>> visit, VisitedKeys visited, CancellationToken cancellationToken)
    {
        var batch = new List<string>(WitnessBatchSize);
        await foreach (var member in scripts.ScanWitnessKeysAsync(index, cancellationToken).ConfigureAwait(false))
        {
            var logical = member.ToString();
            if (!visited.TryVisit(logical))
            {
                continue;
            }

            batch.Add(logical);
            if (batch.Count == WitnessBatchSize)
            {
                if (!await VisitBatchAsync(batch, visit).ConfigureAwait(false))
                {
                    return false;
                }

                batch.Clear();
            }
        }

        return await VisitBatchAsync(batch, visit).ConfigureAwait(false);
    }

    private static async Task<bool> VisitBatchAsync(List<string> batch, Func<string, Task<bool>> visit) =>
        Array.IndexOf(await Task.WhenAll(batch.Select(visit)).ConfigureAwait(false), false) < 0;

    private async Task<bool> PassAsync(string group, string id, Func<bool> holdsLease, bool retire, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(id);
        try
        {
            // A failover during the pass can restore evidence that an earlier visit already accepted, so the pass must end on the generations it began with.
            return holdsLease() &&
                await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is { } before &&
                await (retire ? RetirePassAsync(group, id, holdsLease, before, cancellationToken) : SettleAllAsync(group, id, holdsLease, cancellationToken)).ConfigureAwait(false) &&
                await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is { } after && after == before &&
                holdsLease();
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            return false;
        }
    }

    private async Task<bool> SettleAllAsync(string group, string id, Func<bool> holdsLease, CancellationToken cancellationToken) =>
        await SettleCheckpointsAsync(group, id, holdsLease, cancellationToken).ConfigureAwait(false) &&
        await VisitWitnessKeysAsync(group, logical => SettleKeyAsync(group, logical, id, holdsLease, cancellationToken), cancellationToken).ConfigureAwait(false);

    // A settle recorded on either instance stands for the whole pass, so a rerun after a cut between two deletes deletes the rest without settling the half it left.
    private async Task<bool> RetirePassAsync(string group, string id, Func<bool> holdsLease, GenerationPair before, CancellationToken cancellationToken) =>
        (await SettledAsync(group, id).ConfigureAwait(false) ||
            (await SettleAllAsync(group, id, holdsLease, cancellationToken).ConfigureAwait(false) &&
                await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) == before &&
                await MarkSettledAsync(group, id, holdsLease).ConfigureAwait(false))) &&
        await VisitWitnessKeysAsync(group, logical => RetireKeyAsync(group, logical, id, holdsLease, cancellationToken), cancellationToken).ConfigureAwait(false) &&
        await RetireCheckpointsAsync(group, id, holdsLease, cancellationToken).ConfigureAwait(false);

    private async Task<bool> SettledAsync(string group, string id) =>
        await scripts(RecordSide.Dst).SettledAsync(SettledRecord(group, RecordSide.Dst), id).ConfigureAwait(false) ||
        await scripts(RecordSide.Src).SettledAsync(SettledRecord(group, RecordSide.Src), id).ConfigureAwait(false);

    private async Task<bool> MarkSettledAsync(string group, string id, Func<bool> holdsLease) =>
        holdsLease() && await scripts(RecordSide.Dst).MarkSettledAsync(SettledRecord(group, RecordSide.Dst), id).ConfigureAwait(false) &&
        holdsLease() && await scripts(RecordSide.Src).MarkSettledAsync(SettledRecord(group, RecordSide.Src), id).ConfigureAwait(false);

    // Slot 0 is in every slot set, and a tagged prefix maps it to the prefix's own control.
    private RedisKey SettledRecord(string group, RecordSide side) => placement.Names(side).Control(group, 0);

    private async Task<bool> RetireKeyAsync(string group, string logical, string id, Func<bool> holdsLease, CancellationToken cancellationToken)
    {
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var names = placement.Names(side);
            var records = names.WitnessRecords(side, group, logical);
            RedisKey[] remove =
            [
                records.Effect.Tokens, records.PeerWitnesses, records.TokenDigest, records.PeerDigest, records.Proven,
                names.WitnessKeyReceipt(logical, peer: false), names.WitnessKeyReceipt(logical, peer: true), records.Effect.Fence,
            ];
            if (!holdsLease() ||
                !await scripts(side).RetireWitnessAsync(records.Effect.Control, Index(group, logical, side, default), id, remove).WaitAsync(cancellationToken).ConfigureAwait(false))
            {
                return false;
            }
        }

        return true;
    }

    private Task<bool> RetireCheckpointsAsync(string group, string id, Func<bool> holdsLease, CancellationToken cancellationToken)
    {
        if (placement.Names(RecordSide.Src).NeedsContractSlotIndex)
        {
            return Task.FromResult(true);
        }

        // The settle is recorded before any delete, so the sets go without a retired mark for the start gate to count.
        var source = scripts(RecordSide.Src);
        var destination = scripts(RecordSide.Dst);
        return EveryShardAsync(placement.Names(RecordSide.Dst).SlotSet(), RetireAsync, cancellationToken);

        async Task<bool> RetireAsync(int slot) =>
            await RetireSetsAsync(source, CheckpointRecords(group, slot, RecordSide.Src)).ConfigureAwait(false) &&
            await RetireSetsAsync(destination, CheckpointRecords(group, slot, RecordSide.Dst)).ConfigureAwait(false);

        async Task<bool> RetireSetsAsync(MoveScripts database, CheckpointKeys keys) =>
            holdsLease() && await database.RetireCheckpointAsync(keys with { Tokens = keys.PeerWitnesses }, id, tokens: true).ConfigureAwait(false) &&
            holdsLease() && await database.RetireCheckpointAsync(keys, id, tokens: true).ConfigureAwait(false);
    }

    private Task<bool> SettleCheckpointsAsync(string group, string id, Func<bool> holdsLease, CancellationToken cancellationToken)
    {
        if (placement.Names(RecordSide.Src).NeedsContractSlotIndex)
        {
            // Witness passes on a sharded source still have per-key evidence, but checkpoint creation requires one source control.
            return Task.FromResult(true);
        }

        var source = scripts(RecordSide.Src);
        var destination = scripts(RecordSide.Dst);
        return EveryShardAsync(placement.Names(RecordSide.Dst).SlotSet(), slot => SettleCheckpointAsync(group, id, slot, source, destination, holdsLease), cancellationToken);
    }

    private async Task<bool> SettleCheckpointAsync(string group, string id, int slot, MoveScripts source, MoveScripts destination, Func<bool> holdsLease)
    {
        var src = CheckpointRecords(group, slot, RecordSide.Src);
        var dst = CheckpointRecords(group, slot, RecordSide.Dst);
        if (!holdsLease() ||
            await source.ReadCheckpointAsync(src, id).ConfigureAwait(false) is not { } l ||
            await destination.ReadCheckpointAsync(dst, id).ConfigureAwait(false) is not { } n)
        {
            return false;
        }

        if (!l.Covers(n) || !n.Covers(l))
        {
            // A failover can restore one side's sets after a retirement began. The mark on either side says this checkpoint was settled.
            return await source.CheckpointRetiredAsync(src, id).ConfigureAwait(false) || await destination.CheckpointRetiredAsync(dst, id).ConfigureAwait(false);
        }

        return await SettleCheckpointDirectionAsync(destination, dst, id, l.Tokens, holdsLease).ConfigureAwait(false) &&
            await SettleCheckpointDirectionAsync(source, src, id, n.Tokens, holdsLease).ConfigureAwait(false) &&
            await source.ReadCheckpointAsync(src, id).ConfigureAwait(false) is { } finalSrc &&
            await destination.ReadCheckpointAsync(dst, id).ConfigureAwait(false) is { } finalDst &&
            finalSrc.Covers(finalDst) && finalDst.Covers(finalSrc) &&
            finalSrc.Tokens.Length == finalDst.PeerWitnesses.Length &&
            finalDst.Tokens.Length == finalSrc.PeerWitnesses.Length;
    }

    private async Task<bool> VisitWitnessKeysAsync(string group, Func<string, Task<bool>> visit, CancellationToken cancellationToken, IReadOnlyCollection<int>? dstSlots = null)
    {
        // Slot scans run concurrently, with one shared limit on the key operations they dispatch.
        using var inFlight = new SemaphoreSlim(WitnessBatchSize);
        var visited = new VisitedKeys(dedupeLimit);
        return await VisitSideAsync(RecordSide.Src).ConfigureAwait(false) && await VisitSideAsync(RecordSide.Dst).ConfigureAwait(false);

        Task<bool> VisitSideAsync(RecordSide side)
        {
            var names = placement.Names(side);
            var database = scripts(side);
            return EveryShardAsync(
                side == RecordSide.Dst && dstSlots is not null ? dstSlots : names.SlotSet(),
                slot => VisitWitnessIndexAsync(database, names.WitnessIndex(group, slot), VisitAsync, visited, cancellationToken),
                cancellationToken);
        }

        async Task<bool> VisitAsync(string logical)
        {
            await inFlight.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                return await visit(logical).ConfigureAwait(false);
            }
            finally
            {
                inFlight.Release();
            }
        }
    }

    // Remembers up to a limit of keys so each is visited once; past it a key may be visited again, which is harmless because a visit is idempotent.
    private sealed class VisitedKeys(int limit)
    {
        private readonly HashSet<string> _keys = new(StringComparer.Ordinal);
        private readonly Lock _gate = new();

        public bool TryVisit(string key)
        {
            lock (_gate)
            {
                if (_keys.Contains(key))
                {
                    return false;
                }

                if (_keys.Count < limit)
                {
                    _keys.Add(key);
                }

                return true;
            }
        }
    }
}
