using System.Collections.Concurrent;
using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceWitness
{
    /// <summary>Called after both sides have committed their controls and before the state becomes adoptable.</summary>
    internal Task<bool> CheckpointAsync(string group, string id, Func<Task<bool>>? holdsLease, CancellationToken cancellationToken, GenerationPair? scanned = null)
    {
        if (placement.Names(RecordSide.Src).NeedsContractSlotIndex)
        {
            return Task.FromResult(false);
        }

        return CheckpointShardsAsync(group, id, placement.Names(RecordSide.Dst).SlotSet(), holdsLease, cancellationToken, scanned);
    }

    /// <remarks>
    /// A clean scan of the keys right before the pending state, on the generation pair <paramref name="scanned"/>, stands for the scan here while that pair still holds: a write it did not see was
    /// acknowledged after it, and the generations rule out a failover that could have taken one back.
    /// </remarks>
    internal async Task<bool> CheckpointShardsAsync(
        string group, string id, IReadOnlyList<int> slots, Func<Task<bool>>? holdsLease, CancellationToken cancellationToken, GenerationPair? scanned = null)
    {
        // A failover during the checkpoint can restore evidence that a verification already accepted, so it must end on the generations it began with.
        return await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is { } before &&
            await CheckpointWindowAsync(group, id, slots, before == scanned, holdsLease, cancellationToken).ConfigureAwait(false) &&
            await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is { } after && after == before;
    }

    private static bool HasCheckpointWitness(WitnessSets local, WitnessSets peer, string prefix) =>
        peer.PeerWitnesses.Any(token => token.ToString().StartsWith(prefix, StringComparison.Ordinal) && local.Tokens.Contains(token));

    private static PreparedCheckpoint CreateCheckpointToken(CheckpointKeys keys, WitnessSets held, string id)
    {
        var prefix = WitnessTokenPrefix(id);
        var existing = Array.Find(held.Tokens, token => token.ToString().StartsWith(prefix, StringComparison.Ordinal));
        return existing.IsNull ? new PreparedCheckpoint(keys, prefix + MoveScripts.NewNonce(), false) : new PreparedCheckpoint(keys, existing, true);
    }

    private static Task<bool> SaveCheckpointTokensAsync(
        MoveScripts scripts, string id, IEnumerable<PreparedCheckpoint> tokens, Func<Task<bool>>? holdsLease) =>
        SendCheckpointBatchAsync(
            tokens.Where(item => !item.Existing),
            item => scripts.WriteWitnessAsync(item.Keys.Control, item.Keys.Tokens, id, [item.Token]),
            holdsLease);

    private static async Task<bool> SendCheckpointBatchAsync<T>(IEnumerable<T> batch, Func<T, Task<bool>> operation, Func<Task<bool>>? holdsLease = null)
    {
        if (holdsLease is not null && !await holdsLease().ConfigureAwait(false))
        {
            return false;
        }

        return Array.IndexOf(await Task.WhenAll(batch.Select(operation)).ConfigureAwait(false), false) < 0;
    }

    // Src has one control slot. Each Dst slot has its own set of tokens witnessed there.
    private static string CheckpointPeerScope(RecordSide side, int slot) =>
        side == RecordSide.Src ? "src:" + slot.ToString(CultureInfo.InvariantCulture) : "dst";

    private async Task<bool> CheckpointWindowAsync(string group, string id, IReadOnlyList<int> slots, bool scanned, Func<Task<bool>>? holdsLease, CancellationToken cancellationToken)
    {
        // A flush changes no replication history. It takes the checkpoint of the stage before with it, so without one on both sides the keys are scanned here.
        var checkpointed = true;
        var source = scripts(RecordSide.Src);
        var destination = scripts(RecordSide.Dst);
        var pending = new ConcurrentDictionary<int, PreparedCheckpoint>();
        if (!await EveryShardAsync(slots, slot => NoRollAsync(group, id, slot, source, destination, Inspect), cancellationToken).ConfigureAwait(false) ||
            !await KeysCoveredAsync().ConfigureAwait(false) ||
            holdsLease is not null && !await holdsLease().ConfigureAwait(false))
        {
            return false;
        }

        if (pending.IsEmpty)
        {
            return true;
        }

        var local = CheckpointRecords(group, slots[0], RecordSide.Src);
        if (await source.ReadCheckpointAsync(local, id).ConfigureAwait(false) is not { } sourceSets)
        {
            return false;
        }

        var sourceToken = CreateCheckpointToken(local, sourceSets, id);
        return await SaveCheckpointTokensAsync(source, id, [sourceToken], holdsLease).ConfigureAwait(false) &&
            await WitnessShardsAsync(group, id, slots[0], pending.OrderBy(pair => pair.Key), source, destination, sourceToken.Token, holdsLease, cancellationToken).ConfigureAwait(false) &&
            await EveryShardAsync(slots, slot => NoRollAsync(group, id, slot, source, destination, null), cancellationToken).ConfigureAwait(false) &&
            await KeysCoveredAsync().ConfigureAwait(false);

        async Task<bool> KeysCoveredAsync() =>
            (scanned && Volatile.Read(ref checkpointed)) || await NoKeyRolledAsync(group, id, slots, cancellationToken).ConfigureAwait(false);

        void Inspect(int slot, WitnessSets src, WitnessSets dst)
        {
            if (src.PeerWitnesses.Length == 0 || dst.PeerWitnesses.Length == 0)
            {
                Volatile.Write(ref checkpointed, false);
            }

            var prefix = WitnessTokenPrefix(id);
            if (!HasCheckpointWitness(src, dst, prefix) || !HasCheckpointWitness(dst, src, prefix))
            {
                pending[slot] = CreateCheckpointToken(CheckpointRecords(group, slot, RecordSide.Dst), dst, id);
            }
        }
    }

    private CheckpointKeys CheckpointRecords(string group, int slot, RecordSide side)
    {
        var names = placement.Names(side);
        return new CheckpointKeys(
            names.Control(group, slot),
            names.WitnessShardKey(group, slot, "checkpoint"),
            names.WitnessShardKey(group, slot, "checkpoint-peer-" + CheckpointPeerScope(side, slot)),
            names.WitnessShardKey(group, slot, "checkpoint-retired-" + CheckpointPeerScope(side, slot)));
    }

    private async Task<bool> NoKeyRolledAsync(string group, string id, IReadOnlyList<int> slots, CancellationToken cancellationToken)
    {
        var scope = slots.ToHashSet();
        var names = placement.Names(RecordSide.Dst);
        return await VisitWitnessKeysAsync(group, VerifyKeyAsync, cancellationToken, slots, WitnessReadsAtOnce).ConfigureAwait(false);

        Task<bool> VerifyKeyAsync(string key) => scope.Contains(names.SlotOfContractKey(key))
            ? KeyHasNoRollAsync(group, key, id, cancellationToken)
            : Task.FromResult(true);
    }

    private async Task<bool> NoRollAsync(string group, string id, int slot, MoveScripts source, MoveScripts destination, Action<int, WitnessSets, WitnessSets>? onVerified)
    {
        var l = source.ReadCheckpointAsync(CheckpointRecords(group, slot, RecordSide.Src), id);
        var n = destination.ReadCheckpointAsync(CheckpointRecords(group, slot, RecordSide.Dst), id);
        await Task.WhenAll(l, n).ConfigureAwait(false);
        if (await l.ConfigureAwait(false) is not { } src || await n.ConfigureAwait(false) is not { } dst || !src.Covers(dst) || !dst.Covers(src))
        {
            return false;
        }

        onVerified?.Invoke(slot, src, dst);
        return true;
    }

    private async Task<bool> WitnessShardsAsync(
        string group, string id, int sourceSlot, IEnumerable<KeyValuePair<int, PreparedCheckpoint>> pending, MoveScripts source, MoveScripts destination, RedisValue sourceToken, Func<Task<bool>>? holdsLease, CancellationToken cancellationToken)
    {
        var local = CheckpointRecords(group, sourceSlot, RecordSide.Src);
        foreach (var batch in pending.Chunk(WitnessBatchSize))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var tokens = Array.ConvertAll(batch, item => item.Value);
            // Prove the common Src token after every Dst witness in this batch has applied.
            if (!await SaveCheckpointTokensAsync(destination, id, tokens, holdsLease).ConfigureAwait(false) ||
                !await SendCheckpointBatchAsync(tokens, item => destination.WriteWitnessAsync(item.Keys.Control, item.Keys.PeerWitnesses, id, [sourceToken]), holdsLease).ConfigureAwait(false) ||
                await source.CheckWitnessTokenAsync(local.Control, local.Tokens, id, sourceToken).ConfigureAwait(false) != true ||
                !await SendCheckpointBatchAsync(batch.Select(item => (Slot: item.Key, item.Value.Token)), WritePeerAsync, holdsLease).ConfigureAwait(false) ||
                !await SendCheckpointBatchAsync(tokens, item => ConfirmDestinationAsync(item.Keys, item.Token)).ConfigureAwait(false))
            {
                return false;
            }
        }

        return true;

        Task<bool> WritePeerAsync((int Slot, RedisValue Token) item)
        {
            var witness = CheckpointRecords(group, item.Slot, RecordSide.Src);
            return source.WriteWitnessAsync(witness.Control, witness.PeerWitnesses, id, [item.Token]);
        }

        async Task<bool> ConfirmDestinationAsync(CheckpointKeys keys, RedisValue token) =>
            await destination.CheckWitnessTokenAsync(keys.Control, keys.Tokens, id, token).ConfigureAwait(false) == true;
    }

    private async Task<bool> KeyHasNoRollAsync(string group, string logical, string id, CancellationToken cancellationToken) =>
        await SamplePairAsync(Keys(group, logical, RecordSide.Src), Keys(group, logical, RecordSide.Dst), id, cancellationToken).ConfigureAwait(false) is { } pair &&
        pair.Src.Covers(pair.Dst) && pair.Dst.Covers(pair.Src);

    private readonly record struct PreparedCheckpoint(CheckpointKeys Keys, RedisValue Token, bool Existing);
}
