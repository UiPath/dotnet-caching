using System.Collections.Concurrent;
using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceWitness
{
    private const string SlotBitmapPrefix = "bits:";

    /// <summary>Repairs a rolled checkpoint after fencing the group, with an authoritative inventory of the affected data.</summary>
    internal async Task<TransitionResult> RepairCheckpointAsync(
        string group, RecordSide side, int slot, StateRecord state, ITransitionSequence sequence, SequenceOptions options, CancellationToken cancellationToken)
    {
        if (!HoldsRepairLease(group, options))
        {
            return new TransitionResult(TransitionOutcome.LeaseLost);
        }

        if (RepairAlreadyPending(state) is { } pending)
        {
            return pending;
        }

        if (options.ReadWitnessRepairInventory is null || !placement.Names(side).SlotSet().Contains(slot))
        {
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "a checkpoint repair requires a complete inventory of the affected slot");
        }

        if (!CanStartRepair(state))
        {
            return CheckpointRepairStateChanged();
        }

        var rolled = await FindRolledCheckpointSlotsAsync(group, side, slot, state.Id, cancellationToken).ConfigureAwait(false);
        if (rolled is null || !rolled.Contains(slot))
        {
            return CheckpointRepairStateChanged();
        }

        return await StartRepairAsync(group, string.Empty, EncodeRepairSlots(rolled), side, state, sequence, options, cancellationToken).ConfigureAwait(false);
    }

    private static string EncodeRepairSlots(int[] slots)
    {
        var bitmap = new byte[(slots[^1] / 8) + 1];
        foreach (var member in slots)
        {
            bitmap[member / 8] |= (byte)(1 << (member % 8));
        }

        return SlotBitmapPrefix + Convert.ToBase64String(bitmap);
    }

    private static TransitionResult CheckpointRepairStateChanged() =>
        new(TransitionOutcome.StateChanged, Detail: "the rolled checkpoint scope could not be established under this identity");

    private static HashSet<int>? ReadRepairSlots(string scope, IReadOnlyList<int> validSlots)
    {
        var valid = validSlots.ToHashSet();
        if (scope.StartsWith(SlotBitmapPrefix, StringComparison.Ordinal))
        {
            var bitmap = new byte[HashSlot.Count / 8];
            if (!Convert.TryFromBase64Chars(scope.AsSpan(SlotBitmapPrefix.Length), bitmap, out var length))
            {
                return null;
            }

            var decoded = Enumerable.Range(0, length * 8).Where(slot => (bitmap[slot / 8] & (1 << (slot % 8))) != 0).ToHashSet();
            return decoded.Count != 0 && decoded.IsSubsetOf(valid) ? decoded : null;
        }

        // Repairs persisted before bitmap encoding can still be resumed.
        var slots = new HashSet<int>();
        foreach (var field in scope.Split(','))
        {
            if (!int.TryParse(field, NumberStyles.None, CultureInfo.InvariantCulture, out var slot) || !valid.Contains(slot) || !slots.Add(slot))
            {
                return null;
            }
        }

        return slots;
    }

    private async Task<int[]?> FindRolledCheckpointSlotsAsync(string group, RecordSide side, int slot, string id, CancellationToken cancellationToken)
    {
        var local = scripts(side);
        var other = Other(side);
        var peer = scripts(other);
        var rolled = new ConcurrentBag<int>();
        if (!await EveryShardAsync(placement.Names(RecordSide.Dst).SlotSet(), InspectAsync, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return side == RecordSide.Src && !rolled.IsEmpty ? [slot] : [.. rolled.Order()];

        async Task<bool> InspectAsync(int destinationSlot)
        {
            var held = await peer.ReadCheckpointAsync(CheckpointRecords(group, destinationSlot, other), id).ConfigureAwait(false);
            if (held is not { PeerWitnesses.Length: > 0 } evidence)
            {
                // Every Src witness is needed to derive the Dst repair scope. A missing Dst
                // shard cannot have lost Src's shared token unless that shard kept a witness.
                return held is not null || side == RecordSide.Src;
            }

            var own = await local.ReadCheckpointAsync(CheckpointRecords(group, destinationSlot, side), id).ConfigureAwait(false);
            if (own is null || !own.Value.Covers(evidence))
            {
                rolled.Add(destinationSlot);
            }

            return true;
        }
    }

    private async Task<bool> FinishCheckpointRepairAsync(
        string group, RecordSide side, StateRecord state, HashSet<int> slots, SequenceOptions options, Func<Task<bool>> holdsLease, CancellationToken cancellationToken)
    {
        if (options.ReadWitnessRepairInventory is not { } scan)
        {
            return false;
        }

        var orderedSlots = slots.Order().ToArray();
        if (await ReadOwnedKeysAsync(scan, side, orderedSlots, cancellationToken).ConfigureAwait(false) is not { } owned)
        {
            return false;
        }

        // Include tombstones and associated records even when the value inventory had no entry.
        var dstSlots = side == RecordSide.Src ? placement.Names(RecordSide.Dst).SlotSet() : orderedSlots;
        var names = placement.Names(side);
        var indexed = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        if (!await VisitWitnessKeysAsync(group, IncludeIndexedKey, cancellationToken, dstSlots).ConfigureAwait(false) ||
            !await FlushCheckpointKeysAsync(group, owned.Concat(indexed.Keys), side, state, holdsLease, cancellationToken).ConfigureAwait(false))
        {
            return false;
        }

        return await EveryShardAsync(orderedSlots, ClearSlotAsync, cancellationToken).ConfigureAwait(false);

        Task<bool> ClearSlotAsync(int slot) =>
            ClearCheckpointAsync(group, side, slot, side == RecordSide.Src ? dstSlots : [slot], state, holdsLease, cancellationToken);

        Task<bool> IncludeIndexedKey(string key)
        {
            if (key.Length > 0 && !owned.Contains(key) && slots.Contains(names.SlotOfContractKey(key)))
            {
                indexed.TryAdd(key, 0);
            }

            return Task.FromResult(true);
        }
    }

    private async Task<bool> FlushCheckpointKeysAsync(
        string group, IEnumerable<string> keys, RecordSide side, StateRecord state, Func<Task<bool>> holdsLease, CancellationToken cancellationToken)
    {
        var names = placement.Names(side);
        foreach (var shard in keys.GroupBy(key => names.SlotOfContractKey(key)))
        {
            foreach (var batch in shard.Chunk(WitnessBatchSize))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!await holdsLease().ConfigureAwait(false) || !await FlushKeyBatchAsync(group, side, shard.Key, batch, state).ConfigureAwait(false))
                {
                    return false;
                }
            }
        }

        return true;
    }

    private async Task<bool> FlushKeyBatchAsync(string group, RecordSide side, int slot, string[] batch, StateRecord state)
    {
        var names = placement.Names(side);
        var command = scripts(side);
        var bound = Array.ConvertAll(batch, key => (Key: key, Records: names.WitnessRecords(side, group, key)));
        var flushes = Array.ConvertAll(bound, item => KeyRepairFlush(item.Key, side, item.Records));
        var control = names.Control(group, slot);
        var prefix = WitnessTokenPrefix(state.Id);
        var replacement = RepairToken(prefix, side);
        return await command.ApplyKeyRepairBatchAsync(control, state, prefix, replacement, flushes).ConfigureAwait(false) &&
            await SendCheckpointBatchAsync(bound, ConfirmAndReplaceAsync).ConfigureAwait(false);

        async Task<bool> ConfirmAndReplaceAsync((string Key, InstanceKeyRecords Records) item) =>
            await command.CheckWitnessTokenAsync(control, item.Records.Effect.Tokens, state.Id, replacement).ConfigureAwait(false) == true &&
            await ReplaceKeyRepairWitnessAsync(group, item.Key, side, state, prefix, replacement).ConfigureAwait(false);
    }

    private async Task<HashSet<string>?> ReadOwnedKeysAsync(
        Func<RecordSide, int, CancellationToken, Task<WitnessRepairInventory>> scan, RecordSide side, IReadOnlyList<int> slots, CancellationToken cancellationToken)
    {
        var inventories = new ConcurrentDictionary<int, WitnessRepairInventory>();
        return await EveryShardAsync(slots, ReadInventoryAsync, cancellationToken).ConfigureAwait(false)
            ? inventories.Values.SelectMany(inventory => inventory.Keys).ToHashSet(StringComparer.Ordinal)
            : null;

        async Task<bool> ReadInventoryAsync(int slot)
        {
            if (await scan(side, slot, cancellationToken).ConfigureAwait(false) is not { Complete: true } inventory ||
                inventory.Keys.Any(key => !InCheckpointScope(side, slot, key)))
            {
                return false;
            }

            return inventories.TryAdd(slot, inventory);
        }
    }

    private bool InCheckpointScope(RecordSide side, int slot, string logical) =>
        logical.Length > 0 && placement.Names(side).SlotOfContractKey(logical) == slot;

    private async Task<bool> ClearCheckpointAsync(
        string group, RecordSide side, int slot, IReadOnlyList<int> dstSlots, StateRecord state, Func<Task<bool>> holdsLease, CancellationToken cancellationToken)
    {
        var local = CheckpointRecords(group, slot, side);
        var receipt = placement.Names(side).WitnessShardKey(group, slot, "checkpoint-repair");
        var prefix = WitnessTokenPrefix(state.Id);
        var replacement = prefix + "checkpoint-repair-" + SideCapabilities.Label(side) + "-" + slot.ToString(CultureInfo.InvariantCulture);
        if (!await holdsLease().ConfigureAwait(false) ||
            !await scripts(side).ApplyWitnessRepairAsync(local.Control, receipt, state, prefix, [local.Tokens], replacement).ConfigureAwait(false))
        {
            return false;
        }

        var other = Other(side);
        foreach (var batch in dstSlots.Chunk(WitnessBatchSize))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!await holdsLease().ConfigureAwait(false) ||
                await scripts(side).CheckWitnessTokenAsync(local.Control, local.Tokens, state.Id, replacement).ConfigureAwait(false) != true ||
                !await SendCheckpointBatchAsync(batch, ReplacePeerAsync).ConfigureAwait(false))
            {
                return false;
            }
        }

        return true;

        Task<bool> ReplacePeerAsync(int destinationSlot)
        {
            var peer = CheckpointRecords(group, destinationSlot, other);
            var peerReceipt = placement.Names(other).WitnessShardKey(group, destinationSlot, "checkpoint-peer-repair-" + CheckpointPeerScope(other, destinationSlot));
            return scripts(other).ReplaceRepairWitnessesAsync(peer.Control, peer.PeerWitnesses, peerReceipt, state, prefix, replacement);
        }
    }
}
