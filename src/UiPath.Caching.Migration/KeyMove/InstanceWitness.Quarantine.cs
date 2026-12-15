using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceWitness
{
    private const string SourceReleaseScope = "wr:release-src";
    private const string DestinationReleaseScope = "wr:release-dst";

    internal static string ReleaseProgress(RecordSide side) => side == RecordSide.Src ? "wr:released-src" : "wr:released-dst";

    internal static bool NeedsReleaseSide(StateRecord state, RecordSide side) =>
        state.Field(ReleaseScope(side)).Length != 0 && state.Field(ReleaseProgress(side)) != state.Id;

    internal Task<(StateTarget Target, bool Verified)> PrepareQuarantineReleaseAsync(
        string group, StateRecord quarantine, StateTarget target, SequenceOptions sequence, CancellationToken cancellationToken) =>
        PrepareQuarantineReleaseShardsAsync(group, quarantine, target, placement.Names(RecordSide.Dst).SlotSet(), sequence, cancellationToken);

    internal async Task<(StateTarget Target, bool Verified)> PrepareQuarantineReleaseShardsAsync(
        string group, StateRecord quarantine, StateTarget target, IReadOnlyList<int> slots, SequenceOptions sequence, CancellationToken cancellationToken)
    {
        if (await ReadReleasePlanAsync(group, quarantine, slots, sequence, cancellationToken).ConfigureAwait(false) is not { } plan)
        {
            return (target, false);
        }

        return (target with
        {
            Set =
            [
                .. target.Set ?? [], (RepairIdentity, plan.Src.Length != 0 || plan.Dst.Length != 0 ? target.Id : string.Empty),
                (SourceReleaseScope, plan.Src), (DestinationReleaseScope, plan.Dst),
            ],
        }, true);
    }

    internal Task<ReleaseScopeChange[]?> ReadReleaseChangesAsync(string group, StateRecord state, SequenceOptions options, CancellationToken cancellationToken) =>
        ReadReleaseChangesForShardsAsync(group, state, placement.Names(RecordSide.Dst).SlotSet(), options, cancellationToken);

    internal async Task<ReleaseScopeChange[]?> ReadReleaseChangesForShardsAsync(
        string group, StateRecord state, IReadOnlyList<int> shards, SequenceOptions options, CancellationToken cancellationToken)
    {
        if (await ReadReleasePlanAsync(group, state, shards, options, cancellationToken).ConfigureAwait(false) is not { } plan)
        {
            return null;
        }

        var updates = new List<ReleaseScopeChange>();
        Include(RecordSide.Src, plan.Src);
        Include(RecordSide.Dst, plan.Dst);
        return [.. updates];

        void Include(RecordSide side, string scope)
        {
            var field = ReleaseScope(side);
            var progressField = ReleaseProgress(side);
            var previous = state.Field(field);
            var progress = state.Field(progressField);
            if (scope.Length != 0 && (scope != previous || progress == state.Id))
            {
                // The full scan re-proved this side. Any prior completion for it was based on different evidence.
                updates.Add(new ReleaseScopeChange(field, previous, scope, progressField, progress));
            }
        }
    }

    internal async Task<bool> FinishReleaseSideAsync(
        string group, StateRecord state, RecordSide side, SequenceOptions options, Func<Task<bool>> holdsLease, CancellationToken cancellationToken)
    {
        var validSlots = placement.Names(side).SlotSet();
        if (state.Field(QuarantineRelease) != state.Id || state.Field(RepairIdentity) != state.Id || !ValidRepairEpoch(state) ||
            state.Field(ReleaseScope(side)).Split('|') is not [var scoped, var lost] || ReadRepairSlots(scoped, validSlots) is not { } slots)
        {
            return false;
        }

        if (lost.Length != 0 && (ReadRepairSlots(lost, validSlots) is not { } shards || !shards.IsSubsetOf(slots) ||
            !await FinishCheckpointRepairAsync(group, side, state, shards, options, holdsLease, cancellationToken).ConfigureAwait(false)))
        {
            return false;
        }

        return await RepairIndexedRollsAsync(group, state, side, holdsLease, cancellationToken, slots).ConfigureAwait(false);
    }

    private static string ReleaseScope(RecordSide side) => side == RecordSide.Src ? SourceReleaseScope : DestinationReleaseScope;

    private static int[] ReleaseSlots(RecordSide side, (RecordSide Side, int Slot)[] positions) =>
        [.. positions.Where(item => item.Side == side).Select(item => item.Slot).Distinct().Order()];

    private static void RecordLoss(ConcurrentBag<(RecordSide Side, int Slot)> loss, bool sourceCovers, bool destinationCovers, int sourceSlot, int destinationSlot)
    {
        if (!sourceCovers)
        {
            loss.Add((RecordSide.Src, sourceSlot));
        }

        if (!destinationCovers)
        {
            loss.Add((RecordSide.Dst, destinationSlot));
        }
    }

    private async Task<(string Src, string Dst)?> ReadReleasePlanAsync(
        string group, StateRecord state, IReadOnlyList<int> slots, SequenceOptions sequence, CancellationToken cancellationToken)
    {
        if (placement.Control(RecordSide.Src, group).Count != 1)
        {
            return null;
        }

        var sourceSlot = placement.Names(RecordSide.Src).FixedContractSlot;
        var checkpointLoss = new ConcurrentBag<(RecordSide Side, int Slot)>();
        var keyLoss = new ConcurrentBag<(RecordSide Side, int Slot)>();
        if (!await EveryShardAsync(slots, InspectCheckpointAsync, cancellationToken).ConfigureAwait(false) ||
            !await VisitWitnessKeysAsync(group, InspectKeyAsync, cancellationToken, slots).ConfigureAwait(false))
        {
            return null;
        }

        return await ProveReleasePlanAsync(sequence, checkpointLoss, keyLoss, cancellationToken).ConfigureAwait(false);

        async Task<bool> InspectCheckpointAsync(int slot)
        {
            var src = scripts(RecordSide.Src).ReadCheckpointAsync(CheckpointRecords(group, slot, RecordSide.Src), state.Id, requireCommitted: false);
            var dst = scripts(RecordSide.Dst).ReadCheckpointAsync(CheckpointRecords(group, slot, RecordSide.Dst), state.Id, requireCommitted: false);
            await Task.WhenAll(src, dst).ConfigureAwait(false);
            if (await src.ConfigureAwait(false) is not { } source || await dst.ConfigureAwait(false) is not { } destination)
            {
                return false;
            }

            RecordLoss(checkpointLoss, source.Covers(destination), destination.Covers(source), sourceSlot, slot);
            return true;
        }

        async Task<bool> InspectKeyAsync(string key)
        {
            var slot = placement.Names(RecordSide.Dst).SlotOfContractKey(key);
            if (!slots.Contains(slot))
            {
                return true;
            }

            if (await SamplePairAsync(Keys(group, key, RecordSide.Src), Keys(group, key, RecordSide.Dst), state.Id, cancellationToken).ConfigureAwait(false) is not { } pair)
            {
                return false;
            }

            RecordLoss(keyLoss, pair.Src.Key.Covers(pair.Dst.Key), pair.Dst.Key.Covers(pair.Src.Key), sourceSlot, slot);
            return true;
        }
    }

    private async Task<(string Src, string Dst)?> ProveReleasePlanAsync(
        SequenceOptions sequence, IEnumerable<(RecordSide Side, int Slot)> checkpointLoss, IEnumerable<(RecordSide Side, int Slot)> keyLoss, CancellationToken cancellationToken)
    {
        var lostShards = checkpointLoss.ToArray();
        var affected = lostShards.Concat(keyLoss).Distinct().ToArray();
        var source = await ProveReleaseScopeAsync(RecordSide.Src, sequence, affected, lostShards, cancellationToken).ConfigureAwait(false);
        var destination = await ProveReleaseScopeAsync(RecordSide.Dst, sequence, affected, lostShards, cancellationToken).ConfigureAwait(false);
        return source is null || destination is null ? null : (source, destination);
    }

    private async Task<string?> ProveReleaseScopeAsync(
        RecordSide side, SequenceOptions sequence, (RecordSide Side, int Slot)[] affected, (RecordSide Side, int Slot)[] checkpointLoss, CancellationToken cancellationToken)
    {
        var slots = ReleaseSlots(side, affected);
        if (slots.Length == 0)
        {
            return string.Empty;
        }

        if (sequence.ReadWitnessRepairInventory is not { } scan ||
            await ReadOwnedKeysAsync(scan, side, slots, cancellationToken).ConfigureAwait(false) is null)
        {
            return null;
        }

        var shards = ReleaseSlots(side, checkpointLoss);
        return EncodeRepairSlots(slots) + "|" + (shards.Length == 0 ? string.Empty : EncodeRepairSlots(shards));
    }

    internal readonly record struct ReleaseScopeChange(string Field, string Previous, string Next, string ProgressField, string Progress);
}
