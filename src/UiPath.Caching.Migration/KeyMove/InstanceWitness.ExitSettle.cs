namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceWitness
{
    private const int ExitSettlePasses = 3;

    private enum ExitScan
    {
        Clean,
        Rolled,
        Unread,
        CheckpointRolled,
    }

    /// <summary>Reads every key and checkpoint of a durable two-copy state before the exit fences; what a pass bracketed by one generation pair found, else null.</summary>
    /// <remarks>What a pass from before found, <paramref name="kept"/>, stands for this one until a server shows another generation. The caller compares it with the generations of its own write anyway.</remarks>
    internal async Task<ExitPrefence?> ExitPrefenceAsync(string group, string id, CancellationToken cancellationToken, ExitPrefence? kept = null)
    {
        try
        {
            var now = await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false);
            if (kept is { } known && (now is null || now == known.Pair))
            {
                return kept;
            }

            if (now is not { } before)
            {
                return null;
            }

            var scan = await ExitScanAsync(group, id, null, static () => true, cancellationToken).ConfigureAwait(false);
            return scan is ExitScan.Clean or ExitScan.Rolled && await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) == before
                ? new ExitPrefence(before, scan == ExitScan.Clean)
                : null;
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            return null;
        }
    }

    /// <summary>Re-applies both fences, repairs every rolled key and checkpoint, and accepts a clean pass bracketed by one generation pair.</summary>
    internal async Task<ExitSettleVerdict> SettleExitAsync(
        string group, ExitSettleRecord settle, GenerationPair? prefence, Func<bool> holdsLease, LeaseFence? lease, CancellationToken cancellationToken)
    {
        var fences = new InstanceExitFence(this);
        try
        {
            for (var pass = 0; pass < ExitSettlePasses; pass++)
            {
                var fenced = await RefenceAsync(fences, group, settle, holdsLease).ConfigureAwait(false);
                if (fenced.Live is not { } before)
                {
                    return fenced.Verdict;
                }

                var scan = prefence is { } pair && Carries(pair, before)
                    ? ExitScan.Clean
                    : await ExitScanAsync(group, settle.CopiedId, settle, holdsLease, cancellationToken).ConfigureAwait(false);
                if (scan == ExitScan.CheckpointRolled)
                {
                    return ExitSettleVerdict.CheckpointRolled;
                }

                if (scan == ExitScan.Clean && (await RefenceAsync(fences, group, settle, holdsLease).ConfigureAwait(false)).Live == before)
                {
                    return await AcceptExitSettleAsync(group, settle, before, lease).ConfigureAwait(false);
                }

                prefence = null;
            }
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            return ExitSettleVerdict.Open;
        }

        return ExitSettleVerdict.Open;
    }

    private static bool Carries(GenerationPair pair, (string Src, string Dst) live) =>
        Includes(pair.Src, live.Src) && Includes(pair.Dst, live.Dst);

    private static bool Includes(ServerGeneration generation, string live) =>
        live.Split(':', 2) is [var run, var replication] && generation.Includes(run, replication);

    private static async Task<Refence> RefenceAsync(InstanceExitFence fences, string group, ExitSettleRecord settle, Func<bool> holdsLease)
    {
        if (!holdsLease())
        {
            return default;
        }

        // Both sides hold their fence since before the exit was written, so the order carries no meaning here.
        var source = fences.FenceAsync(group, RecordSide.Src, settle.CopiedId, settle.CopiedEp, settle.FenceEp);
        var destination = fences.FenceAsync(group, RecordSide.Dst, settle.CopiedId, settle.CopiedEp, settle.FenceEp);
        await Task.WhenAll(source, destination).ConfigureAwait(false);
        var (src, srcReason) = await source.ConfigureAwait(false);
        var (dst, dstReason) = await destination.ConfigureAwait(false);
        return src is not null && dst is not null
            ? new Refence((src.LiveGeneration, dst.LiveGeneration), false)
            : new Refence(null, srcReason == MoveScripts.ExitFenceControlRefused || dstReason == MoveScripts.ExitFenceControlRefused);
    }

    // A side is rolled when its tokens lack what its peer witnessed. Each rolled side gets a miss and the missing tokens.
    private static async Task<bool?> ExitSetsAsync(WitnessSets src, WitnessSets dst, Func<RecordSide, RedisValue[], Task<bool>> repair)
    {
        var srcRolled = !src.Covers(dst);
        var dstRolled = !dst.Covers(src);
        if (!srcRolled && !dstRolled)
        {
            return true;
        }

        return (!srcRolled || await repair(RecordSide.Src, Missing(dst.PeerWitnesses, src.Tokens)).ConfigureAwait(false)) &&
            (!dstRolled || await repair(RecordSide.Dst, Missing(src.PeerWitnesses, dst.Tokens)).ConfigureAwait(false))
                ? false
                : (bool?)null;
    }

    // A clean pass on a new kept generation adopts it with no data change, while the dropped side still runs the primary that took its fence.
    private async Task<ExitSettleVerdict> AcceptExitSettleAsync(string group, ExitSettleRecord settle, (string Src, string Dst) live, LeaseFence? lease)
    {
        var (kept, dropped) = settle.Kept == RecordSide.Src ? (live.Src, live.Dst) : (live.Dst, live.Src);
        if (kept == settle.KeptGeneration)
        {
            return ExitSettleVerdict.Settled;
        }

        if (dropped != settle.DroppedFenced)
        {
            return ExitSettleVerdict.BothRolled;
        }

        var adopted = await scripts(RecordSide.Dst).FieldsAsync(placement.State(group).Key, settle.Id, [(StateFields.ExitSettleGeneration, kept)], [], lease).ConfigureAwait(false);
        return adopted == MoveScripts.Written ? ExitSettleVerdict.Settled : ExitSettleVerdict.Open;
    }

    // Rolled keys are repaired given a settle; a rolled checkpoint is never repaired, since its repair would flush the whole side.
    private async Task<ExitScan> ExitScanAsync(string group, string id, ExitSettleRecord? settle, Func<bool> holdsLease, CancellationToken cancellationToken)
    {
        var rolled = 0;
        var checkpoints = await ExitCheckpointsAsync(group, id, settle).ConfigureAwait(false);
        if (checkpoints is ExitScan.Unread or ExitScan.CheckpointRolled)
        {
            return checkpoints;
        }

        if (!await VisitWitnessKeysAsync(group, VisitAsync, cancellationToken).ConfigureAwait(false))
        {
            return ExitScan.Unread;
        }

        return checkpoints == ExitScan.Clean && Volatile.Read(ref rolled) == 0 ? ExitScan.Clean : ExitScan.Rolled;

        async Task<bool> VisitAsync(string logical)
        {
            var verdict = await ExitKeyAsync(group, logical, id, settle, holdsLease, cancellationToken).ConfigureAwait(false);
            if (verdict == false)
            {
                Interlocked.Increment(ref rolled);
            }

            return verdict is not null;
        }
    }

    private async Task<bool?> ExitKeyAsync(string group, string logical, string id, ExitSettleRecord? settle, Func<bool> holdsLease, CancellationToken cancellationToken)
    {
        if (await SamplePairAsync(Keys(group, logical, RecordSide.Src), Keys(group, logical, RecordSide.Dst), id, cancellationToken).ConfigureAwait(false) is not { } pair)
        {
            return null;
        }

        return settle is null
            ? await KeepsAcknowledgedAsync(group, logical, pair.Src.Key, pair.Dst.Key, id, cancellationToken).ConfigureAwait(false)
            : await ExitSetsAsync(pair.Src.Key, pair.Dst.Key, (side, add) => RepairExitKeyAsync(group, logical, side, settle, add, holdsLease)).ConfigureAwait(false);
    }

    // Before the fences the writes of the group go on, and one that landed between the two samples looks like a lost one until its side is read again.
    private async Task<bool?> KeepsAcknowledgedAsync(string group, string logical, WitnessSets src, WitnessSets dst, string id, CancellationToken cancellationToken)
    {
        if (await ConfirmRolledAsync(group, logical, RecordSide.Src, Missing(dst.PeerWitnesses, src.Tokens), id, cancellationToken).ConfigureAwait(false) is not { } srcLost ||
            await ConfirmRolledAsync(group, logical, RecordSide.Dst, Missing(src.PeerWitnesses, dst.Tokens), id, cancellationToken).ConfigureAwait(false) is not { } dstLost)
        {
            return null;
        }

        return srcLost.Length == 0 && dstLost.Length == 0;
    }

    private async Task<ExitScan> ExitCheckpointsAsync(string group, string id, ExitSettleRecord? settle)
    {
        if (placement.Names(RecordSide.Src).NeedsContractSlotIndex)
        {
            return ExitScan.Clean;
        }

        var scan = ExitScan.Clean;
        foreach (var slot in placement.Names(RecordSide.Dst).SlotSet())
        {
            if (await scripts(RecordSide.Src).ReadCheckpointAsync(CheckpointRecords(group, slot, RecordSide.Src), id).ConfigureAwait(false) is not { } src ||
                await scripts(RecordSide.Dst).ReadCheckpointAsync(CheckpointRecords(group, slot, RecordSide.Dst), id).ConfigureAwait(false) is not { } dst)
            {
                return ExitScan.Unread;
            }

            if (!src.Covers(dst) || !dst.Covers(src))
            {
                scan = ExitScan.Rolled;
                if (settle is not null)
                {
                    return ExitScan.CheckpointRolled;
                }
            }
        }

        return scan;
    }

    private Task<bool> RepairExitKeyAsync(string group, string logical, RecordSide side, ExitSettleRecord settle, RedisValue[] add, Func<bool> holdsLease)
    {
        if (!holdsLease())
        {
            return Task.FromResult(false);
        }

        var records = placement.Names(side).WitnessRecords(side, group, logical);
        var effect = records.Effect;
        reportRolled?.Invoke(group, logical, side);
        return scripts(side).ExitRepairAsync(
            effect.Control, effect.Tokens, records.TokenDigest, [effect.Data, effect.Fence, effect.Marker], settle.CopiedId, settle.CopiedEp, settle.FenceEp, add);
    }

    // The live pair of both fences, or none; a control that no longer holds the Copied identity refuses for good.
    private readonly record struct Refence((string Src, string Dst)? Live, bool Refused)
    {
        public ExitSettleVerdict Verdict => Refused ? ExitSettleVerdict.FenceRefused : ExitSettleVerdict.Open;
    }
}
