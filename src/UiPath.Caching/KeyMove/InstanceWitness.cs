using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Witness-backed effects and reads for an instance move's two-copy states.</summary>
internal sealed partial class InstanceWitness(
    MovePlacement placement,
    Func<RecordSide, MoveScripts> scripts,
    IGenerationSource generations,
    TimeProvider time,
    Action<string, string, RecordSide>? reportRolled = null,
    int dedupeLimit = InstanceWitness.DefaultDedupeLimit)
{
    internal InstanceWitnessKeys Keys(string group, string logical, RecordSide side)
    {
        var names = placement.Names(side);
        var checkpointSlots = side == RecordSide.Src && names.NeedsContractSlotIndex ? names : placement.Names(RecordSide.Dst);
        return new InstanceWitnessKeys(names.WitnessRecords(side, group, logical), CheckpointRecords(group, checkpointSlots.SlotOfContractKey(logical), side));
    }

    /// <summary>Applies a checked string effect and proves its token on the two primaries before returning success; a retry with the same operation id resumes it.</summary>
    /// <remarks>
    /// The writer seam of the two-copy states. A forward writer built on it must keep the writer rule (D15 O1) that <see cref="PromoteAsync"/> relies on:
    /// every write, delete and TTL refresh deletes the source copy first and ends on the destination, replacing its fence. The no-origin marker variant
    /// writes the destination first, with the marker set to that write's token in the same step, then deletes the source and clears the marker.
    /// No forward effect may end on the source.
    /// </remarks>
    internal async Task<CheckedMoveResult> EffectAsync(
        string group, string logical, RecordSide side, CheckedMoveExpectation expected, RedisValue value, long lifetime, string operation, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentException.ThrowIfNullOrEmpty(operation);
        if (operation.StartsWith(RepairProof, StringComparison.Ordinal))
        {
            throw new ArgumentException($"An operation id may not start with '{RepairProof}', which names the proofs of a repair.", nameof(operation));
        }

        return await CheckedStepAsync(group, logical, side, expected, value, lifetime, WitnessTokenPrefix(expected.Id) + operation, null, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Returns a value only under a state the destination has adopted.</summary>
    internal async Task<RedisValue> ReadAsync(string group, string logical, StateRecord adopted, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrEmpty(logical);
        if (!adopted.Durable)
        {
            return RedisValue.Null;
        }

        ArgumentException.ThrowIfNullOrEmpty(adopted.Id);
        var src = Keys(group, logical, RecordSide.Src);
        var dst = Keys(group, logical, RecordSide.Dst);
        return await SampleForReadAsync(src, dst, adopted.Id, cancellationToken).ConfigureAwait(false) is { } pair
            ? await ConfirmReadAsync(group, logical, src, dst, adopted, pair, cancellationToken).ConfigureAwait(false)
            : RedisValue.Null;
    }

    /// <summary>Settles one key in the leader's reconciliation pass, with a final proof in both directions.</summary>
    internal async Task<bool> SettleKeyAsync(string group, string logical, string id, Func<bool> holdsLease, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentException.ThrowIfNullOrEmpty(id);
        var src = Keys(group, logical, RecordSide.Src);
        var dst = Keys(group, logical, RecordSide.Dst);
        if (await SamplePairAsync(src, dst, id, cancellationToken).ConfigureAwait(false) is not { } pair ||
            !pair.Src.Covers(pair.Dst) || !pair.Dst.Covers(pair.Src))
        {
            return false;
        }

        if (!holdsLease() ||
            !await SettleDirectionAsync(group, dst.Key, RecordSide.Dst, id, logical, pair.Src.Key, cancellationToken).ConfigureAwait(false) ||
            !holdsLease() ||
            !await SettleDirectionAsync(group, src.Key, RecordSide.Src, id, logical, pair.Dst.Key, cancellationToken).ConfigureAwait(false))
        {
            return false;
        }

        return await SamplePairAsync(src, dst, id, cancellationToken).ConfigureAwait(false) is { } final &&
            final.Src.Covers(final.Dst) && final.Dst.Covers(final.Src) &&
            final.Src.Key.Tokens.Length == final.Dst.Key.PeerWitnesses.Length &&
            final.Dst.Key.Tokens.Length == final.Src.Key.PeerWitnesses.Length;
    }

    private static async Task WaitForReplicaAsync(Func<RecordSide, RedisKey, CancellationToken, Task>? wait, RecordSide side, RedisKey data, CancellationToken cancellationToken)
    {
        if (wait is null)
        {
            return;
        }

        try
        {
            await wait(side, data, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            // A replica wait only shortens the window of a loss, so any failure of the hook, its own cancellation included, goes on to WIT and CHK.
            // Only the caller's cancellation ends the step. One that fails leaves the default tier, and the witness still proves the effect.
        }
    }

    private static RedisValue SelectValue(WitnessSample src, WitnessSample dst, bool sourceRolled, bool destinationRolled, bool reverse)
    {
        // Forward, a destination that holds effects but no value deleted it, or lost it to a repair or an expiry, so the source copy is stale.
        // In reverse the source is the new side: every reverse write and promotion deletes the destination copy first, so the source copy is the answer.
        if (!destinationRolled && (!dst.Value.IsNull || (!reverse && dst.HasEffects)))
        {
            return dst.Value;
        }

        return sourceRolled ? RedisValue.Null : src.Value;
    }

    private static string WitnessTokenPrefix(string id) => id + "/";

    private static RecordSide Other(RecordSide side) => side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;

    private static bool Unreachable(Exception exception) => exception is RedisException or TimeoutException;

    // The effect, an optional replica wait, then the witness on the peer and the check of the token on this side.
    private async Task<CheckedMoveResult> CheckedStepAsync(
        string group,
        string logical,
        RecordSide side,
        CheckedMoveExpectation expected,
        RedisValue value,
        long lifetime,
        string token,
        Func<RecordSide, RedisKey, CancellationToken, Task>? wait,
        CancellationToken cancellationToken,
        Func<bool>? abandons = null,
        CheckedBump? bump = null)
    {
        var records = placement.Names(side).WitnessRecords(side, group, logical);
        var local = scripts(side);
        Func<bool>? owned = abandons is null ? null : () => !abandons();
        var result = await local.PersistentCheckedEffectAsync(records.Effect, expected, value, lifetime, token, Index(group, logical, side, records.TokenDigest), time, cancellationToken, owned, bump)
            .ConfigureAwait(false);
        if (result.BusyReason is { } busyReason)
        {
            KeyMoveTelemetry.CountCheckedBusy(group, side, busyReason);
        }

        if (result.Outcome is not (CheckedMoveOutcome.Applied or CheckedMoveOutcome.AlreadyApplied))
        {
            return result.Unanswered ? result with { UnansweredSide = side } : result;
        }

        try
        {
            await WaitForReplicaAsync(wait, side, records.Effect.Data, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex)
        {
            // The effect has landed, so the caller's cancellation during the wait leaves an unknown outcome, as in the proof.
            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ex.Message);
        }

        return await ProveAsync(group, logical, side, local, records.Effect, expected.Id, token, result, cancellationToken).ConfigureAwait(false);
    }

    // WIT and CHK of a landed effect: success only once the peer holds the token and this side still does.
    private async Task<CheckedMoveResult> ProveAsync(
        string group, string logical, RecordSide side, MoveScripts local, CheckedMoveKeys effect, string id, string token, CheckedMoveResult applied, CancellationToken cancellationToken)
    {
        var other = Other(side);
        var peer = placement.Names(other).WitnessRecords(other, group, logical);
        var asked = other;
        try
        {
            if (!await scripts(other).WriteWitnessAsync(peer.Effect.Control, peer.PeerWitnesses, id, [token], Index(group, logical, other, peer.PeerDigest)).WaitAsync(cancellationToken).ConfigureAwait(false))
            {
                return new CheckedMoveResult(CheckedMoveOutcome.Unknown, "The peer witness could not be verified.");
            }

            asked = side;
            var present = await local.CheckWitnessTokenAsync(effect.Control, effect.Tokens, id, token).WaitAsync(cancellationToken).ConfigureAwait(false);
            if (present == true)
            {
                return applied;
            }

            if (present == false)
            {
                reportRolled?.Invoke(group, logical, side);
            }

            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, "The local effect token could not be verified.");
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or OperationCanceledException)
        {
            // The local effect has landed and its index entry with it, so a cancellation here is an unknown outcome, not a refusal.
            var unanswered = ex is RedisConnectionException or TimeoutException;
            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ex.Message) { UnansweredSide = unanswered ? asked : null };
        }
    }

    private async Task<RedisValue> ConfirmReadAsync(
        string group,
        string logical,
        InstanceWitnessKeys src,
        InstanceWitnessKeys dst,
        StateRecord adopted,
        (WitnessSample Src, WitnessSample Dst) pair,
        CancellationToken cancellationToken)
    {
        const int maxConfirmations = 3;
        var id = adopted.Id;
        var reverse = adopted.Direction == MoverPasses.Reverse;
        var (source, destination) = pair;
        var sourceRolled = false;
        var destinationRolled = false;
        for (var remaining = maxConfirmations; remaining >= 0; remaining--)
        {
            var retrySrc = !sourceRolled && !source.Covers(destination);
            var retryDst = !destinationRolled && !destination.Covers(source);
            if (!retrySrc && !retryDst)
            {
                return SelectValue(source, destination, sourceRolled, destinationRolled, reverse);
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (remaining == 0)
            {
                break;
            }

            if (await ConfirmPairAsync(src, dst, id, source, destination, retrySrc, retryDst, cancellationToken).ConfigureAwait(false) is not { } latest)
            {
                return RedisValue.Null;
            }

            var (latestSrc, latestDst) = latest;
            // Confirm against the evidence that preceded this request. A confirmation may reveal newer peer evidence.
            sourceRolled |= retrySrc && !ReportValidity(group, logical, RecordSide.Src, latestSrc, destination);
            destinationRolled |= retryDst && !ReportValidity(group, logical, RecordSide.Dst, latestDst, source);
            (source, destination) = (latestSrc, latestDst);
        }

        return RedisValue.Null;
    }

    private async Task<(WitnessSample Src, WitnessSample Dst)?> ConfirmPairAsync(
        InstanceWitnessKeys src, InstanceWitnessKeys dst, string id, WitnessSample source, WitnessSample destination, bool retrySrc, bool retryDst, CancellationToken cancellationToken)
    {
        var srcRead = retrySrc ? ConfirmSampleAsync(RecordSide.Src, src, id, cancellationToken, readData: true) : Task.FromResult<WitnessSample?>(source);
        var dstRead = retryDst ? ConfirmSampleAsync(RecordSide.Dst, dst, id, cancellationToken, readData: true) : Task.FromResult<WitnessSample?>(destination);
        await Task.WhenAll(srcRead, dstRead).ConfigureAwait(false);
        return await srcRead.ConfigureAwait(false) is { } latestSrc && await dstRead.ConfigureAwait(false) is { } latestDst
            ? (latestSrc, latestDst)
            : null;
    }

    private WitnessIndex Index(string group, string logical, RecordSide side, RedisKey? digest)
    {
        var names = placement.Names(side);
        return new WitnessIndex(names.WitnessIndex(group, names.SlotOfContractKey(logical)), logical, digest);
    }

    private async Task<bool> SettleDirectionAsync(string group, InstanceKeyRecords peer, RecordSide side, string id, string logical, WitnessSets live, CancellationToken cancellationToken)
    {
        if (live.Tokens.Length == 0)
        {
            return true;
        }

        try
        {
            return await scripts(side).WriteWitnessAsync(peer.Effect.Control, peer.PeerWitnesses, id, live.Tokens, Index(group, logical, side, peer.PeerDigest)).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            return false;
        }
    }

    private bool ReportValidity(string group, string logical, RecordSide side, WitnessSample local, WitnessSample peer)
    {
        var valid = local.Covers(peer);
        if (!valid)
        {
            reportRolled?.Invoke(group, logical, side);
        }

        return valid;
    }

    private async Task<WitnessSample?> ConfirmSampleAsync(
        RecordSide side, InstanceWitnessKeys keys, string id, CancellationToken cancellationToken, bool readData = false, bool full = true)
    {
        try
        {
            return await scripts(side).SampleWitnessAsync(keys, id, readData, full).WaitAsync(cancellationToken).ConfigureAwait(false) is { } confirmed && confirmed.Id == id
                ? confirmed
                : null;
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            return null;
        }
    }

    // A read first compares sizes and digests, which prove that both copies cover each other when their evidence is equal; only a disagreement fetches the member sets.
    private async Task<(WitnessSample Src, WitnessSample Dst)?> SampleForReadAsync(InstanceWitnessKeys src, InstanceWitnessKeys dst, string id, CancellationToken cancellationToken)
    {
        var summary = await SamplePairAsync(src, dst, id, cancellationToken, readData: true, full: false).ConfigureAwait(false);
        return summary is { } pair && pair.Src.Covers(pair.Dst) && pair.Dst.Covers(pair.Src)
            ? summary
            : await SamplePairAsync(src, dst, id, cancellationToken, readData: true).ConfigureAwait(false);
    }

    private async Task<(WitnessSample Src, WitnessSample Dst)?> SamplePairAsync(
        InstanceWitnessKeys src, InstanceWitnessKeys dst, string id, CancellationToken cancellationToken, bool readData = false, bool full = true)
    {
        var source = ConfirmSampleAsync(RecordSide.Src, src, id, cancellationToken, readData, full);
        var destination = ConfirmSampleAsync(RecordSide.Dst, dst, id, cancellationToken, readData, full);
        await Task.WhenAll(source, destination).ConfigureAwait(false);
        return await source.ConfigureAwait(false) is { } l && await destination.ConfigureAwait(false) is { } n ? (l, n) : null;
    }
}
