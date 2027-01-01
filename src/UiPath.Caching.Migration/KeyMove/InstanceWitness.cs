namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Witness-backed effects and reads for an instance move's two-copy states.</summary>
internal sealed partial class InstanceWitness(
    MovePlacement placement,
    Func<RecordSide, MoveScripts> scripts,
    IGenerationSource generations,
    TimeProvider time,
    Action<string, string, RecordSide>? reportRolled = null,
    int dedupeLimit = InstanceWitness.DefaultDedupeLimit,
    ILogger? logger = null)
{
    internal const string ReplicaUnconfirmed = "replica_unconfirmed";
    internal const string ReplicaUnconfirmedRefused = "replica_unconfirmed_refused";
    private const string PeerWitnessUnverified = "The peer witness could not be verified.";
    private const string LocalTokenUnverified = "The local effect token could not be verified.";

    /// <summary>A WIT or CHK reply other than success: a fence, a newer identity, a full witness set or a watched abort leaves the write unknown with its contract intact; any other reply loses the contract.</summary>
    internal static CheckedMoveResult Unverified(long code, string reason) => code switch
    {
        MoveScripts.ExitFenced => new CheckedMoveResult(CheckedMoveOutcome.Unknown, InstanceWriteResult.ExitFenced),
        MoveScripts.IdentityMismatch => new CheckedMoveResult(CheckedMoveOutcome.Unknown, InstanceWriteResult.IdentityChanged),
        MoveScripts.WitnessesFull => new CheckedMoveResult(CheckedMoveOutcome.Unknown, CheckedMoveResult.TokenCapacity),
        MoveScripts.WatchAborted => new CheckedMoveResult(CheckedMoveOutcome.Unknown, reason),
        _ => new CheckedMoveResult(CheckedMoveOutcome.Unknown, reason) { LostContract = true },
    };

    // A transaction the server discarded hides its cause, so a write sent alone to the same primary tells a refusal to serve from a client error.
    internal static async Task<bool> LeavesSideUnansweredAsync(Exception exception, MoveScripts at, RedisKey near, CancellationToken cancellationToken, bool memoryBound = true)
    {
        if (InstanceSourceBreaker.LeavesSideUnanswered(exception))
        {
            return true;
        }

        if (!MoveScripts.QueueAborted(exception))
        {
            return false;
        }

        try
        {
            return await at.WriteLeavesSideUnansweredAsync(near, memoryBound).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    internal InstanceWitnessKeys Keys(string group, string logical, RecordSide side)
    {
        var names = placement.Names(side);
        var checkpointSlots = side == RecordSide.Src && names.NeedsContractSlotIndex ? names : placement.Names(RecordSide.Dst);
        return new InstanceWitnessKeys(names.WitnessRecords(side, group, logical), CheckpointRecords(group, checkpointSlots.SlotOfContractKey(logical), side));
    }

    /// <summary>Applies a checked string effect and proves its token on the two primaries before returning success; a retry with the same operation id resumes it.</summary>
    /// <remarks>
    /// The writer seam of the two-copy states. A forward writer built on it must keep the writer rule that <see cref="PromoteAsync(string, string, StateRecord, InstancePromotionOptions, CancellationToken)"/> relies on:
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
    internal async Task<RedisValue> ReadAsync(string group, string logical, StateRecord adopted, CancellationToken cancellationToken) =>
        await TryReadAsync(group, logical, adopted, null, cancellationToken).ConfigureAwait(false) ?? RedisValue.Null;

    /// <summary>As <see cref="ReadAsync"/>, but null when a side did not answer, or answered under another identity, so no value can be told from a miss.</summary>
    /// <param name="failures">Told which side did not answer.</param>
    internal async Task<RedisValue?> TryReadAsync(
        string group, string logical, StateRecord adopted, WitnessReadFailures? failures, CancellationToken cancellationToken, WitnessData data = WitnessData.Value)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrEmpty(logical);
        if (!adopted.Durable)
        {
            return null;
        }

        ArgumentException.ThrowIfNullOrEmpty(adopted.Id);
        var src = Keys(group, logical, RecordSide.Src);
        var dst = Keys(group, logical, RecordSide.Dst);
        return await SampleForReadAsync(src, dst, adopted.Id, data, failures, cancellationToken).ConfigureAwait(false) is { } pair
            ? await ConfirmReadAsync(new ReadScope(group, logical, data, failures), src, dst, adopted, pair, cancellationToken).ConfigureAwait(false)
            : null;
    }

    /// <summary>The connection the scripts of a side send on.</summary>
    internal IConnectionMultiplexer ConnectionOf(RecordSide side) => scripts(side).Multiplexer;

    /// <summary>Settles one key in the leader's reconciliation pass, with a final proof in both directions.</summary>
    /// <remarks>Writes the sampled tokens back as peer witnesses, so it must not run beside writes of the key: a compaction that retired them would be undone, and a lasting false rollback follows.</remarks>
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

        if (!holdsLease())
        {
            return false;
        }

        var settleDst = pair.Src.Key.Tokens.Length == pair.Dst.Key.PeerWitnesses.Length
            ? Task.FromResult(true)
            : SettleDirectionAsync(group, dst.Key, RecordSide.Dst, id, logical, pair.Src.Key, cancellationToken);
        var settleSrc = pair.Dst.Key.Tokens.Length == pair.Src.Key.PeerWitnesses.Length
            ? Task.FromResult(true)
            : SettleDirectionAsync(group, src.Key, RecordSide.Src, id, logical, pair.Dst.Key, cancellationToken);
        await Task.WhenAll(settleDst, settleSrc).ConfigureAwait(false);
        if (!await settleDst.ConfigureAwait(false) || !await settleSrc.ConfigureAwait(false) || !holdsLease())
        {
            return false;
        }

        return await SamplePairAsync(src, dst, id, cancellationToken).ConfigureAwait(false) is { } final &&
            final.Src.Covers(final.Dst) && final.Dst.Covers(final.Src) &&
            final.Src.Key.Tokens.Length == final.Dst.Key.PeerWitnesses.Length &&
            final.Dst.Key.Tokens.Length == final.Src.Key.PeerWitnesses.Length;
    }

    // Whether the replica wait confirmed the effect; true with no wait. A failure of the hook, its own cancellation included, is not a confirmation; only the caller's cancellation throws.
    private static async Task<bool> WaitForReplicaAsync(IReplicaWait? wait, RecordSide side, RedisKey data, long mark, CancellationToken cancellationToken)
    {
        if (wait is null)
        {
            return true;
        }

        try
        {
            return await wait.ConfirmAsync(side, data, mark, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            return false;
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

    // Both samples cover each other here, unless a side is rolled. A copy that is there but hidden, as a stale source copy is, leaves no evidence.
    private static void NoteMiss(WitnessReadFailures? told, StateRecord adopted, (WitnessSample Src, WitnessSample Dst) pair, bool rolled)
    {
        if (told is not null && !rolled && MissEvidence(adopted, pair.Src, pair.Dst) is { } evidence)
        {
            told.Evidence = evidence;
        }
    }

    private static FillEvidence? MissEvidence(StateRecord adopted, WitnessSample source, WitnessSample destination)
    {
        if (!source.Value.IsNull || !destination.Value.IsNull || InstanceWritePrograms.FillSide(adopted) is not { } side)
        {
            return null;
        }

        return side == RecordSide.Src
            ? FillEvidence.Of(adopted.Id, side, source, destination)
            : FillEvidence.Of(adopted.Id, side, destination, source);
    }

    private static string WitnessTokenPrefix(string id) => id + "/";

    private static RecordSide Other(RecordSide side) => side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;

    private static EvidenceRoom? RoomOf(InstanceKeyRecords records, EffectRoom room) => room switch
    {
        EffectRoom.Take => new EvidenceRoom(records.Proven, null),
        EffectRoom.TakeAndWitness => new EvidenceRoom(records.Proven, records.PeerWitnesses),
        _ => null,
    };

    private static RedisValue[] Missing(RedisValue[] witnessed, RedisValue[] tokens) => [.. witnessed.Except(tokens)];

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
        IReplicaWait? wait,
        CancellationToken cancellationToken,
        Func<bool>? abandons = null,
        CheckedBump? bump = null,
        bool proves = false,
        EffectRoom room = EffectRoom.Asked,
        InstanceHashEffect? hash = null)
    {
        var records = placement.Names(side).WitnessRecords(side, group, logical);
        var local = scripts(side);
        Func<bool>? owned = abandons is null ? null : () => !abandons();
        var mark = wait?.Mark(side) ?? 0;
        var index = Index(group, logical, side, records.TokenDigest) with { Room = RoomOf(records, room) };
        var result = await local.PersistentCheckedEffectAsync(records.Effect, expected, value, lifetime, token, index, time, cancellationToken, owned, bump, hash)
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
            // An effect the replica wait did not confirm ends unknown, with no witness, so it is never acknowledged.
            if (!await WaitForReplicaAsync(wait, side, records.Effect.Data, mark, cancellationToken).ConfigureAwait(false))
            {
                return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ReplicaUnconfirmed) { Taken = result.Taken };
            }
        }
        catch (OperationCanceledException ex)
        {
            // The effect has landed, so the caller's cancellation during the wait leaves an unknown outcome, as in the proof and the publish.
            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ex.Message) { Taken = result.Taken };
        }

        var proven = await ProveAsync(group, logical, side, local, proves ? records : records with { Proven = default }, expected.Id, token, result, cancellationToken).ConfigureAwait(false);
        return result.Taken is null ? proven : proven with { Taken = result.Taken };
    }

    // WIT and CHK of a landed effect: success only once the peer holds the token and this side still does.
    private async Task<CheckedMoveResult> ProveAsync(
        string group, string logical, RecordSide side, MoveScripts local, InstanceKeyRecords records, string id, string token, CheckedMoveResult applied, CancellationToken cancellationToken)
    {
        var effect = records.Effect;
        var other = Other(side);
        var peer = placement.Names(other).WitnessRecords(other, group, logical);
        var asked = other;
        try
        {
            var witness = await scripts(other).WriteWitnessResultAsync(peer.Effect.Control, peer.PeerWitnesses, id, [token], Index(group, logical, other, peer.PeerDigest))
                .WaitAsync(cancellationToken).ConfigureAwait(false);
            if (witness == MoveScripts.WitnessesFull)
            {
                KeyMoveTelemetry.CountCheckedBusy(group, other, CheckedMoveResult.TokenCapacity);
            }

            if (witness != MoveScripts.Written)
            {
                return Unverified(witness, PeerWitnessUnverified);
            }

            asked = side;
            var present = await local.CheckWitnessTokenResultAsync(effect.Control, effect.Tokens, id, token, records.Proven).WaitAsync(cancellationToken).ConfigureAwait(false);
            if (present == MoveScripts.Written)
            {
                return applied;
            }

            if (present == MoveScripts.ExpectationFailed)
            {
                reportRolled?.Invoke(group, logical, side);
            }

            return Unverified(present, LocalTokenUnverified);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or OperationCanceledException)
        {
            // The local effect has landed and its index entry with it, so a cancellation here is an unknown outcome, not a refusal.
            var (at, near) = asked == side ? (local, effect.Control) : (scripts(other), peer.Effect.Control);
            var unanswered = await LeavesSideUnansweredAsync(ex, at, near, cancellationToken).ConfigureAwait(false);
            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ex.Message) { UnansweredSide = unanswered ? asked : null };
        }
    }

    private async Task<RedisValue?> ConfirmReadAsync(
        ReadScope scope, InstanceWitnessKeys src, InstanceWitnessKeys dst, StateRecord adopted, (WitnessSample Src, WitnessSample Dst) pair, CancellationToken cancellationToken)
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
                NoteMiss(scope.Failures, adopted, (source, destination), sourceRolled || destinationRolled);
                return SelectValue(source, destination, sourceRolled, destinationRolled, reverse);
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (remaining == 0)
            {
                break;
            }

            if (await ConfirmPairAsync(scope, src, dst, id, (source, destination), (retrySrc, retryDst), cancellationToken).ConfigureAwait(false) is not { } latest)
            {
                return null;
            }

            // Confirm against the evidence that preceded this request. A confirmation may reveal newer peer evidence.
            if (await RolledPairAsync(scope, id, (retrySrc, retryDst), (source, destination), latest, cancellationToken).ConfigureAwait(false) is not { } rolled)
            {
                return null;
            }

            sourceRolled |= rolled.Source;
            destinationRolled |= rolled.Destination;
            (source, destination) = (rolled.Src, rolled.Dst);
        }

        return RedisValue.Null;
    }

    private async Task<(WitnessSample Src, WitnessSample Dst)?> ConfirmPairAsync(
        ReadScope scope, InstanceWitnessKeys src, InstanceWitnessKeys dst, string id, (WitnessSample Src, WitnessSample Dst) before, (bool Src, bool Dst) retry, CancellationToken cancellationToken)
    {
        var srcRead = retry.Src ? ConfirmSampleAsync(RecordSide.Src, src, id, cancellationToken, scope.Data, failures: scope.Failures) : Task.FromResult<WitnessSample?>(before.Src);
        var dstRead = retry.Dst ? ConfirmSampleAsync(RecordSide.Dst, dst, id, cancellationToken, scope.Data, failures: scope.Failures) : Task.FromResult<WitnessSample?>(before.Dst);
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

    // The verdicts of one confirmation round, and the newest sample of each side for the next one: a peer read after a side's tokens replaces
    // the older peer, so a peer sampled before a retire is not compared again. A side is rolled only when the tokens its peer witnessed are still
    // missing and still witnessed, null when a read failed.
    private async Task<(bool Source, bool Destination, WitnessSample Src, WitnessSample Dst)?> RolledPairAsync(
        ReadScope scope, string id, (bool Src, bool Dst) retry, (WitnessSample Src, WitnessSample Dst) before, (WitnessSample Src, WitnessSample Dst) latest, CancellationToken cancellationToken)
    {
        var (sourceRolled, destinationRolled, src, dst) = (false, false, latest.Src, latest.Dst);
        if (retry.Src)
        {
            if (await RolledAsync(scope, RecordSide.Src, latest.Src, before.Dst, id, cancellationToken).ConfigureAwait(false) is not { } verdict)
            {
                return null;
            }

            (sourceRolled, dst) = (verdict.Rolled, verdict.Peer ?? dst);
        }

        if (retry.Dst)
        {
            if (await RolledAsync(scope, RecordSide.Dst, latest.Dst, before.Src, id, cancellationToken).ConfigureAwait(false) is not { } verdict)
            {
                return null;
            }

            (destinationRolled, src) = (verdict.Rolled, verdict.Peer ?? src);
        }

        return (sourceRolled, destinationRolled, src, dst);
    }

    // Whether a side that was just sampled lacks what its peer witnessed before: a miss of a retired or fresh token is a healthy side.
    // The peer is read again after the tokens, with its value, and only a token it still witnesses is rolled; true is reported, null when a read failed.
    private async Task<RollVerdict?> RolledAsync(ReadScope scope, RecordSide side, WitnessSample local, WitnessSample peer, string id, CancellationToken cancellationToken)
    {
        if (local.Covers(peer))
        {
            return new RollVerdict(false, null);
        }

        if (local.Checkpoints.Covers(peer.Checkpoints))
        {
            var suspects = Missing(peer.Key.PeerWitnesses, local.Key.Tokens);
            if (suspects.Length == 0)
            {
                return new RollVerdict(false, null);
            }

            var other = Other(side);
            if (await ConfirmSampleAsync(other, Keys(scope.Group, scope.Logical, other), id, cancellationToken, scope.Data, failures: scope.Failures).ConfigureAwait(false) is not { } after)
            {
                return null;
            }

            if (!suspects.Intersect(after.Key.PeerWitnesses).Any())
            {
                return new RollVerdict(false, after);
            }
        }

        reportRolled?.Invoke(scope.Group, scope.Logical, side);
        return new RollVerdict(true, null);
    }

    // The suspects that the tokens of a side lack in a new read and that its peer still witnesses in a read after it, in turn: a retired token leaves the
    // peer's witnesses before the side's tokens, so it is gone from both, and a fresh one is in the tokens. Null when a read failed.
    private async Task<RedisValue[]?> ConfirmRolledAsync(string group, string logical, RecordSide side, RedisValue[] suspects, string id, CancellationToken cancellationToken)
    {
        if (suspects.Length == 0)
        {
            return suspects;
        }

        if (await ConfirmSampleAsync(side, Keys(group, logical, side), id, cancellationToken).ConfigureAwait(false) is not { } own)
        {
            return null;
        }

        return await StillWitnessedAsync(group, logical, side, Missing(suspects, own.Key.Tokens), id, cancellationToken).ConfigureAwait(false);
    }

    private async Task<RedisValue[]?> StillWitnessedAsync(string group, string logical, RecordSide side, RedisValue[] suspects, string id, CancellationToken cancellationToken)
    {
        if (suspects.Length == 0)
        {
            return suspects;
        }

        var other = Other(side);
        return await ConfirmSampleAsync(other, Keys(group, logical, other), id, cancellationToken).ConfigureAwait(false) is { } witnessed
            ? [.. suspects.Intersect(witnessed.Key.PeerWitnesses)]
            : null;
    }

    private async Task<WitnessSample?> ConfirmSampleAsync(
        RecordSide side, InstanceWitnessKeys keys, string id, CancellationToken cancellationToken, WitnessData data = WitnessData.None, bool full = true, WitnessReadFailures? failures = null)
    {
        try
        {
            if (await scripts(side).SampleWitnessAsync(keys, id, data, full).WaitAsync(cancellationToken).ConfigureAwait(false) is { } confirmed && confirmed.Id == id)
            {
                return confirmed;
            }

            failures?.Moved();
            return null;
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            failures?.Unanswered(side, ex);
            return null;
        }
    }

    // A read first compares sizes and digests, which prove that both copies cover each other when their evidence is equal; only a disagreement fetches the member sets.
    private async Task<(WitnessSample Src, WitnessSample Dst)?> SampleForReadAsync(
        InstanceWitnessKeys src, InstanceWitnessKeys dst, string id, WitnessData data, WitnessReadFailures? failures, CancellationToken cancellationToken)
    {
        var summary = await SamplePairAsync(src, dst, id, cancellationToken, data, full: false, failures).ConfigureAwait(false);
        return summary is { } pair && pair.Src.Covers(pair.Dst) && pair.Dst.Covers(pair.Src)
            ? summary
            : await SamplePairAsync(src, dst, id, cancellationToken, data, failures: failures).ConfigureAwait(false);
    }

    private async Task<(WitnessSample Src, WitnessSample Dst)?> SamplePairAsync(
        InstanceWitnessKeys src, InstanceWitnessKeys dst, string id, CancellationToken cancellationToken, WitnessData data = WitnessData.None, bool full = true, WitnessReadFailures? failures = null)
    {
        var source = ConfirmSampleAsync(RecordSide.Src, src, id, cancellationToken, data, full, failures);
        var destination = ConfirmSampleAsync(RecordSide.Dst, dst, id, cancellationToken, data, full, failures);
        await Task.WhenAll(source, destination).ConfigureAwait(false);
        return await source.ConfigureAwait(false) is { } l && await destination.ConfigureAwait(false) is { } n ? (l, n) : null;
    }

    // A roll verdict, and the peer sample read after the side when one was.
    private readonly record struct RollVerdict(bool Rolled, WitnessSample? Peer);

    // The key a read confirms, what it reads of the data key, and where it notes the sides that did not answer.
    private readonly record struct ReadScope(string Group, string Logical, WitnessData Data, WitnessReadFailures? Failures);
}
