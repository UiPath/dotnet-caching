using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceWitness
{
    /// <summary>
    /// Moves one key between the two copies of the copying state: from the source L to N forward, from N back to L in reverse. CAP takes the target fence,
    /// SNAP reads the source value with its tokens, VCHK compares them with the witness the target holds, PUB publishes, EXIST confirms the target and CMPDEL
    /// deletes the source copy. Each effect is witnessed on the peer and checked on its own side before the next step.
    /// </summary>
    /// <remarks>A forward capture that finds a marker runs the writer's cleanup instead and publishes nothing.</remarks>
    internal async Task<InstancePromotionOutcome> PromoteAsync(string group, string logical, StateRecord adopted, InstancePromotionOptions options, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentNullException.ThrowIfNull(options);
        if (!adopted.Durable || adopted.State != KeyMoveStates.Copying)
        {
            return InstancePromotionOutcome.Refused;
        }

        if (IsHeld(adopted))
        {
            return InstancePromotionOutcome.Held;
        }

        var reverse = adopted.Direction == MoverPasses.Reverse;
        var unit = new PromotionUnit(group, logical, adopted.Id, reverse, options, options.Changes?.Current ?? 0, time.GetTimestamp());
        try
        {
            return await PromoteCoreAsync(unit, cancellationToken).ConfigureAwait(false);
        }
        catch (OwnershipLostException)
        {
            return InstancePromotionOutcome.Abandoned;
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            return InstancePromotionOutcome.Unknown;
        }
    }

    /// <summary>The writer's cleanup of a marker (TCH, CLEAN1 through the source, WIT, CHK, CLEAN2), for a promoter or the sweeper of the forward two-copy states.</summary>
    /// <param name="changes">Connection changes on either instance; a change after this call starts ends the cleanup before CLEAN1.</param>
    internal async Task<InstancePromotionOutcome> CleanMarkerAsync(
        string group, string logical, StateRecord adopted, RedisValue marker, ConnectionChanges? changes, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        if (!adopted.Durable || adopted.Direction == MoverPasses.Reverse || adopted.State is not (KeyMoveStates.Copying or KeyMoveStates.Copied) || marker.IsNull)
        {
            return InstancePromotionOutcome.Refused;
        }

        if (IsHeld(adopted))
        {
            return InstancePromotionOutcome.Held;
        }

        try
        {
            var mark = changes?.Current ?? 0;
            return await CleanMarkerCoreAsync(group, logical, adopted.Id, marker, () => changes is not null && changes.ChangedSince(mark), cancellationToken).ConfigureAwait(false);
        }
        catch (OwnershipLostException)
        {
            return InstancePromotionOutcome.Abandoned;
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            return InstancePromotionOutcome.Unknown;
        }
    }

    private static InstancePromotionOutcome AfterCheckedStep(CheckedMoveOutcome outcome, InstancePromotionOutcome applied, InstancePromotionOutcome refused) => outcome switch
    {
        CheckedMoveOutcome.Applied or CheckedMoveOutcome.AlreadyApplied => applied,
        CheckedMoveOutcome.Refused => refused,
        CheckedMoveOutcome.Busy => InstancePromotionOutcome.Busy,
        _ => InstancePromotionOutcome.Unknown,
    };

    private static InstancePromotionOutcome? AfterPublish(long code) => code switch
    {
        MoveScripts.Published or MoveScripts.DestinationExists => null,
        MoveScripts.FenceMoved => InstancePromotionOutcome.FenceMoved,
        MoveScripts.PastDeadline => InstancePromotionOutcome.Expired,
        MoveScripts.RecordFull => InstancePromotionOutcome.Busy,
        MoveScripts.ExpiryUnsupported => InstancePromotionOutcome.Refused,
        _ => InstancePromotionOutcome.Refused,
    };

    private static bool IsHeld(StateRecord state) => state.HoldOp.Length != 0 || state.HoldAuto.Length != 0;

    private static string PromotionToken(string id) => WitnessTokenPrefix(id) + MoveScripts.NewNonce();

    private static bool Abandons(PromotionUnit unit) => unit.Options.Changes is { } changes && changes.ChangedSince(unit.Mark);

    private async Task<InstancePromotionOutcome> PromoteCoreAsync(PromotionUnit unit, CancellationToken cancellationToken)
    {
        var target = Keys(unit.Group, unit.Logical, unit.Target);
        var capture = await scripts(unit.Target).InstanceCaptureAsync(target.Key.Effect, unit.Id, MoveScripts.NewNonce(), unit.Options.FenceTtlMilliseconds, checkMarker: !unit.Reverse)
            .WaitAsync(cancellationToken).ConfigureAwait(false);
        if (capture.Code == MoveScripts.LiveSupersession)
        {
            return await CleanMarkerCoreAsync(unit.Group, unit.Logical, unit.Id, capture.Marker, () => Abandons(unit), cancellationToken).ConfigureAwait(false);
        }

        if (capture.Code != 0)
        {
            return InstancePromotionOutcome.Refused;
        }

        var source = Keys(unit.Group, unit.Logical, unit.Source);
        var snapshot = await scripts(unit.Source).InstanceSnapshotAsync(source, unit.Id, InstanceRead.Snapshot).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (await CheckSnapshotAsync(unit, target, snapshot, cancellationToken).ConfigureAwait(false) is { } stop)
        {
            return stop;
        }

        var snap = snapshot.GetValueOrDefault();
        if (await PublishAsync(unit, target, capture, snap, cancellationToken).ConfigureAwait(false) is { } unpublished)
        {
            return unpublished;
        }

        if (!await scripts(unit.Target).ExistsAsync(target.Key.Effect.Data).WaitAsync(cancellationToken).ConfigureAwait(false))
        {
            return InstancePromotionOutcome.TargetGone;
        }

        if (await HeldAsync(unit.Group, cancellationToken).ConfigureAwait(false))
        {
            return InstancePromotionOutcome.Held;
        }

        // CMPDEL: the source copy goes only while it still holds the snapshot, its fence and its marker, and only while no connection changed since CAP.
        var expected = new CheckedMoveExpectation(unit.Id, snap.Fence, snap.Value, snap.Marker);
        var deleted = await CheckedStepAsync(
            unit.Group, unit.Logical, unit.Source, expected, RedisValue.Null, MoveScripts.NoExpiry, PromotionToken(unit.Id), unit.Options.ReplicaWait, cancellationToken, () => Abandons(unit))
            .ConfigureAwait(false);
        return AfterCheckedStep(deleted.Outcome, InstancePromotionOutcome.Moved, InstancePromotionOutcome.SourceChanged);
    }

    // SNAP's own end, then VCHK: the second command reads the target's tokens and its witness of the source. The source tokens must cover that witness,
    // and the target tokens must cover the source's witness of the target, so a target that lost a proven publish never takes the only copy.
    private async Task<InstancePromotionOutcome?> CheckSnapshotAsync(PromotionUnit unit, InstanceWitnessKeys target, InstanceSnapshot? snapshot, CancellationToken cancellationToken)
    {
        if (snapshot is not { } snap)
        {
            return InstancePromotionOutcome.Refused;
        }

        if (time.GetElapsedTime(unit.Started) > unit.Options.CaptureToSnapshotMax)
        {
            return InstancePromotionOutcome.Abandoned;
        }

        if (snap.Value.IsNull)
        {
            return InstancePromotionOutcome.SourceAbsent;
        }

        if (snap.Life is not (MoveScripts.NoExpiry or >= 1))
        {
            return InstancePromotionOutcome.Expired;
        }

        if (await scripts(unit.Target).SampleWitnessAsync(target, unit.Id, readData: false).WaitAsync(cancellationToken).ConfigureAwait(false) is not { } peer)
        {
            return InstancePromotionOutcome.Refused;
        }

        if (!snap.Sample.Covers(peer))
        {
            return await SourceMissAsync(unit, peer, cancellationToken).ConfigureAwait(false);
        }

        if (!peer.Covers(snap.Sample))
        {
            reportRolled?.Invoke(unit.Group, unit.Logical, unit.Target);
            return InstancePromotionOutcome.TargetRolled;
        }

        return null;
    }

    // A source effect witnessed between SNAP and VCHK is a miss of a healthy source. Its tokens now cover the witness, so the unit ends without a report.
    private async Task<InstancePromotionOutcome> SourceMissAsync(PromotionUnit unit, WitnessSample peer, CancellationToken cancellationToken)
    {
        var source = Keys(unit.Group, unit.Logical, unit.Source);
        if (await scripts(unit.Source).InstanceSnapshotAsync(source, unit.Id, InstanceRead.Tokens).WaitAsync(cancellationToken).ConfigureAwait(false) is not { } again)
        {
            return InstancePromotionOutcome.Refused;
        }

        if (again.Sample.Covers(peer))
        {
            return InstancePromotionOutcome.SourceChanged;
        }

        reportRolled?.Invoke(unit.Group, unit.Logical, unit.Source);
        return InstancePromotionOutcome.SourceRolled;
    }

    // PUB, the optional replica wait, WIT and CHK. Null goes on to EXIST: after a proven publish, or when an absent-only publish found the target present.
    private async Task<InstancePromotionOutcome?> PublishAsync(PromotionUnit unit, InstanceWitnessKeys target, InstanceCapture capture, InstanceSnapshot snapshot, CancellationToken cancellationToken)
    {
        if (Abandons(unit))
        {
            return InstancePromotionOutcome.Abandoned;
        }

        var effect = target.Key.Effect;
        var local = scripts(unit.Target);
        var token = PromotionToken(unit.Id);
        var publication = new InstancePublication(capture.Fence, snapshot.Value, snapshot.Life, capture.CapturedAt, !unit.Reverse, MoveScripts.NewNonce(), unit.Options.FenceTtlMilliseconds, token);
        var code = await local.InstancePublishAsync(effect, unit.Id, publication, Index(unit.Group, unit.Logical, unit.Target, target.Key.TokenDigest), () => !Abandons(unit))
            .WaitAsync(cancellationToken).ConfigureAwait(false);
        if (code != MoveScripts.Published)
        {
            return AfterPublish(code);
        }

        await WaitForReplicaAsync(unit.Options.ReplicaWait, unit.Target, effect.Data, cancellationToken).ConfigureAwait(false);
        var proven = await ProveAsync(unit.Group, unit.Logical, unit.Target, local, effect, unit.Id, token, new CheckedMoveResult(CheckedMoveOutcome.Applied), cancellationToken).ConfigureAwait(false);
        return proven.Outcome == CheckedMoveOutcome.Applied ? null : InstancePromotionOutcome.Unknown;
    }

    // TCH on the destination, CLEAN1 through the source with its control check, WIT and CHK, then CLEAN2. The destination plane never deletes L.
    private async Task<InstancePromotionOutcome> CleanMarkerCoreAsync(string group, string logical, string id, RedisValue marker, Func<bool> abandons, CancellationToken cancellationToken)
    {
        var destination = Keys(group, logical, RecordSide.Dst);
        if (await scripts(RecordSide.Dst).InstanceSnapshotAsync(destination, id, InstanceRead.Presence | InstanceRead.Marker).WaitAsync(cancellationToken).ConfigureAwait(false) is not { } held)
        {
            return InstancePromotionOutcome.Refused;
        }

        if (held.Value.IsNull || held.Marker != marker)
        {
            return InstancePromotionOutcome.MarkerKept;
        }

        if (await scripts(RecordSide.Src).InstanceSnapshotAsync(Keys(group, logical, RecordSide.Src), id, InstanceRead.Value | InstanceRead.Fence | InstanceRead.Marker)
            .WaitAsync(cancellationToken).ConfigureAwait(false) is not { } old)
        {
            return InstancePromotionOutcome.Refused;
        }

        if (await HeldAsync(group, cancellationToken).ConfigureAwait(false))
        {
            return InstancePromotionOutcome.Held;
        }

        // CLEAN1 checks for a connection change before the script and before each watched attempt.
        var expected = new CheckedMoveExpectation(id, old.Fence, old.Value, old.Marker);
        var deleted = await CheckedStepAsync(group, logical, RecordSide.Src, expected, RedisValue.Null, MoveScripts.NoExpiry, PromotionToken(id), null, cancellationToken, abandons)
            .ConfigureAwait(false);
        if (deleted.Outcome is not (CheckedMoveOutcome.Applied or CheckedMoveOutcome.AlreadyApplied))
        {
            return AfterCheckedStep(deleted.Outcome, InstancePromotionOutcome.MarkerCleaned, InstancePromotionOutcome.Refused);
        }

        // A connection change seen during the proof of CLEAN1 leaves the marker to a later cleanup under a new capture.
        if (abandons())
        {
            return InstancePromotionOutcome.Abandoned;
        }

        var effect = destination.Key.Effect;
        var cleared = await scripts(RecordSide.Dst).InstanceUnmarkAsync(effect.Control, effect.Marker, id, marker).WaitAsync(cancellationToken).ConfigureAwait(false);
        return cleared switch
        {
            MoveScripts.Written => InstancePromotionOutcome.MarkerCleaned,
            MoveScripts.IdentityMismatch => InstancePromotionOutcome.Refused,
            _ => InstancePromotionOutcome.MarkerReplaced,
        };
    }

    // A hold placed after this read and before the delete is not seen: the model gates only the start of a unit, and this read narrows the window.
    private Task<bool> HeldAsync(string group, CancellationToken cancellationToken) =>
        scripts(RecordSide.Dst).StateHeldAsync(placement.State(group).Key).WaitAsync(cancellationToken);

    private readonly record struct PromotionUnit(string Group, string Logical, string Id, bool Reverse, InstancePromotionOptions Options, long Mark, long Started)
    {
        public RecordSide Source => Reverse ? RecordSide.Dst : RecordSide.Src;

        public RecordSide Target => Reverse ? RecordSide.Src : RecordSide.Dst;
    }
}
