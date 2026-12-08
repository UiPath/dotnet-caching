using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceWitness
{
    /// <summary>
    /// Moves one key between the two copies of the copying state: from the source L to N forward, from N back to L in reverse. CAP takes the target fence,
    /// SNAP reads the source value with its tokens, VCHK compares them with the witness the target holds, PUB publishes, EXIST confirms the target and CMPDEL
    /// deletes the source copy. Each effect is witnessed on the peer and checked on its own side before the next step.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A forward capture that finds a marker runs the writer's cleanup instead and publishes nothing. A forward publish never lands on a destination that
    /// holds effects: a delete, or an equal value that cannot outlive the source's, lets the source copy go; anything else keeps both copies.
    /// </para>
    /// <para>
    /// Writer rule (D15 O1), which this method relies on and does not check: in the forward two-copy states every write, delete and TTL refresh ends on
    /// the destination. A writer deletes the source copy and proves it, then writes or deletes the destination copy, replacing its fence, and proves it.
    /// The no-origin marker variant writes the destination first, setting the marker to the token of that write in the same step, then deletes the source
    /// and clears the marker. No forward effect ends on the source or leaves a live value there. A writer that breaks this rule leaves a forward read
    /// stale behind a published copy, and a copy that then expires looks like a delete, so a later unit deletes the newer source value.
    /// </para>
    /// </remarks>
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

    // Null goes on to the source delete: the target holds the value the source holds for no longer than the source, or a delete that outranks it.
    private static InstancePromotionOutcome? AfterPublish(long code) => code switch
    {
        MoveScripts.DestinationExists or MoveScripts.DestinationDeleted => null,
        MoveScripts.DestinationDiffers => InstancePromotionOutcome.TargetDiffers,
        MoveScripts.SourceMoved => InstancePromotionOutcome.SourceChanged,
        MoveScripts.ClockMoved => InstancePromotionOutcome.Abandoned,
        MoveScripts.FenceMoved => InstancePromotionOutcome.FenceMoved,
        MoveScripts.PastDeadline => InstancePromotionOutcome.Expired,
        MoveScripts.RecordFull => InstancePromotionOutcome.Busy,
        MoveScripts.ExpiryUnsupported => InstancePromotionOutcome.ExpiryUnsupported,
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
        var (stop, witnessed) = await CheckSnapshotAsync(unit, target, snapshot, cancellationToken).ConfigureAwait(false);
        if (stop is { } stopped)
        {
            return stopped;
        }

        var snap = snapshot.GetValueOrDefault();
        var (unpublished, code) = await PublishAsync(unit, target, capture, snap, witnessed, cancellationToken).ConfigureAwait(false);
        if (unpublished is { } ended)
        {
            return ended;
        }

        // EXIST confirms the value the delete would leave as the only copy. A destination that holds a delete has no value to confirm.
        var retires = code == MoveScripts.DestinationDeleted;
        if (!retires && !await scripts(unit.Target).ExistsAsync(target.Key.Effect.Data).WaitAsync(cancellationToken).ConfigureAwait(false))
        {
            return InstancePromotionOutcome.TargetGone;
        }

        if (await HeldAsync(unit.Group, cancellationToken).ConfigureAwait(false))
        {
            return InstancePromotionOutcome.Held;
        }

        // CMPDEL: the source copy goes only while it still holds the snapshot, its fence, its marker and exactly the tokens the snapshot saw
        // (a retire and a landed write keep the count, so every member is compared), and only while no connection changed since CAP.
        var expected = new CheckedMoveExpectation(unit.Id, snap.Fence, snap.Value, snap.Marker, snap.Sample.Key.Tokens.Length, Members: snap.Sample.Key.Tokens);
        var deleted = await CheckedStepAsync(
            unit.Group, unit.Logical, unit.Source, expected, RedisValue.Null, MoveScripts.NoExpiry, PromotionToken(unit.Id), unit.Options.ReplicaWait, cancellationToken, () => Abandons(unit))
            .ConfigureAwait(false);
        return AfterCheckedStep(deleted.Outcome, retires ? InstancePromotionOutcome.SourceRetired : InstancePromotionOutcome.Moved, InstancePromotionOutcome.SourceChanged);
    }

    // SNAP's own end, then VCHK: the second command reads the target's tokens and its witness of the source. The source tokens must cover that witness,
    // and the target tokens must cover the source's witness of the target, so a target that lost a proven publish never takes the only copy.
    // The witness of the source that passed goes on to the publish, which refuses once the target holds another one.
    private async Task<(InstancePromotionOutcome? Stop, RedisValue[] Witnessed)> CheckSnapshotAsync(
        PromotionUnit unit, InstanceWitnessKeys target, InstanceSnapshot? snapshot, CancellationToken cancellationToken)
    {
        if (BeforeCheck(unit, snapshot) is { } early)
        {
            return (early, []);
        }

        var snap = snapshot.GetValueOrDefault();
        if (await scripts(unit.Target).SampleWitnessAsync(target, unit.Id, readData: false).WaitAsync(cancellationToken).ConfigureAwait(false) is not { } peer)
        {
            return (InstancePromotionOutcome.Refused, []);
        }

        if (!snap.Sample.Covers(peer))
        {
            return (await SourceMissAsync(unit, peer, cancellationToken).ConfigureAwait(false), []);
        }

        if (!peer.Covers(snap.Sample))
        {
            return (await TargetMissAsync(unit, snap.Sample, peer, cancellationToken).ConfigureAwait(false), []);
        }

        return (null, peer.Key.PeerWitnesses ?? []);
    }

    private InstancePromotionOutcome? BeforeCheck(PromotionUnit unit, InstanceSnapshot? snapshot)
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

        return snap.Life is MoveScripts.NoExpiry or >= 1 ? null : InstancePromotionOutcome.Expired;
    }

    // A target that lacks tokens the source witnessed is rolled only when they are missing in a new read and still witnessed after it. A retired token is a healthy
    // target and a stale snapshot, so the unit ends without a report.
    private async Task<InstancePromotionOutcome> TargetMissAsync(PromotionUnit unit, WitnessSample snapshot, WitnessSample peer, CancellationToken cancellationToken)
    {
        if (peer.Checkpoints.Covers(snapshot.Checkpoints))
        {
            if (await ConfirmRolledAsync(unit.Group, unit.Logical, unit.Target, Missing(snapshot.Key.PeerWitnesses, peer.Key.Tokens), unit.Id, cancellationToken).ConfigureAwait(false) is not { } confirmed)
            {
                return InstancePromotionOutcome.Refused;
            }

            if (confirmed.Length == 0)
            {
                return InstancePromotionOutcome.SourceChanged;
            }
        }

        reportRolled?.Invoke(unit.Group, unit.Logical, unit.Target);
        return InstancePromotionOutcome.TargetRolled;
    }

    // A source effect witnessed between SNAP and VCHK is a miss of a healthy source, and so is a token of the source that a compaction retired. The source is
    // rolled only when its tokens still lack what the target witnessed in a new read (T3) and the target still witnesses it in a read after it (W4).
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

        if (again.Sample.Checkpoints.Covers(peer.Checkpoints))
        {
            if (await StillWitnessedAsync(unit.Group, unit.Logical, unit.Source, Missing(peer.Key.PeerWitnesses, again.Sample.Key.Tokens), unit.Id, cancellationToken).ConfigureAwait(false) is not { } confirmed)
            {
                return InstancePromotionOutcome.Refused;
            }

            if (confirmed.Length == 0)
            {
                return InstancePromotionOutcome.SourceChanged;
            }
        }

        reportRolled?.Invoke(unit.Group, unit.Logical, unit.Source);
        return InstancePromotionOutcome.SourceRolled;
    }

    // PUB, the optional replica wait, WIT and CHK. A null stop goes on with the code of the publish: after a proven publish, or when an absent-only
    // publish found the same value or a delete on the target. Those two record the unit's token alone, and it is proven the same way before the source
    // delete, so a target that loses the copy or the delete to a failover is seen as rolled.
    private async Task<(InstancePromotionOutcome? Stop, long Code)> PublishAsync(
        PromotionUnit unit, InstanceWitnessKeys target, InstanceCapture capture, InstanceSnapshot snapshot, RedisValue[] witnessed, CancellationToken cancellationToken)
    {
        if (Abandons(unit))
        {
            return (InstancePromotionOutcome.Abandoned, MoveScripts.FenceMoved);
        }

        var effect = target.Key.Effect;
        var local = scripts(unit.Target);
        var token = PromotionToken(unit.Id);
        var publication = new InstancePublication(
            capture.Fence, snapshot.Value, snapshot.Life, capture.CapturedAt, !unit.Reverse, MoveScripts.NewNonce(), unit.Options.FenceTtlMilliseconds, token, snapshot.Expiry, witnessed);
        var index = Index(unit.Group, unit.Logical, unit.Target, target.Key.TokenDigest);
        var code = await local.InstancePublishAsync(effect, target.Key.PeerWitnesses, unit.Id, publication, index, () => !Abandons(unit)).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (code is not (MoveScripts.Published or MoveScripts.DestinationExists or MoveScripts.DestinationDeleted))
        {
            return (AfterPublish(code), code);
        }

        try
        {
            await WaitForReplicaAsync(unit.Options.ReplicaWait, unit.Target, effect.Data, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The publish has landed, so the caller's cancellation during the wait leaves an unknown outcome, as in the writer steps and the proof.
            return (InstancePromotionOutcome.Unknown, code);
        }

        var proven = await ProveAsync(unit.Group, unit.Logical, unit.Target, local, target.Key with { Effect = effect, Proven = default }, unit.Id, token, new CheckedMoveResult(CheckedMoveOutcome.Applied), cancellationToken).ConfigureAwait(false);
        return (proven.Outcome == CheckedMoveOutcome.Applied ? null : InstancePromotionOutcome.Unknown, code);
    }

    // TCH on the destination, CLEAN1 through the source with its control check, WIT and CHK, then CLEAN2. The destination plane never deletes L.
    private async Task<InstancePromotionOutcome> CleanMarkerCoreAsync(string group, string logical, string id, RedisValue marker, Func<bool> abandons, CancellationToken cancellationToken)
    {
        var destination = Keys(group, logical, RecordSide.Dst);
        if (await scripts(RecordSide.Dst).InstanceSnapshotAsync(destination, id, InstanceRead.Presence | InstanceRead.Marker).WaitAsync(cancellationToken).ConfigureAwait(false) is not { } held)
        {
            return InstancePromotionOutcome.Refused;
        }

        if (held.Marker != marker)
        {
            return InstancePromotionOutcome.MarkerKept;
        }

        if (await scripts(RecordSide.Src).InstanceSnapshotAsync(Keys(group, logical, RecordSide.Src), id, InstanceRead.Value | InstanceRead.Fence | InstanceRead.Marker)
            .WaitAsync(cancellationToken).ConfigureAwait(false) is not { } old)
        {
            return InstancePromotionOutcome.Refused;
        }

        // TCH: a destination value outranks the source copy, as Mv4.tla TCH requires. Without one, the marker must be one of the destination's tokens:
        // the writer sets it with the token of its destination write, in one step, so its write landed and its effect still outranks the source copy,
        // which CLEAN1 then deletes, or proves absent. The model holds this as an invariant. A marker whose write has not landed is kept, so a writer
        // between its source delete and its destination write keeps its marker.
        if (held.Value.IsNull && !await MarkedEffectAsync(destination, id, marker, cancellationToken).ConfigureAwait(false))
        {
            return InstancePromotionOutcome.MarkerKept;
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

    // Whether the destination holds the marker's own token: the effect of the write that set it, which a forward read ranks over the source copy.
    private async Task<bool> MarkedEffectAsync(InstanceWitnessKeys destination, string id, RedisValue marker, CancellationToken cancellationToken) =>
        await scripts(RecordSide.Dst).InstanceSnapshotAsync(destination, id, InstanceRead.Tokens).WaitAsync(cancellationToken).ConfigureAwait(false) is { } tokens &&
        tokens.Sample.Key.Tokens.Contains(marker);

    // A hold placed after this read and before the delete is not seen: the model gates only the start of a unit, and this read narrows the window.
    private Task<bool> HeldAsync(string group, CancellationToken cancellationToken) =>
        scripts(RecordSide.Dst).StateHeldAsync(placement.State(group).Key).WaitAsync(cancellationToken);

    private readonly record struct PromotionUnit(string Group, string Logical, string Id, bool Reverse, InstancePromotionOptions Options, long Mark, long Started)
    {
        public RecordSide Source => Reverse ? RecordSide.Dst : RecordSide.Src;

        public RecordSide Target => Reverse ? RecordSide.Src : RecordSide.Dst;
    }
}
