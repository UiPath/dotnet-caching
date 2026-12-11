using Microsoft.Extensions.Logging;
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
    /// A capture that finds a marker on its target runs the writer's cleanup instead and publishes nothing; a reverse unit cleans a marker of the source
    /// the same way. A reverse unit whose delete of the destination copy landed also cleans a marker the source holds then. A forward publish never lands on a destination that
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
    internal Task<InstancePromotionOutcome> PromoteAsync(string group, string logical, StateRecord adopted, InstancePromotionOptions options, CancellationToken cancellationToken) =>
        PromoteAsync(group, logical, KeyMoveKind.String, adopted, options, cancellationToken);

    /// <summary>
    /// <see cref="PromoteAsync(string, string, StateRecord, InstancePromotionOptions, CancellationToken)"/> of a key of <paramref name="kind"/>. A hash goes as its fields' raw bytes:
    /// SNAP reads them with their digest, STAGE writes them to a staging hash in the data key's slot on the target, and PUB renames it over the data key.
    /// The digest stands for the value in every compare, so CMPDEL deletes the source hash only while it holds the fields the snapshot read.
    /// </summary>
    internal async Task<InstancePromotionOutcome> PromoteAsync(
        string group, string logical, KeyMoveKind kind, StateRecord adopted, InstancePromotionOptions options, CancellationToken cancellationToken)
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
        var unit = new PromotionUnit(group, logical, adopted.Id, reverse, options, options.Changes?.Current ?? 0, time.GetTimestamp(), kind == KeyMoveKind.Hash);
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

    /// <summary>The writer's cleanup of a marker (TCH, CLEAN1 through the other side, WIT, CHK, CLEAN2), for a promoter or the sweeper of the two-copy states of either direction.</summary>
    /// <param name="changes">Connection changes on either instance; a change after this call starts ends the cleanup before CLEAN1.</param>
    internal Task<InstancePromotionOutcome> CleanMarkerAsync(
        string group, string logical, StateRecord adopted, RedisValue marker, ConnectionChanges? changes, CancellationToken cancellationToken) =>
        CleanMarkerAsync(group, logical, adopted, marker, 0, changes, cancellationToken);

    /// <summary><see cref="CleanMarkerAsync(string, string, StateRecord, RedisValue, ConnectionChanges?, CancellationToken)"/> of a key a hash cache keeps with at most <paramref name="hashFields"/> fields, 0 for a string.</summary>
    internal async Task<InstancePromotionOutcome> CleanMarkerAsync(
        string group, string logical, StateRecord adopted, RedisValue marker, int hashFields, ConnectionChanges? changes, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        if (!adopted.Durable || adopted.State is not (KeyMoveStates.Copying or KeyMoveStates.Copied) || marker.IsNull)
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
            var reverse = adopted.Direction == MoverPasses.Reverse;
            return await CleanMarkerCoreAsync(new MarkerUnit(group, logical, adopted.Id, reverse, hashFields), marker, () => changes is not null && changes.ChangedSince(mark), cancellationToken).ConfigureAwait(false);
        }
        catch (OwnershipLostException)
        {
            return InstancePromotionOutcome.Abandoned;
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            if (logger is not null)
            {
                LogMarkerSweepFailed(logger, ex, group, logical);
            }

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

    [LoggerMessage(Level = LogLevel.Warning, Message = "The cleanup of a marker after a landed move of key {Key} in group {Group} failed; the marker stays for the sweeper.")]
    private static partial void LogMarkerCleanupFailed(ILogger logger, Exception exception, string group, string key);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The cleanup of the marker of key {Key} in group {Group} failed; the marker stays for the next pass.")]
    private static partial void LogMarkerSweepFailed(ILogger logger, Exception exception, string group, string key);

    private async Task<InstancePromotionOutcome> PromoteCoreAsync(PromotionUnit unit, CancellationToken cancellationToken)
    {
        var target = Keys(unit.Group, unit.Logical, unit.Target);
        var capture = await scripts(unit.Target).InstanceCaptureAsync(target.Key.Effect, Index(unit.Group, unit.Logical, unit.Target, default), unit.Id, MoveScripts.NewNonce(), unit.Options.FenceTtlMilliseconds)
            .WaitAsync(cancellationToken).ConfigureAwait(false);
        if (capture.Code == MoveScripts.LiveSupersession)
        {
            return await CleanMarkerCoreAsync(unit.Marker, capture.Marker, () => Abandons(unit), cancellationToken).ConfigureAwait(false);
        }

        if (capture.Code != 0)
        {
            return InstancePromotionOutcome.Refused;
        }

        var (snapshot, entries, refused) = await SourceSnapshotAsync(unit, cancellationToken).ConfigureAwait(false);
        if (refused is { } hashRefused)
        {
            return hashRefused;
        }

        var (stop, witnessed) = await CheckSnapshotAsync(unit, target, snapshot, cancellationToken).ConfigureAwait(false);
        if (stop is { } stopped)
        {
            return stopped;
        }

        var snap = snapshot.GetValueOrDefault();
        var (unpublished, code) = await PublishAsync(unit, target, capture, new Snapped(snap, entries), witnessed, cancellationToken).ConfigureAwait(false);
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
        var expected = new CheckedMoveExpectation(unit.Id, snap.Fence, snap.Value, snap.Marker, snap.Sample.Key.Tokens.Length, Members: snap.Sample.Key.Tokens, Hash: unit.Hash);
        var deleted = await CheckedStepAsync(
            unit.Group, unit.Logical, unit.Source, expected, RedisValue.Null, MoveScripts.NoExpiry, PromotionToken(unit.Id), unit.Options.OptionalWait, cancellationToken, () => Abandons(unit))
            .ConfigureAwait(false);
        var result = AfterCheckedStep(deleted.Outcome, retires ? InstancePromotionOutcome.SourceRetired : InstancePromotionOutcome.Moved, InstancePromotionOutcome.SourceChanged);
        return unit.Reverse ? await CleanAfterDeleteAsync(unit, result, cancellationToken).ConfigureAwait(false) : result;
    }

    // SNAP of the unit's source: the string snapshot, or the hash snapshot with its fields. A hash the copy refuses ends the unit with its outcome.
    private async Task<(InstanceSnapshot? Snapshot, RedisValue[]? Entries, InstancePromotionOutcome? Refused)> SourceSnapshotAsync(PromotionUnit unit, CancellationToken cancellationToken)
    {
        var source = Keys(unit.Group, unit.Logical, unit.Source);
        if (!unit.Hash)
        {
            return (await scripts(unit.Source).InstanceSnapshotAsync(source, unit.Id, InstanceRead.Snapshot).WaitAsync(cancellationToken).ConfigureAwait(false), null, null);
        }

        var read = await scripts(unit.Source).InstanceHashSnapshotAsync(source, unit.Id, unit.Options.MaxHashFields).WaitAsync(cancellationToken).ConfigureAwait(false);
        return read switch
        {
            null => (null, null, null),
            { Refusal: InstanceHashRefusal.None } hash => (hash.Snapshot, hash.Entries, null),
            { Refusal: InstanceHashRefusal.TooLarge } => (null, null, InstancePromotionOutcome.HashTooLarge),
            { Refusal: InstanceHashRefusal.FieldTtl } => (null, null, InstancePromotionOutcome.HashFieldTtl),
            _ => (null, null, InstancePromotionOutcome.Refused),
        };
    }

    // After the reverse delete of the destination copy landed, a marker the source holds belongs to a write whose own delete of that copy found it gone: it is cleaned now.
    // The move is done either way, so a cleanup that fails, or is cancelled, leaves its marker to the sweeper and the result stays.
    private async Task<InstancePromotionOutcome> CleanAfterDeleteAsync(PromotionUnit unit, InstancePromotionOutcome moved, CancellationToken cancellationToken)
    {
        if (moved is not (InstancePromotionOutcome.Moved or InstancePromotionOutcome.SourceRetired))
        {
            return moved;
        }

        try
        {
            var keys = Keys(unit.Group, unit.Logical, unit.Target);
            if (await scripts(unit.Target).InstanceSnapshotAsync(keys, unit.Id, InstanceRead.Marker).WaitAsync(cancellationToken).ConfigureAwait(false) is { Marker.IsNull: false } held)
            {
                _ = await CleanMarkerCoreAsync(unit.Marker, held.Marker, () => Abandons(unit), cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (Unreachable(ex) || ex is OperationCanceledException or OwnershipLostException)
        {
            KeyMoveTelemetry.CountMarkerCleanupFailure(unit.Group);
            if (logger is not null)
            {
                LogMarkerCleanupFailed(logger, ex, unit.Group, unit.Logical);
            }
        }

        return moved;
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
        if (await scripts(unit.Target).SampleWitnessAsync(target, unit.Id, WitnessData.None).WaitAsync(cancellationToken).ConfigureAwait(false) is not { } peer)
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
        PromotionUnit unit, InstanceWitnessKeys target, InstanceCapture capture, Snapped snapped, RedisValue[] witnessed, CancellationToken cancellationToken)
    {
        if (Abandons(unit))
        {
            return (InstancePromotionOutcome.Abandoned, MoveScripts.FenceMoved);
        }

        var effect = target.Key.Effect;
        var local = scripts(unit.Target);
        var token = PromotionToken(unit.Id);
        var snapshot = snapped.Snapshot;
        var publication = new InstancePublication(
            capture.Fence, snapshot.Value, snapshot.Life, capture.CapturedAt, !unit.Reverse, MoveScripts.NewNonce(), unit.Options.FenceTtlMilliseconds, token, snapshot.Expiry, witnessed);
        var index = Index(unit.Group, unit.Logical, unit.Target, target.Key.TokenDigest);
        var wait = unit.Options.OptionalWait;
        var mark = wait?.Mark(unit.Target) ?? 0;
        var code = snapped.Entries is { } entries
            ? await PublishHashAsync(unit, target, entries, publication, index, cancellationToken).ConfigureAwait(false)
            : await local.InstancePublishAsync(effect, target.Key.PeerWitnesses, unit.Id, publication, index, () => !Abandons(unit)).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (code is not (MoveScripts.Published or MoveScripts.DestinationExists or MoveScripts.DestinationDeleted))
        {
            return (AfterPublish(code), code);
        }

        try
        {
            await WaitForReplicaAsync(wait, unit.Target, effect.Data, mark, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The publish has landed, so the caller's cancellation during the wait leaves an unknown outcome, as in the writer steps and the proof.
            return (InstancePromotionOutcome.Unknown, code);
        }

        var proven = await ProveAsync(unit.Group, unit.Logical, unit.Target, local, target.Key with { Effect = effect, Proven = default }, unit.Id, token, new CheckedMoveResult(CheckedMoveOutcome.Applied), cancellationToken).ConfigureAwait(false);
        return (proven.Outcome == CheckedMoveOutcome.Applied ? null : InstancePromotionOutcome.Unknown, code);
    }

    // STAGE then PUB of a hash. The staging hash lives as long as the fence, in the data key's slot so the publish can rename it; the publish deletes it on any refusal.
    private async Task<long> PublishHashAsync(PromotionUnit unit, InstanceWitnessKeys target, RedisValue[] entries, InstancePublication publication, WitnessIndex index, CancellationToken cancellationToken)
    {
        var local = scripts(unit.Target);
        if (!local.UsesScripts)
        {
            return MoveScripts.HashScriptsRequired;
        }

        var effect = target.Key.Effect;
        var staging = placement.Names(unit.Target).InstanceStaging(unit.Target, unit.Logical, MoveScripts.NewNonce());
        await local.InstanceStageAsync(staging, entries, unit.Options.FenceTtlMilliseconds).WaitAsync(cancellationToken).ConfigureAwait(false);
        return await local.InstanceHashPublishAsync(effect, target.Key.PeerWitnesses, staging, entries.Length / 2, unit.Id, publication, index, () => !Abandons(unit))
            .WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    // TCH on the side that holds the marker, CLEAN1 through the other side with its control check, WIT and CHK, then CLEAN2. The marker side never deletes the other side's copy.
    // The marker side is the destination forward, the source in reverse: the side the writer's marked write ended its first step on.
    private async Task<InstancePromotionOutcome> CleanMarkerCoreAsync(MarkerUnit unit, RedisValue marker, Func<bool> abandons, CancellationToken cancellationToken)
    {
        var (group, logical, id, reverse, hashFields) = unit;
        var (holder, other) = reverse ? (RecordSide.Src, RecordSide.Dst) : (RecordSide.Dst, RecordSide.Src);
        var holderKeys = Keys(group, logical, holder);
        if (await scripts(holder).InstanceSnapshotAsync(holderKeys, id, InstanceRead.Presence | InstanceRead.Marker).WaitAsync(cancellationToken).ConfigureAwait(false) is not { } held)
        {
            return InstancePromotionOutcome.Refused;
        }

        if (held.Marker != marker)
        {
            return InstancePromotionOutcome.MarkerKept;
        }

        if (await scripts(other).InstanceSnapshotAsync(Keys(group, logical, other), id, InstanceRead.Value | InstanceRead.Fence | InstanceRead.Marker, hashFields)
            .WaitAsync(cancellationToken).ConfigureAwait(false) is not { } old || (hashFields > 0 && MoveScripts.IsOverLimit(old.Value)))
        {
            return InstancePromotionOutcome.Refused;
        }

        // TCH: a value on the marker side outranks the other copy, as Mv4.tla TCH requires. Without one, the marker must be one of that side's tokens:
        // the writer sets it with the token of its write there, in one step, so its write landed and its effect still outranks the other copy,
        // which CLEAN1 then deletes, or proves absent. The model holds this as an invariant. A marker whose write has not landed is kept, so a writer
        // between its delete of the other copy and its write keeps its marker.
        if (held.Value.IsNull && !await MarkedEffectAsync(holderKeys, holder, id, marker, cancellationToken).ConfigureAwait(false))
        {
            return InstancePromotionOutcome.MarkerKept;
        }

        if (await HeldAsync(group, cancellationToken).ConfigureAwait(false))
        {
            return InstancePromotionOutcome.Held;
        }

        // CLEAN1 checks for a connection change before the script and before each watched attempt.
        var expected = new CheckedMoveExpectation(id, old.Fence, old.Value, old.Marker, Hash: hashFields > 0);
        var deleted = await CheckedStepAsync(group, logical, other, expected, RedisValue.Null, MoveScripts.NoExpiry, PromotionToken(id), null, cancellationToken, abandons)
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

        var effect = holderKeys.Key.Effect;
        var cleared = await scripts(holder).InstanceUnmarkAsync(effect.Control, effect.Marker, id, marker).WaitAsync(cancellationToken).ConfigureAwait(false);
        return cleared switch
        {
            MoveScripts.Written => InstancePromotionOutcome.MarkerCleaned,
            MoveScripts.IdentityMismatch or MoveScripts.ExitFenced => InstancePromotionOutcome.Refused,
            _ => InstancePromotionOutcome.MarkerReplaced,
        };
    }

    // Whether the marker side holds the marker's own token: the effect of the write that set it, which a read ranks over the other copy.
    private async Task<bool> MarkedEffectAsync(InstanceWitnessKeys holderKeys, RecordSide holder, string id, RedisValue marker, CancellationToken cancellationToken) =>
        await scripts(holder).InstanceSnapshotAsync(holderKeys, id, InstanceRead.Tokens).WaitAsync(cancellationToken).ConfigureAwait(false) is { } tokens &&
        tokens.Sample.Key.Tokens.Contains(marker);

    // A hold placed after this read and before the delete is not seen: the model gates only the start of a unit, and this read narrows the window.
    private Task<bool> HeldAsync(string group, CancellationToken cancellationToken) =>
        scripts(RecordSide.Dst).StateHeldAsync(placement.State(group).Key).WaitAsync(cancellationToken);

    // The key a marker cleanup works on; a hash compares by its digest.
    private readonly record struct MarkerUnit(string Group, string Logical, string Id, bool Reverse, int HashFields);

    // The snapshot a publish copies, with the fields of a hash; null entries for a string.
    private readonly record struct Snapped(InstanceSnapshot Snapshot, RedisValue[]? Entries);

    private readonly record struct PromotionUnit(string Group, string Logical, string Id, bool Reverse, InstancePromotionOptions Options, long Mark, long Started, bool Hash = false)
    {
        public RecordSide Source => Reverse ? RecordSide.Dst : RecordSide.Src;

        public RecordSide Target => Reverse ? RecordSide.Src : RecordSide.Dst;

        public int HashFields => Hash ? Options.MaxHashFields : 0;

        public MarkerUnit Marker => new(Group, Logical, Id, Reverse, HashFields);
    }
}
