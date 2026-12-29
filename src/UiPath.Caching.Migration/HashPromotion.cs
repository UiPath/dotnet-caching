using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The promotion of one hash: the fields are staged in the target's slot, published by one rename under the fence, and the source is deleted by a compare of every field.</summary>
internal sealed class HashPromotion<T>(KeyMoveHashClientParts<T> parts, HashReads<T> reads, NegativeHints hints, ISupersessionHandler helper, bool reverse = false)
    where T : class
{
    private IKeyMoveHashCodec<T> TargetCodec => reverse ? parts.InPlace : parts.Standard;

    private KeyMoveOptions Options => parts.Options;

    /// <summary>Promotes the hash of <paramref name="key"/> from source to target (L to N forward, N to L in reverse) and returns the outcome.</summary>
    public ValueTask<HashPromotionResult<T>> PromoteAsync(string key, HashPromotionFlavour flavour, CancellationToken cancellationToken = default) =>
        PromoteAsync(key, flavour, null, cancellationToken);

    public ValueTask<HashPromotionResult<T>> PromoteAsync(string key, HashPromotionFlavour flavour, string[]? fields, CancellationToken cancellationToken) =>
        RunAsync(key, flavour, fields, null, cancellationToken);

    public ValueTask<HashPromotionResult<T>> PromoteForMoverAsync(string key, MoveRequest move, CancellationToken cancellationToken) =>
        RunAsync(key, HashPromotionFlavour.Ensure, null, move, cancellationToken);

    public async ValueTask<DryRunProbe> ProbeAsync(string key, TimeSpan minTtl, bool decode, CancellationToken cancellationToken)
    {
        var snap = await reads.SnapAsync(parts.Source, parts.InPlaceKey(key), replica: false, SchedulePointStep.ReadSource, cancellationToken, parts.MaxHashFields, measureCappedTtl: true).ConfigureAwait(false);
        var bytes = snap.Entries?.Sum(field => (long)field.Name.GetByteCount() + field.Value.GetByteCount()) ?? 0;
        if (ProbeSkip(snap, minTtl) is { } reason)
        {
            return new DryRunProbe(reason, bytes, null);
        }

        var exists = await reads.ExistsAsync(parts.Destination, parts.StandardKey(key), SchedulePointStep.ConfirmDestination, cancellationToken).ConfigureAwait(false);
        if (exists is null)
        {
            return new DryRunProbe(DryRunClasses.Unavailable, bytes, null);
        }

        // A duplicate is copied once the purge of a start that tolerates it has run, so it is decoded, sampled or not: it counts as one only when decoding accepts it, and its encoded size goes to the memory estimate.
        var probe = decode || exists == true ? ProbeDecoded(key, snap, bytes) : new DryRunProbe(DryRunClasses.Movable, bytes, null);
        return exists == true && probe.Class == DryRunClasses.Movable ? probe with { Class = DryRunClasses.Duplicate } : probe;
    }

    internal static bool IsMemoryRefusal(RedisServerException ex) => ex.Message.Contains("OOM ", StringComparison.Ordinal);

    private static bool IsMoverFailure(Exception ex, MoveRequest? move) =>
        move is not null && (ex is OwnershipLostException or TimeoutException || ex is RedisServerException server && IsMemoryRefusal(server));

    private static HashPromotionResult<T> Done(HashRead<T> read) => HashPromotionResult<T>.Of(HashPromotionStatus.Complete, read);

    private static HashPromotionResult<T> Done(ReadOutcome kind) => HashPromotionResult<T>.Of(HashPromotionStatus.Complete, kind);

    private static bool IsShort(HashSnap snap, TimeSpan minTtl) => snap.TtlMs >= 0 && snap.TtlMs < minTtl.TotalMilliseconds;

    private static string? ProbeSkip(HashSnap snap, TimeSpan minTtl) => snap.Kind switch
    {
        ReadOutcome.Found when IsShort(snap, minTtl) => DryRunClasses.ShortTtl,
        ReadOutcome.Found when snap.TooLarge => DryRunClasses.TooLarge,
        ReadOutcome.Found => null,
        ReadOutcome.Absent => DryRunClasses.Absent,
        ReadOutcome.Unreadable => DryRunClasses.Unreadable,
        _ => DryRunClasses.Unavailable,
    };

    private static long StagedBytes(IReadOnlyList<KeyValuePair<string, byte[]>> staged) =>
        staged.Sum(field => Encoding.UTF8.GetByteCount(field.Key) + field.Value.LongLength);

    private DryRunProbe ProbeDecoded(string key, HashSnap snap, long bytes)
    {
        var decoded = DecodeSnap(snap);
        var reason = decoded.Class switch
        {
            DecodeClass.Unreadable => DryRunClasses.Unreadable,
            DecodeClass.TooLarge => DryRunClasses.TooLarge,
            _ when parts.Mappable?.Invoke(key) == false => DryRunClasses.Unmappable,
            _ => null,
        };
        if (reason is not null)
        {
            return new DryRunProbe(reason, bytes, null, Decoded: true);
        }

        var encoded = TryEncodeStaged(decoded, FieldsForDestination(decoded), out var staged, out var lease);
        using (lease)
        {
            if (!encoded)
            {
                return new DryRunProbe(DryRunClasses.Unreadable, bytes, null, Decoded: true);
            }

            return staged.Count == 0
                ? new DryRunProbe(DryRunClasses.NullNotCached, bytes, null, Decoded: true)
                : new DryRunProbe(DryRunClasses.Movable, bytes, StagedBytes(staged), Decoded: true);
        }
    }

    private async ValueTask<HashPromotionResult<T>> RunAsync(string key, HashPromotionFlavour flavour, string[]? fields, MoveRequest? move, CancellationToken cancellationToken)
    {
        try
        {
            var plan = KeyMovePlanning.PlanFor(parts.Plane, parts.Group, parts.CacheId, write: false);
            var promotes = reverse ? KeyMovePlanning.MovesBack(plan) : plan.Mode is KeyMoveMode.Copying or KeyMoveMode.Copied;
            if (!promotes || (move is not null && plan.Act?.Id != move.Identity))
            {
                return HashPromotionResult<T>.Of(HashPromotionStatus.Replan);
            }

            // The mover checks the key before it comes here.
            if (reverse && move is null && !parts.CanMoveBack(key))
            {
                return HashPromotionResult<T>.Of(HashPromotionStatus.Unreadable);
            }

            var promotionFlavour = reverse && flavour == HashPromotionFlavour.Read ? HashPromotionFlavour.Ensure : flavour;
            var attempt = 0;
            while (true)
            {
                var step = await PromoteOnceAsync(key, promotionFlavour, plan, attempt, fields, move, cancellationToken).ConfigureAwait(false);
                if (step.Status != HashPromotionStatus.Restart)
                {
                    return step;
                }

                attempt++;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException && !IsMoverFailure(ex, move))
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.Unavailable, ReadOutcome.Unavailable);
        }
    }

    // N is the authority in reverse, so only the mover drops one there.
    private bool DropAllowed(KeyMovePlan plan) => !reverse && plan.Mode is KeyMoveMode.Copying or KeyMoveMode.Copied && KeyMoveValueClasses.Droppable(DecodeClass.TooLarge, parts.NoOrigin, false);

    private void Count(string counter) => RouterTelemetry.CountMove(counter, parts.CacheId, parts.Group);

    private async ValueTask<HashPromotionResult<T>> PromoteOnceAsync(string key, HashPromotionFlavour flavour, KeyMovePlan plan, int attempt, string[]? fields, MoveRequest? move, CancellationToken cancellationToken)
    {
        var l = parts.InPlaceKey(key);
        var n = parts.StandardKey(key);
        var identity = plan.Identity;
        var ensure = flavour != HashPromotionFlavour.Read;

        // A merge has probed L itself. A read goes N on a replica, N on the master, the hint, then the probe, so a genuine miss makes no fence.
        if (!ensure)
        {
            var replica = HashReads<T>.Interpret(await reads.SnapAsync(parts.Destination, n, replica: true, SchedulePointStep.ReadDestination, cancellationToken).ConfigureAwait(false), parts.Standard, authoritativeNull: true, fields: fields);
            if (!replica.FallsThrough)
            {
                return Done(replica);
            }

            var master = HashReads<T>.Interpret(await reads.SnapAsync(parts.Destination, n, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), parts.Standard, authoritativeNull: true, fields: fields);
            if (!master.FallsThrough)
            {
                return Done(master);
            }

            if (hints.Has(key, identity, MoveSide.InPlace))
            {
                return Done(ReadOutcome.Absent);
            }

            var probe = await reads.ExistsAsync(parts.Source, l, SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false);
            if (probe is null)
            {
                return HashPromotionResult<T>.Of(HashPromotionStatus.Unavailable, ReadOutcome.Unavailable);
            }

            if (probe == false)
            {
                return Done(await MissAsync(key, n, identity, fields, cancellationToken).ConfigureAwait(false));
            }
        }

        var unit = parts.Plane.Enter(parts.Group, true);
        if (unit is not null && plan.Act?.Id is { } expected && unit.Id != expected)
        {
            // A plan made under an older state is never run with a newer identity.
            unit.Dispose();
            return HashPromotionResult<T>.Of(HashPromotionStatus.Replan);
        }

        using (unit)
        {
            if (unit is null || parts.Destination is not { } destination || parts.SourceOrShared(destination) is not { } source)
            {
                return await UnpromotedAsync(key, ensure, fields, cancellationToken).ConfigureAwait(false);
            }

            using var pass = NewPass(key, flavour, plan, attempt, unit, source, destination, (fields, move));
            return await RunUnitAsync(pass, cancellationToken).ConfigureAwait(false);
        }
    }

    private async ValueTask<HashPromotionResult<T>> RunUnitAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        if (await CaptureSourceAsync(pass, cancellationToken).ConfigureAwait(false) is { } captured)
        {
            return captured;
        }

        if (await StageSourceAsync(pass, cancellationToken).ConfigureAwait(false) is { } unstaged)
        {
            return unstaged;
        }

        if (AbandonedPromotion(pass) is { } abandoned)
        {
            return abandoned;
        }

        if (await PublishAsync(pass, cancellationToken).ConfigureAwait(false) is { } unpublished)
        {
            return unpublished;
        }

        return await ConfirmPublishedAsync(pass, cancellationToken).ConfigureAwait(false);
    }

    // The source and the fields that its copy holds; null when there is something to copy, or an N to check before L is deleted.
    private async ValueTask<HashPromotionResult<T>?> StageSourceAsync(PromotionPass pass, CancellationToken cancellationToken) =>
        await ReadSourceAsync(pass, cancellationToken).ConfigureAwait(false) ??
        await DecodeSourceAsync(pass, cancellationToken).ConfigureAwait(false) ??
        await StageFieldsAsync(pass, cancellationToken).ConfigureAwait(false);

    private PromotionPass NewPass(string key, HashPromotionFlavour flavour, KeyMovePlan plan, int attempt, AdmittedUnit unit, KeyMoveData source, KeyMoveData destination, (string[]? Fields, MoveRequest? Move) context)
    {
        var l = parts.InPlaceKey(key);
        var n = parts.StandardKey(key);
        var (from, to, fromData, toData) = reverse ? (n, l, destination, source) : (l, n, source, destination);
        var fence = reverse ? toData.Names.ReverseFence(to) : toData.Names.ForwardFence(to);
        var keys = new FencedKeys(fence, to, toData.Names.ControlFor(parts.Group, to));
        var control = fromData.Names.ControlFor(parts.Group, from);
        return new PromotionPass(key, from, to, plan, flavour, attempt, unit, fromData, toData, keys, control) { Fields = context.Fields, Move = context.Move };
    }

    // The capture, never in parallel with the snapshot of L. The bound counts from before CAP is sent, so a delayed CAP reply counts.
    private async ValueTask<HashPromotionResult<T>?> CaptureSourceAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        var (data, unit) = (pass.TargetData, pass.Unit);
        pass.SampleConnections();
        pass.Started = parts.Clock.GetTimestamp();
        await reads.At(SchedulePointStep.Capture).ConfigureAwait(false);
        await pass.RequireOwnershipAsync(cancellationToken).ConfigureAwait(false);
        var marker = parts.NoOrigin && !reverse ? pass.SourceData.Names.MarkerField(pass.Source) : null;
        var capture = await data.Scripts.CaptureAsync(pass.Keys, unit.Id, parts.CacheId, MoveScripts.NewNonce(), (long)Options.FenceTtl.TotalMilliseconds, marker, pass.StillOwned).ConfigureAwait(false);
        pass.Capture = capture;
        if (capture.Code == MoveScripts.IdentityMismatch)
        {
            return unit.Readmit() ? HashPromotionResult<T>.Of(HashPromotionStatus.Replan) : await UnpromotedAsync(pass.Key, pass.Ensure, pass.Fields, cancellationToken).ConfigureAwait(false);
        }

        if (capture.Code == MoveScripts.LiveSupersession)
        {
            // The copy of L is older than the newest write of N: it is deleted and the marker removed, and nothing is promoted.
            return await HelpAsync(pass, capture.Marker, cancellationToken).ConfigureAwait(false);
        }

        if (!capture.Captured)
        {
            // The cache gate is closed (a Clear is running) or absent: a miss with no hint.
            return HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted);
        }

        // In reverse an L that exists is an older copy, which the publish replaces.
        return capture.DestinationExists && !reverse ? await ExistingAsync(pass, null, cancellationToken).ConfigureAwait(false) : null;
    }

    // L, after the capture. A promotion does not read a hash above the field cap; a cache with no origin then serves it with an uncapped union read, uncached.
    private async ValueTask<HashPromotionResult<T>?> ReadSourceAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        var observe = pass.Move?.ObserveSourceTtl;
        var requestedAt = observe is null ? 0 : parts.Clock.GetUtcNow().ToUnixTimeMilliseconds();
        pass.Sent = parts.Clock.GetTimestamp();
        var snap = await reads.SnapAsync(pass.SourceData, pass.Source, replica: false, SchedulePointStep.ReadSource, cancellationToken, reverse ? KeyMoveHashSize.StandardCap(parts.MaxHashFields) : parts.MaxHashFields, propagateFailures: pass.Move is not null, measureCappedTtl: pass.Move is not null).ConfigureAwait(false);
        if (snap is { Kind: ReadOutcome.Found, TtlMs: >= 0 })
        {
            observe?.Invoke(snap.TtlMs, requestedAt);
        }

        pass.Snap = snap;
        pass.Replied = parts.Clock.GetTimestamp();
        if (snap.Kind == ReadOutcome.Absent)
        {
            return await AbsentSourceAsync(pass, cancellationToken).ConfigureAwait(false);
        }

        if (snap.Kind == ReadOutcome.Unreadable)
        {
            return await UnreadableSourceAsync(pass, cancellationToken).ConfigureAwait(false);
        }

        if (snap.Kind != ReadOutcome.Found)
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.Unavailable, snap.Kind);
        }

        if (pass.Move is { } move && IsShort(snap, move.MinTtl))
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.ShortTtl);
        }

        return snap.TooLarge ? await OverCapAsync(pass, null, cancellationToken).ConfigureAwait(false) : null;
    }

    private async ValueTask<HashPromotionResult<T>> AbsentSourceAsync(PromotionPass pass, CancellationToken cancellationToken) =>
        pass.Ensure ? Done(ReadOutcome.Absent) : Done(await MissAsync(pass.Key, pass.Target, pass.Plan.Identity, pass.Fields, cancellationToken).ConfigureAwait(false));

    private async ValueTask<HashPromotionResult<T>> UnreadableSourceAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        var snap = pass.Snap;

        // The way back asks for every field, so its caller knows whether a read could still serve one. No read can ask for a name that is not UTF-8, so a hash of such names alone comes back with no field.
        var read = reverse
            ? HashReads<T>.RecoverFields(snap, parts.Standard, snap.Entries?.Select(e => e.Name.ToString()).ToArray())
            : HashReads<T>.RecoverFields(snap, parts.InPlace, pass.Fields).OfInPlace(snap);
        if (reverse || read.Kind == ReadOutcome.Unreadable)
        {
            Count(RouterTelemetry.KeyMoveUnreadableSource);
        }

        return pass.Replaces && read.Fields is not { Count: > 0 }
            ? await ClearSourceAsync(pass, cancellationToken).ConfigureAwait(false)
            : await LeaveSourceAsync(pass, HashPromotionResult<T>.Of(HashPromotionStatus.Unreadable, read), cancellationToken).ConfigureAwait(false);
    }

    // The mover leaves N, which ends later by the release sweep or its own TTL. An older L that it hides goes first, or reads would return that one then.
    private async ValueTask<HashPromotionResult<T>> LeaveSourceAsync(PromotionPass pass, HashPromotionResult<T> left, CancellationToken cancellationToken) =>
        reverse && pass.Move is not null && pass.Snap.Entries is not null
            ? await DeleteOlderTargetAsync(pass, cancellationToken).ConfigureAwait(false) ?? left
            : left;

    // An older L that N hides goes before N, so no step exposes it; an L that reads go on to is the value of the key and stays.
    private async ValueTask<HashPromotionResult<T>> ClearSourceAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        if (pass.Snap.Entries is null)
        {
            pass.OtherType = await pass.SourceData.Scripts.OtherSourceTypeAsync(pass.Source, RedisType.Hash).ConfigureAwait(false);
            if (pass.OtherType is null)
            {
                // No delete takes N, so L stays too.
                return HashPromotionResult<T>.Of(HashPromotionStatus.Unreadable);
            }
        }

        if (reverse && !IsPassedOver(pass) && (AbandonedPromotion(pass) ?? await DeleteOlderTargetAsync(pass, cancellationToken).ConfigureAwait(false)) is { } stopped)
        {
            return stopped;
        }

        var deleted = await CompareDeleteAsync(pass, cancellationToken, requireDelete: true).ConfigureAwait(false);
        var result = deleted == true
            ? await AbsentSourceAsync(pass, cancellationToken).ConfigureAwait(false)
            : HashPromotionResult<T>.Of(HashPromotionStatus.Changing, pass.Uncached);
        return result with { Cleared = pass.Replaces && deleted != false };
    }

    // Reads go past such an N to L.
    private bool IsPassedOver(PromotionPass pass) => HashReads<T>.Interpret(pass.Snap, parts.Standard, authoritativeNull: true).FallsThrough;

    private async ValueTask<HashPromotionResult<T>?> DecodeSourceAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        var snap = pass.Snap;
        var decoded = DecodeSnap(snap);
        pass.Decoded = decoded;
        if (decoded.Class == DecodeClass.Unreadable)
        {
            return await UnreadableSourceAsync(pass, cancellationToken).ConfigureAwait(false);
        }

        pass.Expiration = snap.TtlMs < 0 ? null : snap.At.AddMilliseconds(snap.TtlMs);
        if (decoded.Class != DecodeClass.TooLarge)
        {
            return null;
        }

        HashRead<T>? held = decoded.Fields.Count == 0 ? null : new HashRead<T>(ReadOutcome.Found, new Dictionary<string, T?>(decoded.Fields, StringComparer.Ordinal), pass.Expiration);
        return await OverCapAsync(pass, held, cancellationToken).ConfigureAwait(false);
    }

    // A field name of the reserved pattern cannot be told from a system field once it is promoted, so it makes the hash unmappable; the system fields of a library format that carries them (the metadata) are the format's own, and are kept.
    private DecodedHash<T> DecodeSnap(HashSnap snap)
    {
        try
        {
            if (snap.Tagged)
            {
                return DecodedHash<T>.Of(DecodeClass.Unreadable, snap.Entries!.Length);
            }

            if (reverse)
            {
                return parts.Standard.DecodeFields(snap.Stored());
            }

            return snap.Entries!.Any(e => KnownFieldNames.IsReserved(e.Name.ToString()) && !(parts.InPlace.CarriesMetadata && KnownFieldNames.IsSystemField(e.Name.ToString()))) ? DecodedHash<T>.Of(DecodeClass.Unreadable, snap.Entries!.Length) : parts.InPlace.DecodeFields(snap.Stored());
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return DecodedHash<T>.Of(DecodeClass.Unreadable, snap.Entries!.Length);
        }
    }

    private async ValueTask<HashPromotionResult<T>?> StageFieldsAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        var decoded = pass.Decoded;
        if (reverse && decoded.Class is DecodeClass.Null or DecodeClass.Expired && IsPassedOver(pass))
        {
            // L is the value of the key, so N is only removed: the in-place format may store an empty hash, which would replace that value.
            return await ClearSourceAsync(pass, cancellationToken).ConfigureAwait(false);
        }

        var fields = FieldsForDestination(decoded);
        pass.Served = fields.Count == 0 ? HashRead<T>.Of(ReadOutcome.Absent) : new HashRead<T>(ReadOutcome.Found, new Dictionary<string, T?>(decoded.Fields, StringComparer.Ordinal), pass.Expiration, decoded.Metadata);
        if (!TryEncodeStaged(decoded, fields, out var staged, out pass.FormatLease))
        {
            return await LeaveSourceAsync(pass, HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, pass.Uncached), cancellationToken).ConfigureAwait(false);
        }

        pass.Staged = staged;
        if (staged.Count == 0)
        {
            if (pass.Finishes && pass.Capture.DestinationExists)
            {
                return null;
            }

            // An empty N still takes precedence over an older L. Keep N and block a merge into L.
            return reverse && pass.Move is null && !pass.Replaces
                ? HashPromotionResult<T>.Of(HashPromotionStatus.Unreadable, pass.Uncached)
                : await ClearSourceAsync(pass, cancellationToken).ConfigureAwait(false);
        }

        return parts.Mappable?.Invoke(pass.Key) == false ? HashPromotionResult<T>.Of(HashPromotionStatus.Unreadable, pass.Served) : null;
    }

    private Dictionary<string, T?> FieldsForDestination(DecodedHash<T> decoded) =>
        new(decoded.Fields.Where(f => f.Value is not null || TargetCodec.CachesNulls), StringComparer.Ordinal);

    private bool TryEncodeStaged(DecodedHash<T> decoded, Dictionary<string, T?> fields, out IReadOnlyList<KeyValuePair<string, byte[]>> staged, out WriteLease lease)
    {
        lease = default;
        try
        {
            // In reverse the in-place format keeps the user fields, and the metadata only where it has a field for it.
            var metadata = !reverse || parts.InPlace.CarriesMetadata ? decoded.Metadata : null;
            staged = fields.Count == 0 && decoded.Fields.Count > 0 ? [] : TargetCodec.EncodeFields(fields, metadata, out lease);
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            staged = [];
            return false;
        }
    }

    // Abandon, serving the decoded hash uncached.
    private HashPromotionResult<T>? AbandonedPromotion(PromotionPass pass)
    {
        if (parts.Clock.GetElapsedTime(pass.Started, pass.Replied) > Options.CaptureToSnapshotMax)
        {
            Count(RouterTelemetry.KeyMoveCaptureSlow);
            return HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, pass.Uncached);
        }

        if (parts.Clock.GetElapsedTime(pass.Started) > Options.PromotionTimeout || pass.ConnectionChanged())
        {
            Count(RouterTelemetry.KeyMovePromotionAbandoned);
            return HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, pass.Uncached);
        }

        // A life that is a count below 1 ms is not published; none is published as none.
        return pass.Snap.TtlMs is >= 0 and < 1 ? HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, pass.Uncached) : null;
    }

    private async ValueTask<HashPromotionResult<T>?> PublishAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        if (await PublishStagedAsync(pass, cancellationToken).ConfigureAwait(false) is not { } published)
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, pass.Uncached);
        }

        if (published == MoveScripts.Published)
        {
            pass.Move?.Published(pass.Staged);
        }

        var judged = await JudgePublishedAsync(pass, published, cancellationToken).ConfigureAwait(false);
        return published == MoveScripts.PastDeadline && judged is { } expiring ? await LeaveSourceAsync(pass, expiring, cancellationToken).ConfigureAwait(false) : judged;
    }

    // The fields are staged in N's slot and renamed over N as they are, so the expiry is the source's px and no version is minted. Null when the staging or the publish failed.
    private async ValueTask<long?> PublishStagedAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        var (data, snap) = (pass.TargetData, pass.Snap);
        var staging = reverse ? data.Names.ReverseStaging(pass.Target, MoveScripts.NewNonce()) : data.Names.ForwardStaging(pass.Target, MoveScripts.NewNonce());
        var publication = PublicationOf(pass, snap.TtlMs < 0 ? MoveScripts.NoExpiry : snap.TtlMs);
        try
        {
            await reads.At(SchedulePointStep.StageHash).ConfigureAwait(false);
            if (!await HashStaging.WriteAsync(data, staging, pass.Staged, Options.FenceTtl, pass.Move?.Ownership, cancellationToken).ConfigureAwait(false))
            {
                await HashStaging.DeleteAsync(data, staging).ConfigureAwait(false);
                return null;
            }

            await reads.At(SchedulePointStep.Publish).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            await pass.RequireOwnershipAsync(cancellationToken).ConfigureAwait(false);
            return await data.Scripts.PublishHashAsync(pass.Keys, staging, pass.Unit.Id, publication, pass.StillOwned).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            await HashStaging.DeleteAsync(data, staging).ConfigureAwait(false);
            if (ex is OperationCanceledException || IsMoverFailure(ex, pass.Move))
            {
                throw;
            }

            return null;
        }
    }

    // The publish reply: only a published hash goes on to the delete of L.
    private async ValueTask<HashPromotionResult<T>?> JudgePublishedAsync(PromotionPass pass, long published, CancellationToken cancellationToken)
    {
        switch (published)
        {
            case MoveScripts.Published:
                return null;
            case MoveScripts.DestinationExists:
                return await ExistingAsync(pass, pass.Uncached, cancellationToken).ConfigureAwait(false);
            case MoveScripts.FenceMoved:
                if (pass.Attempt < Options.MaxFenceRetries)
                {
                    // A mutation happened: start again from the read of N.
                    return HashPromotionResult<T>.Of(HashPromotionStatus.Restart);
                }

                Count(RouterTelemetry.KeyMoveFenceRefused);
                return HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, pass.Uncached);
            case MoveScripts.IdentityMismatch:
                return pass.Unit.Readmit() ? HashPromotionResult<T>.Of(HashPromotionStatus.Replan) : HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, pass.Uncached);
            case MoveScripts.PastDeadline:
                Count(RouterTelemetry.KeyMovePromotionExpiring);
                return HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, pass.Uncached);
            default:
                return HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, pass.Uncached);
        }
    }

    private async ValueTask<HashPromotionResult<T>> ConfirmPublishedAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        if (pass.Move is not null)
        {
            return await ConfirmMoverDestinationAsync(pass, pass.Served, cancellationToken).ConfigureAwait(false);
        }

        var found = await reads.ExistsAsync(pass.TargetData, pass.Target, SchedulePointStep.ConfirmDestination, cancellationToken).ConfigureAwait(false);
        var gone = found == true && await CompareDeleteAsync(pass, cancellationToken).ConfigureAwait(false) == true;
        return HashPromotionResult<T>.Of(gone ? HashPromotionStatus.Complete : HashPromotionStatus.Changing, pass.Served);
    }

    // Null when the delete got no answer.
    private async ValueTask<bool?> CompareDeleteAsync(PromotionPass pass, CancellationToken cancellationToken, bool requireDelete = false)
    {
        await reads.At(SchedulePointStep.CompareDelete).ConfigureAwait(false);
        await pass.RequireOwnershipAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var scripts = pass.SourceData.Scripts;

            // A move back relies on its copy, which the mover of another node may delete, and a finished move on one that may have expired since it was checked.
            RedisKey? target = (reverse || pass.Finishes) && !requireDelete && pass.SharesServer ? (RedisKey?)pass.Target : null;
            var deleted = pass.OtherType is { } type
                ? await scripts.SourceDeleteOtherTypeAsync(pass.Source, pass.Control, pass.Unit.Id, type).ConfigureAwait(false)
                : await scripts.CompareDeleteHashAsync(pass.Source, pass.Control, pass.Unit.Id, pass.Snap.Entries!, pass.StillOwned, target).ConfigureAwait(false);
            return deleted == 1 || (deleted != MoveScripts.TargetGone && !requireDelete && await reads.ExistsAsync(pass.SourceData, pass.Source, SchedulePointStep.ProbeSource, cancellationToken, propagateFailures: pass.Move is not null).ConfigureAwait(false) == false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException && !IsMoverFailure(ex, pass.Move))
        {
            return null;
        }
    }

    // Oversized hashes are not promoted. With an origin, delete L unconditionally: comparing exceeds the cap, and L permits only deletes once copying begins. Without an origin, serve the hash in place.
    private async ValueTask<HashPromotionResult<T>> OverCapAsync(PromotionPass pass, HashRead<T>? served, CancellationToken cancellationToken)
    {
        if (pass.Ensure)
        {
            return await KeepOverCapAsync(pass, cancellationToken).ConfigureAwait(false);
        }

        var dropped = DropAllowed(pass.Plan) && await DropSourceAsync(pass, cancellationToken).ConfigureAwait(false);

        if (served is { } read)
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.TooLarge, read);
        }

        // The next read reloads a dropped hash from the origin; a kept one is read whole from where it is.
        return dropped
            ? HashPromotionResult<T>.Of(HashPromotionStatus.TooLarge)
            : HashPromotionResult<T>.Of(HashPromotionStatus.TooLarge, (await reads.ReadUnionAsync(pass.Key, withSource: true, pass.Fields, cancellationToken).ConfigureAwait(false)).Read with { Uncached = true });
    }

    // The oversized standard hash stays until the release sweep, which would expose an older in-place copy, so the mover deletes that one first.
    // The inventory counts fields and never reads a hash, so it would wait for ever for one whose field count does not show that it is too large. The mover drops that one, and the origin loads it again.
    private async ValueTask<HashPromotionResult<T>> KeepOverCapAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        if (reverse && pass.Move is not null)
        {
            if (await DeleteOlderTargetAsync(pass, cancellationToken).ConfigureAwait(false) is { } stopped)
            {
                return stopped;
            }

            if (!pass.Snap.TooLarge && !parts.NoOrigin)
            {
                _ = await DropSourceAsync(pass, cancellationToken).ConfigureAwait(false);
            }
        }

        return HashPromotionResult<T>.Of(HashPromotionStatus.TooLarge);
    }

    private async ValueTask<bool> DropSourceAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        await reads.At(SchedulePointStep.SourceDelete).ConfigureAwait(false);
        await pass.RequireOwnershipAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await pass.SourceData.Scripts.SourceDeleteAsync(pass.Source, pass.Control, pass.Unit.Id, pass.StillOwned).ConfigureAwait(false) >= 0;
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException and not OwnershipLostException)
        {
            return false;
        }
    }

    // Null when the older L is gone under the captured fence; a write that moved the fence keeps its L.
    // L also stays when N is gone, as another node may have moved N back to it. If the life of N can be over, N ended by itself, and a copy of it ends at the same moment, so L goes.
    private async ValueTask<HashPromotionResult<T>?> DeleteOlderTargetAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        await reads.At(SchedulePointStep.Publish).ConfigureAwait(false);
        await pass.RequireOwnershipAsync(cancellationToken).ConfigureAwait(false);
        var publication = PublicationOf(pass, MoveScripts.NoExpiry);
        RedisKey? required = pass.SharesServer ? (RedisKey?)pass.Source : null;
        var present = required is null ? await reads.ExistsAsync(pass.SourceData, pass.Source, SchedulePointStep.ProbeSource, cancellationToken, propagateFailures: pass.Move is not null).ConfigureAwait(false) : true;
        if (present is null)
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.Unavailable, ReadOutcome.Unavailable);
        }

        var deleted = present.Value ? await DeleteAsync(required).ConfigureAwait(false) : MoveScripts.SourceGone;
        if (deleted == MoveScripts.SourceGone && KeyPromotion<T>.CanHaveEnded(parts.Clock, pass.Sent, pass.Snap.TtlMs))
        {
            deleted = await DeleteAsync(null).ConfigureAwait(false);
        }

        return deleted == MoveScripts.SourceGone
            ? await AbsentSourceAsync(pass, cancellationToken).ConfigureAwait(false)
            : await JudgePublishedAsync(pass, deleted, cancellationToken).ConfigureAwait(false);

        Task<long> DeleteAsync(RedisKey? source) => pass.TargetData.Scripts.DeleteCapturedAsync(pass.Keys, pass.Unit.Id, publication, pass.StillOwned, source);
    }

    private Publication PublicationOf(PromotionPass pass, long px) =>
        new(pass.Capture.Token!, pass.Capture.Gate!, parts.CacheId, MoveScripts.NewNonce(), (long)Options.FenceTtl.TotalMilliseconds, px, px == MoveScripts.NoExpiry ? MoveScripts.NoExpiry : pass.Capture.Tcap, !reverse);

    private async ValueTask<HashPromotionResult<T>> ExistingAsync(PromotionPass pass, HashRead<T>? uncached, CancellationToken cancellationToken)
    {
        if (pass.Move is not null)
        {
            return await ConfirmMoverDestinationAsync(pass, HashRead<T>.Of(ReadOutcome.Absent), cancellationToken).ConfigureAwait(false);
        }

        if (pass.Finishes)
        {
            return await FinishMoveAsync(pass, cancellationToken).ConfigureAwait(false);
        }

        if (pass.Ensure)
        {
            return await reads.ExistsAsync(pass.SourceData, pass.Source, SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false) switch
            {
                false => Done(ReadOutcome.Absent),
                null => HashPromotionResult<T>.Of(HashPromotionStatus.Unavailable, ReadOutcome.Unavailable),
                _ => HashPromotionResult<T>.Of(HashPromotionStatus.Changing),
            };
        }

        // Pick the side using the whole-hash outcome before considering selected fields.
        var snap = await reads.SnapAsync(pass.TargetData, pass.Target, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false);
        if (snap.Tagged)
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.Unreadable, ReadOutcome.Unreadable);
        }

        var existing = HashReads<T>.Interpret(snap, parts.Standard, authoritativeNull: true);
        if (existing.Kind != ReadOutcome.Found && !existing.Stops && uncached is { } fallback)
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, fallback);
        }

        return Done(existing.Kind == ReadOutcome.Unreadable ? HashReads<T>.RecoverFields(snap, parts.Standard, pass.Fields) : existing);
    }

    // Whoever published N may have ended before its delete of L, so the delete is made here.
    private async ValueTask<HashPromotionResult<T>> FinishMoveAsync(PromotionPass pass, CancellationToken cancellationToken)
    {
        if (pass.Snap.Entries is null && await StageSourceAsync(pass, cancellationToken).ConfigureAwait(false) is { } unstaged)
        {
            return unstaged;
        }

        var target = await reads.SnapAsync(pass.TargetData, pass.Target, replica: false, SchedulePointStep.ConfirmDestination, cancellationToken).ConfigureAwait(false);
        var finished = HoldsCopy(target, pass.Staged) && await CompareDeleteAsync(pass, cancellationToken).ConfigureAwait(false) == true;
        return HashPromotionResult<T>.Of(finished ? HashPromotionStatus.Complete : HashPromotionStatus.Changing);
    }

    // No write stores in L while keys move forward, so an N with every field of the copy is that copy or newer. An N that lacks one, or that this node cannot read, leaves L as the only place that has it.
    private bool HoldsCopy(HashSnap target, IReadOnlyList<KeyValuePair<string, byte[]>> copy)
    {
        if (HashReads<T>.Interpret(target, parts.Standard, authoritativeNull: true) is not ({ Kind: ReadOutcome.Found } or { Stops: true }))
        {
            return false;
        }

        // By bytes: an invalid name can decode to a valid one, and RedisValue takes the names 1 and 01 as equal.
        var held = target.Entries!.Select(static e => Convert.ToHexString(((byte[]?)e.Name)!)).ToHashSet(StringComparer.Ordinal);
        return copy.All(field => held.Contains(Convert.ToHexString(Encoding.UTF8.GetBytes(field.Key))));
    }

    private async ValueTask<HashPromotionResult<T>> ConfirmMoverDestinationAsync(PromotionPass pass, HashRead<T> served, CancellationToken cancellationToken)
    {
        var source = pass.Snap.Entries is null ? await ReadSourceAsync(pass, cancellationToken).ConfigureAwait(false) : null;
        cancellationToken.ThrowIfCancellationRequested();
        await reads.At(SchedulePointStep.ConfirmDestination).ConfigureAwait(false);
        var type = await pass.TargetData.Db.KeyTypeAsync(pass.Target, CommandFlags.DemandMaster).ConfigureAwait(false);
        if (type is not (RedisType.None or RedisType.Hash))
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.WrongDestinationType);
        }

        if (source is { } unread)
        {
            return unread;
        }

        var deleted = type == RedisType.Hash && await CompareDeleteAsync(pass, cancellationToken).ConfigureAwait(false) == true;
        return HashPromotionResult<T>.Of(deleted ? HashPromotionStatus.Complete : HashPromotionStatus.Changing, served);
    }

    private async ValueTask<HashPromotionResult<T>> HelpAsync(PromotionPass pass, RedisValue marker, CancellationToken cancellationToken)
    {
        await pass.RequireOwnershipAsync(cancellationToken).ConfigureAwait(false);
        switch (await helper.OnSupersededAsync(new SupersededKey(parts.Group, parts.CacheId, pass.Key, marker, pass.Unit.Id), cancellationToken).ConfigureAwait(false))
        {
            case SupersessionAction.Retry:
                return pass.Ensure ? Done(ReadOutcome.Absent) : Done(await MissAsync(pass.Key, pass.Target, pass.Plan.Identity, pass.Fields, cancellationToken).ConfigureAwait(false));
            case SupersessionAction.Rerun:
                return pass.Unit.Readmit() ? HashPromotionResult<T>.Of(HashPromotionStatus.Replan) : await UnpromotedAsync(pass.Key, pass.Ensure, pass.Fields, cancellationToken).ConfigureAwait(false);
            default:
                return HashPromotionResult<T>.Of(HashPromotionStatus.Unavailable, ReadOutcome.Unavailable);
        }
    }

    // The non-promoting union read, N first and L, then N on the master again; what it finds is served and not kept, as an abandoned promotion's hash is.
    private async ValueTask<HashPromotionResult<T>> UnpromotedAsync(string key, bool ensure, string[]? fields, CancellationToken cancellationToken)
    {
        if (ensure)
        {
            return HashPromotionResult<T>.Of(HashPromotionStatus.Unavailable, ReadOutcome.Unavailable);
        }

        var union = (await reads.ReadUnionAsync(key, withSource: true, fields, cancellationToken).ConfigureAwait(false)).Read;
        return HashPromotionResult<T>.Of(HashPromotionStatus.NotPromoted, union.Kind == ReadOutcome.Found ? union with { Uncached = true } : union);
    }

    // Only a second miss on the destination primary sets the hint.
    private async ValueTask<HashRead<T>> MissAsync(string key, string n, string identity, string[]? fields, CancellationToken cancellationToken)
    {
        var again = HashReads<T>.Interpret(await reads.SnapAsync(parts.Destination, n, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), parts.Standard, authoritativeNull: true, fields: fields);
        if (again.FallsThrough)
        {
            hints.Set(key, identity, MoveSide.InPlace);
        }

        return again;
    }

    internal sealed class MoveRequest(string identity, TimeSpan minTtl, IMoveOwnership ownership, Action<long, long>? observeSourceTtl = null)
    {
        public string Identity => identity;

        public TimeSpan MinTtl => minTtl;

        public IMoveOwnership Ownership => ownership;

        /// <summary>Receives the source TTL and its request time in Unix milliseconds.</summary>
        public Action<long, long>? ObserveSourceTtl => observeSourceTtl;

        public long Bytes { get; private set; }

        public void Published(IReadOnlyList<KeyValuePair<string, byte[]>> staged)
        {
            var bytes = StagedBytes(staged);
            Bytes += bytes;
            ownership.Published(bytes);
        }
    }

    private sealed class PromotionPass(string key, string source, string target, KeyMovePlan plan, HashPromotionFlavour flavour, int attempt, AdmittedUnit unit, KeyMoveData sourceData, KeyMoveData targetData, FencedKeys keys, RedisKey control) : IDisposable
    {
        public WriteLease FormatLease;

        private long _sourceEvents;
        private long _targetEvents;

        public string Key => key;

        /// <summary>L forward, N in reverse.</summary>
        public string Source => source;

        /// <summary>N forward, L in reverse.</summary>
        public string Target => target;

        public KeyMovePlan Plan => plan;

        public bool Ensure => flavour != HashPromotionFlavour.Read;

        /// <summary>The caller replaces the whole hash, so it needs no source that cannot be read.</summary>
        public bool Replaces => flavour == HashPromotionFlavour.Replace;

        /// <summary>The caller deletes a source that is still beside its whole copy.</summary>
        public bool Finishes => flavour == HashPromotionFlavour.Finish;

        public int Attempt => attempt;

        public string[]? Fields { get; init; }

        public MoveRequest? Move { get; init; }

        public Func<bool>? StillOwned => Move is { } move ? KeyPromotion<T>.StillHeld(move.Ownership) : null;

        public AdmittedUnit Unit => unit;

        public KeyMoveData SourceData => sourceData;

        public KeyMoveData TargetData => targetData;

        /// <summary>One script can check one of the two keys and delete the other.</summary>
        public bool SharesServer => ReferenceEquals(sourceData, targetData) && !targetData.Names.Cluster;

        public FencedKeys Keys => keys;

        public RedisKey Control => control;

        public Capture Capture { get; set; }

        public HashSnap Snap { get; set; }

        /// <summary>The type of a source that is no hash and is to be deleted.</summary>
        public KeyMoveKind? OtherType { get; set; }

        public DecodedHash<T> Decoded { get; set; }

        public DateTimeOffset? Expiration { get; set; }

        public HashRead<T> Served { get; set; }

        public IReadOnlyList<KeyValuePair<string, byte[]>> Staged { get; set; } = [];

        public long Started { get; set; }

        /// <summary>Just before the read of the source was sent.</summary>
        public long Sent { get; set; }

        public long Replied { get; set; }

        public HashRead<T> Uncached => Served with { Uncached = true };

        public void SampleConnections()
        {
            _targetEvents = TargetData.ConnectionEvents();
            _sourceEvents = ReferenceEquals(SourceData, TargetData) ? _targetEvents : SourceData.ConnectionEvents();
        }

        public bool ConnectionChanged() =>
            TargetData.ConnectionEvents() != _targetEvents ||
            (!ReferenceEquals(SourceData, TargetData) && SourceData.ConnectionEvents() != _sourceEvents);

        public void Dispose() => FormatLease.Dispose();

        public async ValueTask RequireOwnershipAsync(CancellationToken cancellationToken)
        {
            if (Move is { } move && !await move.Ownership.HoldsAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OwnershipLostException();
            }
        }
    }
}
